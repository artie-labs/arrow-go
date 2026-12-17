// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package file_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

// poisonAllocator overwrites memory when it is freed, as a reusing allocator
// eventually does, so a value that still points into it changes.
type poisonAllocator struct{ memory.Allocator }

func (a poisonAllocator) Free(b []byte) {
	for i := range b {
		b[i] = 0xAB
	}
	a.Allocator.Free(b)
}

func TestColumnChunkMemoryIsFreedOnClose(t *testing.T) {
	sc := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewByteArrayNode("s", parquet.Repetitions.Required, -1),
	}, -1))
	var out bytes.Buffer
	w := file.NewParquetWriter(&out, sc)
	col, err := w.AppendRowGroup().NextColumn()
	require.NoError(t, err)
	_, err = col.(*file.ByteArrayColumnChunkWriter).WriteBatch([]parquet.ByteArray{[]byte("aaa"), []byte("zzz")}, nil, nil)
	require.NoError(t, err)
	require.NoError(t, col.Close())
	require.NoError(t, w.Close())

	checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer checked.AssertSize(t, 0)
	r, err := file.NewParquetReader(bytes.NewReader(out.Bytes()),
		file.WithReadProps(parquet.NewReaderProperties(poisonAllocator{checked})))
	require.NoError(t, err)
	defer r.Close()

	pages, err := r.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	require.True(t, pages.Next())
	stats := pages.Page().(file.DataPage).Statistics()
	require.NoError(t, pages.Close())
	require.Equal(t, "aaa", string(stats.Min), "page statistics must not point into the column chunk")
	require.Equal(t, "zzz", string(stats.Max))
}

func TestCompressedPagesFromColumnChunkMemory(t *testing.T) {
	sc := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewByteArrayNode("s", parquet.Repetitions.Required, -1),
	}, -1))
	want := make([]parquet.ByteArray, 5000)
	for i := range want {
		want[i] = fmt.Appendf(nil, "value-%d", i)
	}
	var out bytes.Buffer
	w := file.NewParquetWriter(&out, sc, file.WithWriterProps(parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Zstd), parquet.WithDictionaryDefault(false), parquet.WithDataPageSize(4<<10), parquet.WithBatchSize(100))))
	col, err := w.AppendRowGroup().NextColumn()
	require.NoError(t, err)
	_, err = col.(*file.ByteArrayColumnChunkWriter).WriteBatch(want, nil, nil)
	require.NoError(t, err)
	require.NoError(t, col.Close())
	require.NoError(t, w.Close())

	checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer checked.AssertSize(t, 0)
	r, err := file.NewParquetReader(bytes.NewReader(out.Bytes()),
		file.WithReadProps(parquet.NewReaderProperties(poisonAllocator{checked})))
	require.NoError(t, err)
	defer r.Close()

	pages, err := r.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	var got []byte
	n := 0
	for ; pages.Next(); n++ {
		got = append(got, pages.Page().Data()...)
	}
	require.NoError(t, pages.Err())
	require.Greater(t, n, 2)
	require.NoError(t, pages.Close())

	var plain []byte
	for _, v := range want {
		plain = binary.LittleEndian.AppendUint32(plain, uint32(len(v)))
		plain = append(plain, v...)
	}
	require.True(t, bytes.Equal(plain, got))
}

func TestColumnChunkMemoryIsFreedOnError(t *testing.T) {
	sc := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewInt32Node("i", parquet.Repetitions.Required, -1),
	}, -1))
	enc := parquet.NewFileEncryptionProperties("0123456789012345", parquet.WithPlaintextFooter())
	var out bytes.Buffer
	w := file.NewParquetWriter(&out, sc, file.WithWriterProps(parquet.NewWriterProperties(parquet.WithEncryptionProperties(enc))))
	col, err := w.AppendRowGroup().NextColumn()
	require.NoError(t, err)
	_, err = col.(*file.Int32ColumnChunkWriter).WriteBatch([]int32{1, 2, 3}, nil, nil)
	require.NoError(t, err)
	require.NoError(t, col.Close())
	require.NoError(t, w.Close())

	checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
	r, err := file.NewParquetReader(bytes.NewReader(out.Bytes()), file.WithReadProps(parquet.NewReaderProperties(checked)))
	require.NoError(t, err)
	defer r.Close()
	before := checked.CurrentAlloc()
	_, err = r.RowGroup(0).GetColumnPageReader(0)
	require.ErrorContains(t, err, "no file decryptor")
	checked.AssertSize(t, before)
}

func TestGetStreamWithoutAllocator(t *testing.T) {
	s, err := (&parquet.ReaderProperties{}).GetStream(bytes.NewReader([]byte("abcdef")), 1, 3)
	require.NoError(t, err)
	got, err := io.ReadAll(s)
	require.NoError(t, err)
	require.Equal(t, "bcd", string(got))
}

func TestGetStreamRejectsBadSize(t *testing.T) {
	sizes := []int64{-1}
	if math.MaxInt == math.MaxInt32 {
		sizes = append(sizes, 1<<32+1) // would wrap to one byte
	}
	for _, size := range sizes {
		_, err := (&parquet.ReaderProperties{}).GetStream(bytes.NewReader([]byte("abc")), 0, size)
		require.ErrorContains(t, err, "cannot read a section")
	}
}

// Page readers decompress from Next when a stream has it, so it must return the column chunk's own memory.
func TestGetStreamNextDoesNotCopy(t *testing.T) {
	s, err := (&parquet.ReaderProperties{}).GetStream(bytes.NewReader([]byte("abcdef")), 0, 6)
	require.NoError(t, err)
	peeked, err := s.Peek(3)
	require.NoError(t, err)
	next, err := s.(interface{ Next(int) ([]byte, error) }).Next(3)
	require.NoError(t, err)
	require.Same(t, &peeked[0], &next[0])
	rest, err := io.ReadAll(s)
	require.NoError(t, err)
	require.Equal(t, "def", string(rest))
}

// valueReader has a dynamic type that can't be compared with ==.
type valueReader struct {
	parquet.BufferedReader
	_ []int
}

func TestPageReaderAfterClose(t *testing.T) {
	sc := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewInt32Node("i", parquet.Repetitions.Required, -1),
	}, -1))
	var out bytes.Buffer
	w := file.NewParquetWriter(&out, sc, file.WithWriterProps(parquet.NewWriterProperties(parquet.WithDictionaryDefault(true))))
	col, err := w.AppendRowGroup().NextColumn()
	require.NoError(t, err)
	_, err = col.(*file.Int32ColumnChunkWriter).WriteBatch(make([]int32, 100), nil, nil)
	require.NoError(t, err)
	require.NoError(t, col.Close())
	require.NoError(t, w.Close())

	r, err := file.NewParquetReader(bytes.NewReader(out.Bytes()))
	require.NoError(t, err)
	defer r.Close()
	pages, err := r.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	require.NoError(t, pages.Close())

	// An error, not a panic or what looks like the end of the column.
	require.False(t, pages.Next())
	require.ErrorContains(t, pages.Err(), "after it was released")
	_, err = pages.GetDictionaryPage()
	require.ErrorContains(t, err, "after it was released")

	s, err := (&parquet.ReaderProperties{}).GetStream(bytes.NewReader([]byte("abc")), 0, 3)
	require.NoError(t, err)
	s.(interface{ Release() }).Release()
	pages, err = file.NewPageReader(s, 1, compress.Codecs.Uncompressed, nil, nil)
	require.NoError(t, err)
	pages.Reset(s, 1, compress.Codecs.Uncompressed, nil)
	require.False(t, pages.Next())
	require.ErrorContains(t, pages.Err(), "after it was released")

	pages, err = file.NewPageReader(valueReader{BufferedReader: s}, 1, compress.Codecs.Uncompressed, nil, nil)
	require.NoError(t, err)
	require.NotPanics(t, func() { pages.Reset(valueReader{BufferedReader: s}, 1, compress.Codecs.Uncompressed, nil) })
}
