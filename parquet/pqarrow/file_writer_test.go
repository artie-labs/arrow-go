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

package pqarrow_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFileWriterRowGroupNumRows(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "one", Nullable: true, Type: arrow.PrimitiveTypes.Float64},
		{Name: "two", Nullable: true, Type: arrow.PrimitiveTypes.Float64},
	}, nil)

	data := `[
		{"one": 1, "two": 2},
		{"one": 1, "two": null},
		{"one": null, "two": 2},
		{"one": null, "two": null}
	]`
	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(data))
	require.NoError(t, err)

	output := &bytes.Buffer{}
	writerProps := parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(100))
	writer, err := pqarrow.NewFileWriter(schema, output, writerProps, pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	require.NoError(t, writer.Write(record))
	numRows, err := writer.RowGroupNumRows()
	require.NoError(t, err)
	assert.Equal(t, 4, numRows)

	// Make sure that row group stats are up-to-date immediately after writing
	bytesWritten := writer.RowGroupTotalBytesWritten()
	require.NoError(t, writer.Close())
	require.Equal(t, bytesWritten, writer.RowGroupTotalBytesWritten())
}

func TestFileWriterNumRows(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "one", Nullable: true, Type: arrow.PrimitiveTypes.Float64},
		{Name: "two", Nullable: true, Type: arrow.PrimitiveTypes.Float64},
	}, nil)

	data := `[
		{"one": 1, "two": 2},
		{"one": 1, "two": null},
		{"one": null, "two": 2},
		{"one": null, "two": null}
	]`
	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(data))
	require.NoError(t, err)

	maxRowGroupLength := 2

	output := &bytes.Buffer{}
	writerProps := parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(int64(maxRowGroupLength)))
	writer, err := pqarrow.NewFileWriter(schema, output, writerProps, pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	require.NoError(t, writer.Write(record))
	rowGroupNumRows, err := writer.RowGroupNumRows()
	require.NoError(t, err)
	assert.Equal(t, maxRowGroupLength, rowGroupNumRows)

	require.NoError(t, writer.Close())
	assert.Equal(t, 4, writer.NumRows())
}

func TestFileWriterBuffered(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "one", Nullable: true, Type: arrow.PrimitiveTypes.Float64},
		{Name: "two", Nullable: true, Type: arrow.PrimitiveTypes.Float64},
	}, nil)

	data := `[
		{"one": 1, "two": 2},
		{"one": 1, "two": null},
		{"one": null, "two": 2},
		{"one": null, "two": null}
	]`

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	record, _, err := array.RecordFromJSON(alloc, schema, strings.NewReader(data))
	require.NoError(t, err)
	defer record.Release()

	output := &bytes.Buffer{}
	writer, err := pqarrow.NewFileWriter(
		schema,
		output,
		parquet.NewWriterProperties(
			parquet.WithAllocator(alloc),
			// Ensure enough space so we can close the writer with rows still buffered
			parquet.WithMaxRowGroupLength(math.MaxInt64),
		),
		pqarrow.NewArrowWriterProperties(
			pqarrow.WithAllocator(alloc),
		),
	)
	require.NoError(t, err)

	require.NoError(t, writer.WriteBuffered(record))

	require.NoError(t, writer.Close())
	assert.Equal(t, 4, writer.NumRows())
}

func TestFileWriterTotalBytes(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "one", Nullable: true, Type: arrow.PrimitiveTypes.Float64},
		{Name: "two", Nullable: true, Type: arrow.PrimitiveTypes.Float64},
	}, nil)

	data := `[
		{"one": 1, "two": 2},
		{"one": 3, "two": 4}
	]`
	record1, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(data))
	require.NoError(t, err)
	defer record1.Release()

	data2 := `[
		{"one": 5, "two": 6},
		{"one": 7, "two": 8}
	]`
	record2, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(data2))
	require.NoError(t, err)
	defer record2.Release()

	output := &bytes.Buffer{}
	writerProps := parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(2))
	writer, err := pqarrow.NewFileWriter(schema, output, writerProps, pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	// Write first record
	require.NoError(t, writer.Write(record1))

	// Write second record, which creates a new row group
	require.NoError(t, writer.Write(record2))

	// Close the writer and verify final bytes
	require.NoError(t, writer.Close())

	// Verify total bytes & compressed bytes are correct
	assert.Equal(t, int64(332), writer.TotalCompressedBytes())
	assert.Equal(t, int64(786), writer.TotalBytesWritten())
}

func TestFileWriterTotalBytesBuffered(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "one", Nullable: true, Type: arrow.PrimitiveTypes.Float64},
		{Name: "two", Nullable: true, Type: arrow.PrimitiveTypes.Float64},
	}, nil)

	data := `[
		{"one": 1, "two": 2},
		{"one": 3, "two": 4},
		{"one": 5, "two": 6},
		{"one": 7, "two": 8},
		{"one": 9, "two": 10}
	]`
	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(data))
	require.NoError(t, err)
	defer record.Release()

	output := &bytes.Buffer{}
	// Use a large max row group length to ensure both records go into the same row group
	writerProps := parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(2))
	writer, err := pqarrow.NewFileWriter(schema, output, writerProps, pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	// Write record using WriteBuffered
	require.NoError(t, writer.WriteBuffered(record))

	// Close the writer and verify final bytes
	require.NoError(t, writer.Close())

	// Verify total bytes & compressed bytes are correct
	assert.Equal(t, int64(482), writer.TotalCompressedBytes())
	assert.Equal(t, int64(1120), writer.TotalBytesWritten())
}

func TestFileWriterRangeWritesPreserveData(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "number", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "text", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "values", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true},
	}, nil)
	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(`[
		{"number": 1, "text": "one", "values": [1, 2]},
		{"number": null, "text": "two", "values": []},
		{"number": 3, "text": null, "values": null},
		{"number": 4, "text": "four", "values": [4]},
		{"number": 5, "text": "five", "values": [5, 6, 7]}
	]`))
	require.NoError(t, err)
	defer record.Release()

	writeAndRead := func(t *testing.T, write func(*pqarrow.FileWriter) error) {
		t.Helper()

		var output bytes.Buffer
		writer, err := pqarrow.NewFileWriter(
			schema,
			&output,
			parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(2)),
			pqarrow.DefaultWriterProps(),
		)
		require.NoError(t, err)
		require.NoError(t, write(writer))
		require.NoError(t, writer.Close())

		reader, err := file.NewParquetReader(bytes.NewReader(output.Bytes()))
		require.NoError(t, err)
		require.Equal(t, 3, reader.NumRowGroups())
		require.Equal(t, int64(5), reader.NumRows())
		require.NoError(t, reader.Close())

		got, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(output.Bytes()), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
		require.NoError(t, err)
		defer got.Release()
		require.Equal(t, int64(5), got.NumRows())
		for i := 0; i < int(record.NumCols()); i++ {
			expected := arrow.NewChunked(record.Column(i).DataType(), []arrow.Array{record.Column(i)})
			require.Truef(t, array.ChunkedEqual(expected, got.Column(i).Data()), "column %d differs", i)
			expected.Release()
		}
	}

	t.Run("Write", func(t *testing.T) {
		writeAndRead(t, func(writer *pqarrow.FileWriter) error {
			return writer.Write(record)
		})
	})

	t.Run("WriteBuffered", func(t *testing.T) {
		writeAndRead(t, func(writer *pqarrow.FileWriter) error {
			return writer.WriteBuffered(record)
		})
	})

	t.Run("WriteBufferedAcrossCalls", func(t *testing.T) {
		first := record.NewSlice(0, 1)
		defer first.Release()
		second := record.NewSlice(1, record.NumRows())
		defer second.Release()

		writeAndRead(t, func(writer *pqarrow.FileWriter) error {
			if err := writer.WriteBuffered(first); err != nil {
				return err
			}
			return writer.WriteBuffered(second)
		})
	})

	t.Run("WriteBufferedAtFullBoundary", func(t *testing.T) {
		first := record.NewSlice(0, 2)
		defer first.Release()
		second := record.NewSlice(2, record.NumRows())
		defer second.Release()

		writeAndRead(t, func(writer *pqarrow.FileWriter) error {
			if err := writer.WriteBuffered(first); err != nil {
				return err
			}
			return writer.WriteBuffered(second)
		})
	})
}

func TestFileWriterZeroRowRecord(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int64}}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	record := builder.NewRecordBatch()
	builder.Release()
	defer record.Release()

	for _, test := range []struct {
		name  string
		write func(*pqarrow.FileWriter, arrow.RecordBatch) error
	}{
		{name: "Write", write: (*pqarrow.FileWriter).Write},
		{name: "WriteBuffered", write: (*pqarrow.FileWriter).WriteBuffered},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			writer, err := pqarrow.NewFileWriter(
				schema,
				&output,
				parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(2)),
				pqarrow.DefaultWriterProps(),
			)
			require.NoError(t, err)
			require.NoError(t, test.write(writer, record))
			require.NoError(t, writer.Close())

			reader, err := file.NewParquetReader(bytes.NewReader(output.Bytes()))
			require.NoError(t, err)
			require.Equal(t, 1, reader.NumRowGroups())
			require.Equal(t, int64(0), reader.NumRows())
			require.NoError(t, reader.Close())
		})
	}
}

func TestWriteOnClosedFileWriter(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "one", Nullable: true, Type: arrow.PrimitiveTypes.Float64},
	}, nil)

	output := &bytes.Buffer{}
	writer, err := pqarrow.NewFileWriter(schema, output, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	// Close the writer
	require.NoError(t, writer.Close())

	// Call each write method and ensure they all return an error stating the writer is already closed
	require.ErrorContains(t, writer.WriteBuffered(nil), "already closed")
	require.ErrorContains(t, writer.Write(nil), "already closed")
	require.ErrorContains(t, writer.WriteColumnChunked(nil, 0, 0), "already closed")
	require.ErrorContains(t, writer.WriteColumnData(nil), "already closed")
}

type byteLimitSink struct {
	buf    bytes.Buffer
	limit  int
	closed bool
}

func (s *byteLimitSink) Close() error {
	s.closed = true
	return nil
}

var errSinkFull = errors.New("sink full")

func (s *byteLimitSink) Write(p []byte) (int, error) {
	if room := s.limit - s.buf.Len(); len(p) > room {
		s.buf.Write(p[:max(room, 0)])
		return max(room, 0), errSinkFull
	}
	return s.buf.Write(p)
}

func TestFileWriterCloseReleasesBuffersWhenSinkFails(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "num", Nullable: true, Type: arrow.PrimitiveTypes.Int8},
		{Name: "dict", Nullable: true, Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}},
		{Name: "str", Nullable: true, Type: arrow.BinaryTypes.String},
	}, nil)

	buildRecord := func(mem memory.Allocator, rows int) arrow.RecordBatch {
		bldr := array.NewRecordBuilder(mem, schema)
		defer bldr.Release()
		num := bldr.Field(0).(*array.Int8Builder)
		dict := bldr.Field(1).(*array.BinaryDictionaryBuilder)
		str := bldr.Field(2).(*array.StringBuilder)
		for i := range rows {
			require.NoError(t, dict.AppendString("value-"+strconv.Itoa(i%10)))
			str.Append("row-" + strconv.Itoa(i))
			num.Append(int8(i))
		}
		return bldr.NewRecordBatch()
	}

	writeFile := func(t *testing.T, mem memory.Allocator, sink io.Writer, buffered bool, rows int) error {
		rec := buildRecord(mem, rows)
		defer rec.Release()

		writer, err := pqarrow.NewFileWriter(schema, sink,
			parquet.NewWriterProperties(parquet.WithAllocator(mem), parquet.WithDictionaryFor("str", false),
				parquet.WithDataPageSize(1024), parquet.WithBatchSize(100)),
			pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithStoreSchema()))
		require.NoError(t, err)

		if buffered {
			err = writer.WriteBuffered(rec)
		} else {
			err = writer.Write(rec)
		}
		return errors.Join(err, writer.Close())
	}

	for _, tc := range []struct {
		buffered bool
		rows     int
	}{
		{buffered: false, rows: 300},
		{buffered: true, rows: 300},
		// Enough rows to pass minParallelValues.
		{buffered: true, rows: 1500},
	} {
		t.Run(fmt.Sprintf("buffered=%t/rows=%d", tc.buffered, tc.rows), func(t *testing.T) {
			var full writeOffsetsSink
			require.NoError(t, writeFile(t, memory.DefaultAllocator, &full, tc.buffered, tc.rows))

			for _, limit := range sinkFailureLimits(t, &full) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				sink := &byteLimitSink{limit: limit}
				err := writeFile(t, mem, sink, tc.buffered, tc.rows)
				require.ErrorIs(t, err, errSinkFull, "limit %d", limit)
				require.True(t, sink.closed, "sink not closed, limit %d", limit)
				mem.AssertSize(t, 0)
				if t.Failed() {
					t.Fatalf("buffers leaked when the sink fails after %d of %d bytes", limit, full.Len())
				}
			}
		})
	}
}

// writeOffsetsSink records where each Write starts, which marks every page
// header, page body and footer boundary of the written file.
type writeOffsetsSink struct {
	bytes.Buffer
	starts []int
}

func (s *writeOffsetsSink) Write(p []byte) (int, error) {
	s.starts = append(s.starts, s.Len())
	return s.Buffer.Write(p)
}

// sinkFailureLimits returns the byte counts after which to fail the sink:
// one byte either side of every page and column chunk boundary of the file
// in full, plus a stride sample of everything in between.
func sinkFailureLimits(t *testing.T, full *writeOffsetsSink) []int {
	t.Helper()
	const stride = 37
	boundaries := slices.Clone(full.starts)
	rdr, err := file.NewParquetReader(bytes.NewReader(full.Bytes()))
	require.NoError(t, err)
	defer rdr.Close()
	for i := 0; i < rdr.NumRowGroups(); i++ {
		rg := rdr.MetaData().RowGroup(i)
		for j := 0; j < rg.NumColumns(); j++ {
			col, err := rg.ColumnChunk(j)
			require.NoError(t, err)
			start := col.DataPageOffset()
			if col.HasDictionaryPage() {
				boundaries = append(boundaries, int(col.DictionaryPageOffset()))
				start = min(start, col.DictionaryPageOffset())
			}
			boundaries = append(boundaries, int(col.DataPageOffset()), int(start+col.TotalCompressedSize()))
		}
	}
	for off := 0; off < full.Len(); off += stride {
		boundaries = append(boundaries, off)
	}

	var limits []int
	for _, b := range boundaries {
		for _, limit := range []int{b - 1, b, b + 1} {
			if limit >= 4 && limit < full.Len() {
				limits = append(limits, limit)
			}
		}
	}
	slices.Sort(limits)
	return slices.Compact(limits)
}

func TestWriteBufferedParallelMatchesSerial(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "tags", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
		{Name: "point", Type: arrow.StructOf(
			arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Float64},
			arrow.Field{Name: "y", Type: arrow.PrimitiveTypes.Float64},
		), Nullable: true},
	}, nil)
	var sb strings.Builder
	sb.WriteString("[")
	for i := range 5000 {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, `{"id": %d, "name": "n%d", "tags": ["a%d", "b"], "point": {"x": %d.5, "y": 1}}`, i, i%97, i%13, i)
	}
	sb.WriteString("]")
	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(sb.String()))
	require.NoError(t, err)
	defer rec.Release()

	write := func(procs int) []byte {
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(procs))
		var buf bytes.Buffer
		props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd), parquet.WithDictionaryDefault(true))
		w, err := pqarrow.NewFileWriter(schema, &buf, props, pqarrow.DefaultWriterProps())
		require.NoError(t, err)
		// All calls fill the same row group. The small batch is always serial.
		small := rec.NewSlice(0, 10)
		defer small.Release()
		require.NoError(t, w.WriteBuffered(rec))
		require.NoError(t, w.WriteBuffered(small))
		require.NoError(t, w.WriteBuffered(rec))
		require.NoError(t, w.Close())
		return buf.Bytes()
	}

	assert.Equal(t, write(1), write(4), "parallel column writes must produce the same file as serial ones")
}

func BenchmarkWriteBuffered(b *testing.B) {
	const totalRows = 1 << 16
	for _, cols := range []int{2, 8} {
		for _, rows := range []int{64, 1024, 8192} {
			b.Run(fmt.Sprintf("cols=%d/rows=%d", cols, rows), func(b *testing.B) {
				fields := make([]arrow.Field, cols)
				for i := range fields {
					fields[i] = arrow.Field{Name: fmt.Sprintf("c%d", i), Type: arrow.PrimitiveTypes.Int64, Nullable: true}
				}
				schema := arrow.NewSchema(fields, nil)
				bldr := array.NewRecordBuilder(memory.DefaultAllocator, schema)
				defer bldr.Release()
				for i := range fields {
					for r := range rows {
						bldr.Field(i).(*array.Int64Builder).Append(int64(r * 7919 % 100003))
					}
				}
				rec := bldr.NewRecordBatch()
				defer rec.Release()
				props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd))

				b.ReportAllocs()
				for b.Loop() {
					w, err := pqarrow.NewFileWriter(schema, io.Discard, props, pqarrow.DefaultWriterProps())
					require.NoError(b, err)
					for range totalRows / rows {
						require.NoError(b, w.WriteBuffered(rec))
					}
					require.NoError(b, w.Close())
				}
			})
		}
	}
}

func TestWriteBufferedParallelEncryptedRoundTrip(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	names := []string{"a", "b", "c", "d"}
	fields := make([]arrow.Field, len(names))
	encCols := parquet.ColumnPathToEncryptionPropsMap{}
	decCols := parquet.ColumnPathToDecryptionPropsMap{}
	for i, n := range names {
		fields[i] = arrow.Field{Name: n, Type: arrow.PrimitiveTypes.Int64, Nullable: true}
		key := strings.Repeat(n, 16)
		encCols[n] = parquet.NewColumnEncryptionProperties(n, parquet.WithKey(key))
		decCols[n] = parquet.NewColumnDecryptionProperties(n, parquet.WithDecryptKey(key))
	}
	sc := arrow.NewSchema(fields, nil)
	bldr := array.NewRecordBuilder(mem, sc)
	defer bldr.Release()
	// Enough rows to pass minParallelValues.
	for c := range names {
		for r := range 2000 {
			bldr.Field(c).(*array.Int64Builder).Append(int64(r * (c + 1)))
		}
	}
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	footerKey := strings.Repeat("f", 16)
	var buf bytes.Buffer
	wr, err := pqarrow.NewFileWriter(sc, &buf,
		parquet.NewWriterProperties(parquet.WithAllocator(mem), parquet.WithCompression(compress.Codecs.Zstd),
			parquet.WithEncryptionProperties(parquet.NewFileEncryptionProperties(footerKey, parquet.WithEncryptedColumns(encCols)))),
		pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)))
	require.NoError(t, err)
	require.NoError(t, wr.WriteBuffered(rec))
	require.NoError(t, wr.WriteBuffered(rec))
	require.NoError(t, wr.Close())

	props := parquet.NewReaderProperties(mem)
	props.FileDecryptProps = parquet.NewFileDecryptionProperties(parquet.WithFooterKey(footerKey), parquet.WithColumnKeys(decCols))
	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(props))
	require.NoError(t, err)
	defer pf.Close()
	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)
	tbl, err := fr.ReadTable(context.Background())
	require.NoError(t, err)
	defer tbl.Release()

	require.EqualValues(t, 2*rec.NumRows(), tbl.NumRows())
	for c := range names {
		var got []int64
		for _, chunk := range tbl.Column(c).Data().Chunks() {
			got = append(got, chunk.(*array.Int64).Int64Values()...)
		}
		want := append(rec.Column(c).(*array.Int64).Int64Values(), rec.Column(c).(*array.Int64).Int64Values()...)
		assert.Equal(t, want, got, "column %s", names[c])
	}
}
