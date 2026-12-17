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

package file

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

type failingWriter struct{ left int }

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.left--; w.left < 0 {
		return 0, errors.New("write failed")
	}
	return len(p), nil
}

func TestChunkSink(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	r := rand.New(rand.NewPCG(1, 2))
	fill := func(s *chunkSink) []byte {
		var want []byte
		for _, size := range []int{0, 1, 30, minChunkBlock, 5000, 70_000, maxChunkBlock, 3*maxChunkBlock + 7, 12} {
			p := make([]byte, size)
			for i := range p {
				p[i] = byte(r.Uint32())
			}
			n, err := s.Write(p)
			require.NoError(t, err)
			require.Equal(t, size, n)
			want = append(want, p...)
			require.EqualValues(t, len(want), s.Tell())
		}
		return want
	}

	s := &chunkSink{mem: mem}
	for range 2 { // the sink is reused by the next row group
		want := fill(s)
		require.Less(t, mem.CurrentAlloc(), len(want)+maxChunkBlock)
		var got bytes.Buffer
		require.NoError(t, s.flushTo(&got))
		require.True(t, bytes.Equal(want, got.Bytes()))
		require.Zero(t, s.Tell())
		mem.AssertSize(t, 0)
	}

	fill(s)
	require.Error(t, s.flushTo(&failingWriter{left: 2}))
	mem.AssertSize(t, 0)
	s.Release()
}
