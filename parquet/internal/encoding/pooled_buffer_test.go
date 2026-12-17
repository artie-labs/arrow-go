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

package encoding

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPooledBufferWriterGrowth(t *testing.T) {
	chunk := bytes.Repeat([]byte{0xAB}, 1000)
	for range 3 { // later rounds draw the buffers earlier rounds returned
		w := NewPooledBufferWriter(0)
		var want []byte
		for range 300 {
			n, err := w.Write(chunk)
			require.NoError(t, err)
			require.Equal(t, len(chunk), n)
			want = append(want, chunk...)
			// A size class rounds up to 2x, and a pooled buffer can be almost twice its class.
			require.Less(t, w.buf.Cap(), 4*len(want))
		}
		// Encoders such as BitWriter rely on the unwritten part being zero.
		require.Equal(t, make([]byte, w.buf.Cap()-len(want)), w.buf.Buf()[len(want):])
		out := w.Finish()
		require.True(t, bytes.Equal(want, out.Bytes()))
		out.Release()
		w.Reset(0)
	}

	for _, size := range []int{0, 1, 255, 256, 257, 4096, 4097, 1 << 20} {
		buf := getBuffer(size)
		require.GreaterOrEqual(t, buf.Cap(), size)
		require.Zero(t, buf.Len())
		require.Equal(t, make([]byte, buf.Cap()), buf.Buf())
		putBuffer(buf)
	}
}
