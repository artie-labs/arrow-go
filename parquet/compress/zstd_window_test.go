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

package compress

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A window sized to the input must not change the output: the same bytes as an encoder with the level's default window.
func TestZstdWindowKeepsOutput(t *testing.T) {
	const mib = 1 << 20
	sizes := []int{0, 1, 1023, 1024, 1025, 128<<10 - 1, 128 << 10, 128<<10 + 1,
		mib - 1, mib, mib + 1, 2 * mib, 2*mib + 1, 4 * mib, 4*mib + 1, 9 * mib}

	r := rand.New(rand.NewSource(1))
	random := make([]byte, 9*mib)
	r.Read(random)
	// Long-range repeats reach back nearly a whole window, so a window cut too short would miss them.
	repeats := make([]byte, 9*mib)
	copy(repeats, random[:700<<10])
	for i := 700 << 10; i < len(repeats); i += copy(repeats[i:], repeats[:700<<10]) {
		repeats[i-1] ^= 0x5a
	}
	text := make([]byte, 0, 9*mib+64)
	for len(text) < 9*mib {
		text = fmt.Appendf(text, "row-%d,%x;", r.Intn(1<<20), r.Intn(1<<12))
	}

	for _, level := range []int{1, 3, 7, 12} {
		encLevel := zstd.EncoderLevelFromZstd(level)
		reference, err := zstd.NewWriter(nil, zstd.WithZeroFrames(true), zstd.WithEncoderLevel(encLevel),
			zstd.WithEncoderConcurrency(1), zstd.WithAllLitEntropyCompression(true))
		require.NoError(t, err)
		for name, data := range map[string][]byte{"random": random, "repeats": repeats, "text": text} {
			for _, size := range sizes {
				// Twice, so the second run uses an encoder that holds earlier state.
				for range 2 {
					got := zstdCodec{}.EncodeLevel(nil, data[:size], level)
					require.True(t, string(reference.EncodeAll(data[:size], nil)) == string(got), "level %d, %s, %d bytes", level, name, size)
					assert.Equal(t, data[:size], append([]byte{}, zstdCodec{}.Decode(nil, got)...))
				}
			}
		}
	}
}
