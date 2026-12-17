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
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

// A window sized to the input must not change the output: the same bytes as an encoder with the level's default window.
func TestZstdWindowKeepsOutput(t *testing.T) {
	const mib = 1 << 20
	sizes := []int{0, 1, 1023, 1024, 1025, 128<<10 - 1, 128 << 10, 128<<10 + 1,
		mib - 1, mib, mib + 1, 2 * mib, 2*mib + 1, 4 * mib, 4*mib + 1}

	r := rand.New(rand.NewSource(1))
	random := make([]byte, 5*mib)
	r.Read(random)
	// Each period is longer than the next smaller window, so a window cut too short would miss the repeats.
	repeats := func(period int) []byte {
		data := bytes.Clone(random)
		for i := period; i < len(data); i += copy(data[i:], data[:period]) {
		}
		return data
	}
	text := make([]byte, 0, 5*mib+64)
	for len(text) < 5*mib {
		text = fmt.Appendf(text, "row-%d,%x;", r.Intn(1<<20), r.Intn(1<<12))
	}

	for _, level := range []int{1, 3, 7, 12} {
		encLevel := zstd.EncoderLevelFromZstd(level)
		reference, err := zstd.NewWriter(nil, zstd.WithZeroFrames(true), zstd.WithEncoderLevel(encLevel),
			zstd.WithEncoderConcurrency(1), zstd.WithAllLitEntropyCompression(true))
		require.NoError(t, err)
		for name, data := range map[string][]byte{"random": random, "repeats 700 KiB": repeats(700 << 10),
			"repeats 1.5 MiB": repeats(3 * mib / 2), "repeats 3 MiB": repeats(3 * mib), "text": text} {
			for _, size := range sizes {
				// Pooled encoders still hold state from the previous sizes.
				got := zstdCodec{}.EncodeLevel(nil, data[:size], level)
				require.True(t, bytes.Equal(reference.EncodeAll(data[:size], nil), got), "level %d, %s, %d bytes", level, name, size)
				require.True(t, bytes.Equal(data[:size], zstdCodec{}.Decode(nil, got)))
			}
		}
	}
}

func TestZstdKeyFor(t *testing.T) {
	const mib = 1 << 20
	for _, tt := range []struct {
		level        zstd.EncoderLevel
		size, window int
	}{
		{zstd.SpeedDefault, 0, mib},
		{zstd.SpeedDefault, mib, mib},
		{zstd.SpeedDefault, mib + 1, 2 * mib},
		{zstd.SpeedDefault, 4 * mib, 4 * mib},
		{zstd.SpeedDefault, 4*mib + 1, 0},
		{zstd.SpeedBestCompression, mib, 0},
	} {
		require.Equal(t, zstdEncoderKey{tt.level, tt.window}, zstdKeyFor(tt.level, tt.size), "%s, %d bytes", tt.level, tt.size)
	}
}
