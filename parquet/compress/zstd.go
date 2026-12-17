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
	"io"
	"sync"

	"github.com/apache/arrow-go/v18/parquet/internal/debug"
	"github.com/klauspost/compress/zstd"
)

type zstdCodec struct{}

type zstdcloser struct {
	*zstd.Decoder
}

var (
	enc         *zstd.Encoder
	dec         *zstd.Decoder
	initEncoder sync.Once
	initDecoder sync.Once
)

// zstdEncoderKey identifies encoders that can stand in for each other. A window of 0 is the level's default.
type zstdEncoderKey struct {
	level  zstd.EncoderLevel
	window int
}

// zstdKeyFor returns the encoders to use for size bytes of input. An encoder keeps a history buffer of twice its
// window, 16 MiB at the default level, but input no larger than the window never reaches past its own start. Encoding
// it with a smaller window that still covers it gives the same bytes from a fraction of the memory.
func zstdKeyFor(level zstd.EncoderLevel, size int) zstdEncoderKey {
	// These encoders hold 34 MiB of match tables whatever the window, so one pool per window would cost more than it saves.
	if level == zstd.SpeedBestCompression {
		return zstdEncoderKey{level: level}
	}
	// The smallest default window of any level is 4 MiB, so these windows never exceed the default.
	for window := 1 << 20; window <= 4<<20; window <<= 1 {
		if size <= window {
			return zstdEncoderKey{level, window}
		}
	}
	return zstdEncoderKey{level: level}
}

// zstdEncoderPool manages pools of zstd encoders by compression level and window
// to avoid the expensive encoder initialization on every compression operation.
type zstdEncoderPool struct {
	pools map[zstdEncoderKey]*sync.Pool
	mu    sync.RWMutex
}

var globalEncoderPool = &zstdEncoderPool{
	pools: make(map[zstdEncoderKey]*sync.Pool),
}

// getEncoderFromPool retrieves an encoder from the pool for key,
// creating a new pool for that key if it doesn't exist.
func (p *zstdEncoderPool) getEncoderFromPool(key zstdEncoderKey) *zstd.Encoder {
	// Fast path: try to get pool without lock
	p.mu.RLock()
	pool, ok := p.pools[key]
	p.mu.RUnlock()

	if !ok {
		// Slow path: create new pool for this key
		p.mu.Lock()
		// Double-check after acquiring write lock
		pool, ok = p.pools[key]
		if !ok {
			pool = &sync.Pool{
				New: func() interface{} {
					opts := []zstd.EOption{zstd.WithZeroFrames(true), zstd.WithEncoderLevel(key.level), zstd.WithEncoderConcurrency(1), zstd.WithAllLitEntropyCompression(true)}
					if key.window > 0 {
						opts = append(opts, zstd.WithWindowSize(key.window))
					}
					enc, _ := zstd.NewWriter(nil, opts...)
					return enc
				},
			}
			p.pools[key] = pool
		}
		p.mu.Unlock()
	}

	return pool.Get().(*zstd.Encoder)
}

// putEncoderToPool returns an encoder to the pool after use.
func (p *zstdEncoderPool) putEncoderToPool(enc *zstd.Encoder, key zstdEncoderKey) {
	p.mu.RLock()
	pool, ok := p.pools[key]
	p.mu.RUnlock()

	if ok {
		// Reset encoder state before returning to pool to prevent memory leaks
		// and ensure clean state for next use
		enc.Reset(nil)
		pool.Put(enc)
	}
}

func getencoder() *zstd.Encoder {
	initEncoder.Do(func() {
		enc, _ = zstd.NewWriter(nil, zstd.WithZeroFrames(true), zstd.WithAllLitEntropyCompression(true))
	})
	return enc
}

func getdecoder() *zstd.Decoder {
	initDecoder.Do(func() {
		dec, _ = zstd.NewReader(nil)
	})
	return dec
}

func (zstdCodec) Decode(dst, src []byte) []byte {
	dst, err := (zstdCodec{}).DecodeWithError(dst, src)
	if err != nil {
		panic(err)
	}
	return dst
}

func (zstdCodec) DecodeWithError(dst, src []byte) ([]byte, error) {
	dst, err := getdecoder().DecodeAll(src, dst[:0])
	return dst, err
}

var globalDecoderPool = sync.Pool{
	New: func() interface{} {
		dec, _ := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
		return dec
	},
}

func (z *zstdcloser) Close() error {
	if z.Decoder == nil {
		return nil
	}
	_ = z.Reset(nil)
	globalDecoderPool.Put(z.Decoder)
	z.Decoder = nil
	return nil
}

func (zstdCodec) NewReader(r io.Reader) io.ReadCloser {
	dec := globalDecoderPool.Get().(*zstd.Decoder)
	_ = dec.Reset(r)
	return &zstdcloser{dec}
}

func (zstdCodec) NewWriter(w io.Writer) io.WriteCloser {
	ret, _ := zstd.NewWriter(w)
	return ret
}

func (zstdCodec) NewWriterLevel(w io.Writer, level int) (io.WriteCloser, error) {
	var compressLevel zstd.EncoderLevel
	if level == DefaultCompressionLevel {
		compressLevel = zstd.SpeedDefault
	} else {
		compressLevel = zstd.EncoderLevelFromZstd(level)
	}
	return zstd.NewWriter(w, zstd.WithEncoderLevel(compressLevel))
}

func (z zstdCodec) Encode(dst, src []byte) []byte {
	return getencoder().EncodeAll(src, dst[:0])
}

func (z zstdCodec) EncodeLevel(dst, src []byte, level int) []byte {
	compressLevel := zstd.EncoderLevelFromZstd(level)
	if level == DefaultCompressionLevel {
		compressLevel = zstd.SpeedDefault
	}

	// Get encoder from pool
	key := zstdKeyFor(compressLevel, len(src))
	enc := globalEncoderPool.getEncoderFromPool(key)
	defer globalEncoderPool.putEncoderToPool(enc, key)

	return enc.EncodeAll(src, dst[:0])
}

// from zstd.h, ZSTD_COMPRESSBOUND
func (zstdCodec) CompressBound(len int64) int64 {
	debug.Assert(len > 0, "len for zstd CompressBound should be > 0")
	extra := ((128 << 10) - len) >> 11
	if len >= (128 << 10) {
		extra = 0
	}
	return len + (len >> 8) + extra
}

func init() {
	RegisterCodec(Codecs.Zstd, zstdCodec{})
}
