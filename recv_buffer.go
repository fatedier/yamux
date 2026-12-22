// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package yamux

import (
	"math/bits"
	"sync"
)

const (
	minChunkSize = 1024
	maxChunkSize = 64 * 1024
)

// Pool pointers so returning a chunk does not allocate a boxed slice header.
var chunkPools [7]sync.Pool

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// chunkBucket rounds up to the next power of two in [1 KiB, 64 KiB].
func chunkBucket(size int) int {
	size = minInt(max(size, minChunkSize), maxChunkSize)
	return bits.Len(uint((size - 1) / minChunkSize))
}

// getChunk returns a full slab. Larger frames use multiple slabs.
func getChunk(size int) *[]byte {
	bucket := chunkBucket(size)
	if ptr, ok := chunkPools[bucket].Get().(*[]byte); ok {
		return ptr
	}
	buf := make([]byte, minChunkSize<<bucket)
	return &buf
}

func putChunk(ptr *[]byte) {
	if ptr == nil {
		return
	}
	size := cap(*ptr)
	bucket := chunkBucket(size)
	if size != minChunkSize<<bucket {
		return
	}
	*ptr = (*ptr)[:size]
	chunkPools[bucket].Put(ptr)
}

type recvChunk struct {
	poolPtr *[]byte
	data    []byte
}

// recvBuffer is a power-of-two ring of published chunks, protected by recvLock.
type recvBuffer struct {
	chunks   []recvChunk
	head     int
	count    int
	readOff  int
	bytesLen int
}

func (b *recvBuffer) len() int { return b.bytesLen }

// push packs small frames into the tail so slab usage scales with buffered
// bytes. Split an incoming chunk only if either slab is less than half full.
func (b *recvBuffer) push(chunk recvChunk) {
	if len(chunk.data) == 0 {
		putChunk(chunk.poolPtr)
		return
	}
	if b.count > 0 {
		tail := &b.chunks[(b.head+b.count-1)&(len(b.chunks)-1)]
		tailCap := cap(*tail.poolPtr)
		spare := tailCap - len(tail.data)
		if len(chunk.data) <= spare {
			tail.data = append(tail.data, chunk.data...)
			putChunk(chunk.poolPtr)
			b.bytesLen += len(chunk.data)
			return
		}
		if spare > 0 && (len(tail.data) < tailCap/2 || len(chunk.data) < cap(*chunk.poolPtr)/2) {
			copied := copy((*tail.poolPtr)[len(tail.data):tailCap], chunk.data)
			tail.data = (*tail.poolPtr)[:len(tail.data)+copied]
			b.bytesLen += copied
			chunk.data = chunk.data[copied:]
		}
	}

	// Keep the remainder at offset zero so all unused capacity is available
	// to subsequent pushes, even when the tail is also a partially read head.
	if chunkBucket(len(chunk.data)) < chunkBucket(cap(*chunk.poolPtr)) {
		smallPtr := getChunk(len(chunk.data))
		n := copy(*smallPtr, chunk.data)
		putChunk(chunk.poolPtr)
		chunk = recvChunk{poolPtr: smallPtr, data: (*smallPtr)[:n]}
	} else if cap(chunk.data) < cap(*chunk.poolPtr) {
		n := copy(*chunk.poolPtr, chunk.data)
		chunk.data = (*chunk.poolPtr)[:n]
	}
	b.pushRaw(chunk)
}

func (b *recvBuffer) pushRaw(chunk recvChunk) {
	if b.count == len(b.chunks) {
		grown := make([]recvChunk, max(4, 2*len(b.chunks)))
		for i := range b.count {
			grown[i] = b.chunks[(b.head+i)&(len(b.chunks)-1)]
		}
		b.chunks = grown
		b.head = 0
	}
	b.chunks[(b.head+b.count)&(len(b.chunks)-1)] = chunk
	b.count++
	b.bytesLen += len(chunk.data)
}

func (b *recvBuffer) Read(dst []byte) int {
	n := 0
	for n < len(dst) && b.bytesLen > 0 {
		copied := copy(dst[n:], b.chunks[b.head].data[b.readOff:])
		b.advance(copied)
		n += copied
	}
	return n
}

// advance consumes n bytes from the head chunk only.
func (b *recvBuffer) advance(n int) {
	b.bytesLen -= n
	b.readOff += n
	chunk := &b.chunks[b.head]
	if b.readOff < len(chunk.data) {
		return
	}
	putChunk(chunk.poolPtr)
	*chunk = recvChunk{}
	b.head = (b.head + 1) & (len(b.chunks) - 1)
	b.count--
	b.readOff = 0
	if b.count == 0 && cap(b.chunks) > 16 {
		b.releaseIfEmpty()
	}
}

// consume discards up to n bytes without copying them.
func (b *recvBuffer) consume(n int) {
	for n > 0 && b.count > 0 {
		step := minInt(n, len(b.chunks[b.head].data)-b.readOff)
		b.advance(step)
		n -= step
	}
}

func (b *recvBuffer) discard() {
	b.consume(b.bytesLen)
	b.releaseIfEmpty()
}

func (b *recvBuffer) releaseIfEmpty() {
	if b.bytesLen == 0 {
		*b = recvBuffer{}
	}
}
