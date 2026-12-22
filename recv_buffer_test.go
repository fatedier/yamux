// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package yamux

import (
	"bytes"
	"io"
	"testing"
	"time"
)

// seed gives the buffer its own pooled copy of the test payload.
func (b *recvBuffer) seed(payload []byte) {
	for len(payload) > 0 {
		ptr := getChunk(len(payload))
		n := copy(*ptr, payload)
		b.push(recvChunk{poolPtr: ptr, data: (*ptr)[:n]})
		payload = payload[n:]
	}
}

// seedSlot bypasses coalescing for tests that need a specific ring layout.
func (b *recvBuffer) seedSlot(payload string) {
	ptr := getChunk(len(payload))
	data := (*ptr)[:len(payload)]
	copy(data, payload)
	b.pushRaw(recvChunk{poolPtr: ptr, data: data})
}

func (b *recvBuffer) bytes() []byte {
	out := make([]byte, 0, b.bytesLen)
	off := b.readOff
	for i := range b.count {
		chunk := b.chunks[(b.head+i)&(len(b.chunks)-1)]
		out = append(out, chunk.data[off:]...)
		off = 0
	}
	return out
}

func (b *recvBuffer) chunkCapacity() int {
	total := 0
	for _, chunk := range b.chunks {
		if chunk.poolPtr != nil {
			total += cap(*chunk.poolPtr)
		}
	}
	return total
}

func (b *recvBuffer) assertReleased(t *testing.T) {
	t.Helper()
	if b.chunks != nil || b.head != 0 || b.count != 0 || b.readOff != 0 || b.bytesLen != 0 {
		t.Fatalf("receive buffer retained ring cap=%d head=%d count=%d readOff=%d bytes=%d",
			cap(b.chunks), b.head, b.count, b.readOff, b.bytesLen)
	}
}

// The race detector randomly drops some sync.Pool puts. Warm enough slabs to
// measure steady-state reuse over 100 runs even with those drops.
func warmChunkPool(size int) {
	var ptrs [128]*[]byte
	for i := range ptrs {
		ptrs[i] = getChunk(size)
	}
	for _, ptr := range ptrs {
		putChunk(ptr)
	}
}

func TestRecvBufferChunkPools(t *testing.T) {
	putChunk(nil)
	for _, capacity := range []int{0, 1023, 1025, 65535, 65537, 131072} {
		buf := make([]byte, 0, capacity)
		putChunk(&buf)
		if len(buf) != 0 {
			t.Fatalf("accepted invalid pool capacity %d", capacity)
		}
	}
	for _, tc := range []struct{ size, bucket, capacity int }{
		{1, 0, 1024}, {1024, 0, 1024}, {1025, 1, 2048}, {2048, 1, 2048},
		{2049, 2, 4096}, {4097, 3, 8192}, {8193, 4, 16384}, {16385, 5, 32768},
		{32769, 6, 65536}, {65536, 6, 65536}, {65537, 6, 65536},
	} {
		if got := chunkBucket(tc.size); got != tc.bucket {
			t.Fatalf("chunkBucket(%d) = %d, want %d", tc.size, got, tc.bucket)
		}
		ptr := getChunk(tc.size)
		if len(*ptr) != tc.capacity || cap(*ptr) != tc.capacity {
			t.Fatalf("getChunk(%d) len=%d cap=%d, want %d", tc.size, len(*ptr), cap(*ptr), tc.capacity)
		}
		*ptr = (*ptr)[:1]
		putChunk(ptr)
		ptr = getChunk(tc.capacity)
		if len(*ptr) != tc.capacity || cap(*ptr) != tc.capacity {
			t.Fatalf("reused chunk len=%d cap=%d, want %d", len(*ptr), cap(*ptr), tc.capacity)
		}
		putChunk(ptr)
	}
}

func TestRecvBufferChunkAllocations(t *testing.T) {
	for size := minChunkSize; size <= maxChunkSize; size *= 2 {
		warmChunkPool(size)
		if allocs := testing.AllocsPerRun(100, func() { putChunk(getChunk(size)) }); allocs != 0 {
			t.Fatalf("%d-byte getChunk/putChunk allocated %g objects, want 0", size, allocs)
		}
	}
}

func TestRecvBufferWrappedGrowth(t *testing.T) {
	var b recvBuffer
	for _, data := range []string{"ab", "cd", "ef", "gh"} {
		b.seedSlot(data)
	}
	buf := make([]byte, 5)
	if n := b.Read(buf); n != 5 || string(buf) != "abcde" {
		t.Fatalf("initial read = %d, %q", n, buf)
	}
	for _, slot := range b.chunks[:2] {
		if slot.poolPtr != nil || slot.data != nil {
			t.Fatal("fully consumed chunk retained")
		}
	}
	for _, data := range []string{"ij", "kl", "mn"} {
		b.seedSlot(data)
	}
	if got := b.bytes(); string(got) != "fghijklmn" || b.len() != len(got) || b.count != 5 || len(b.chunks) != 8 {
		t.Fatalf("after wrapped growth: data=%q bytes=%d count=%d ring=%d", got, b.len(), b.count, len(b.chunks))
	}
	if n := b.Read(nil); n != 0 || b.len() != 9 {
		t.Fatal("empty read consumed bytes")
	}
	b.consume(4)
	if got := b.bytes(); string(got) != "jklmn" {
		t.Fatalf("after partial consumption: %q", got)
	}
	slots := b.chunks
	b.discard()
	b.assertReleased(t)
	for _, slot := range slots {
		if slot.poolPtr != nil || slot.data != nil {
			t.Fatal("discard left a reference in the ring")
		}
	}
}

func TestRecvBufferBacklog(t *testing.T) {
	const backlog = 6 << 20
	session := newSendTestSession(nil, time.Second)
	session.config.MaxStreamWindowSize = backlog
	s := newStream(session, 1, streamEstablished)
	s.recvWindow = backlog
	payload := make([]byte, backlog)
	for i := range payload {
		payload[i] = byte(i + i/maxChunkSize)
	}
	h := header(make([]byte, headerSize))
	h.encode(typeData, 0, s.id, initialStreamWindow)
	reader := bytes.NewReader(payload)
	for range backlog / initialStreamWindow {
		if err := s.readData(h, 0, reader); err != nil {
			t.Fatal(err)
		}
	}
	b := &s.recvBuf
	if b.len() != backlog || s.recvWindow != 0 {
		t.Fatalf("buffered=%d window=%d", b.len(), s.recvWindow)
	}
	for _, chunk := range b.chunks {
		if chunk.poolPtr != nil && cap(*chunk.poolPtr) > 64*1024 {
			t.Fatalf("oversized slab: %d", cap(*chunk.poolPtr))
		}
	}
	if capacity := b.chunkCapacity(); capacity < backlog || capacity > backlog+64*1024 {
		t.Fatalf("6 MiB backlog retained %d bytes of slabs", capacity)
	}
	got := make([]byte, backlog+1)
	if n := b.Read(got); n != backlog || !bytes.Equal(got[:n], payload) {
		t.Fatalf("draining backlog returned %d bytes or mismatched payload", n)
	}
	b.assertReleased(t)
}

func TestRecvBufferSmallFrames(t *testing.T) {
	const window = int(initialStreamWindow)
	payload := make([]byte, window)
	for i := range payload {
		payload[i] = byte(i + i/251)
	}
	for _, tc := range []struct {
		name    string
		sizes   []int
		partial bool
	}{
		{"one byte", []int{1}, false},
		{"one byte and 1 KiB", []int{1, 1024}, false},
		{"one byte and 1025 bytes", []int{1, 1025}, false},
		{"one byte and 64 KiB", []int{1, 65536}, false},
		{"513 bytes", []int{513}, false},
		{"1025 bytes", []int{1025}, false},
		{"partially read head", []int{1}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Allow Read to send a window update when it drains the backlog.
			session := newSendTestSession(&scriptedDeadlineConn{write: io.Discard.Write}, time.Second)
			done := startSendLoop(session)
			defer stopSendLoop(t, session, done)
			s := newStream(session, 1, streamEstablished)
			h := header(make([]byte, headerSize))
			reader := bytes.NewReader(payload)
			feed := func(size int) {
				h.encode(typeData, 0, s.id, uint32(size))
				if err := s.readData(h, 0, reader); err != nil {
					t.Fatalf("receiving %d bytes: %v", size, err)
				}
			}
			want := payload
			if tc.partial {
				feed(513)
				prefix := make([]byte, 137)
				if n, err := s.Read(prefix); err != nil || n != len(prefix) || !bytes.Equal(prefix, payload[:n]) {
					t.Fatalf("partial read = %d, %v or mismatched bytes", n, err)
				}
				want = payload[len(prefix):]
			}
			for i := 0; reader.Len() > 0; i++ {
				feed(minInt(tc.sizes[i%len(tc.sizes)], reader.Len()))
			}

			b := &s.recvBuf
			if s.recvWindow != 0 || b.len() != len(want) {
				t.Fatalf("window=%d buffered=%d, want 0 and %d", s.recvWindow, b.len(), len(want))
			}
			capacity, slots := b.chunkCapacity(), cap(b.chunks)
			t.Logf("buffered=%d slab capacity=%d ring slots=%d", b.len(), capacity, slots)
			if len(tc.sizes) == 1 && tc.sizes[0] == 1 {
				if capacity > window+maxChunkSize || slots > 512 {
					t.Fatalf("one-byte frames retained %d bytes and %d slots", capacity, slots)
				}
			} else if capacity > 2*window+maxChunkSize {
				t.Fatalf("mixed frames retained %d bytes", capacity)
			}
			for i := range b.count {
				chunk := b.chunks[(b.head+i)&(len(b.chunks)-1)]
				if cap(chunk.data) != cap(*chunk.poolPtr) {
					t.Fatalf("chunk %d: data cap=%d slab cap=%d", i, cap(chunk.data), cap(*chunk.poolPtr))
				}
				if chunkBucket(len(chunk.data)) != chunkBucket(cap(*chunk.poolPtr)) {
					t.Fatalf("chunk %d retained %d bytes for %d bytes of data", i, cap(*chunk.poolPtr), len(chunk.data))
				}
			}
			got := make([]byte, len(want))
			if n, err := s.Read(got); err != nil || n != len(want) || !bytes.Equal(got, want) {
				t.Fatalf("drain = %d, %v, want %d matching bytes", n, err, len(want))
			}
			if slots <= 16 {
				// Small rings are reusable after drain, but must hold no slabs.
				if b.count != 0 || b.chunkCapacity() != 0 {
					t.Fatal("drained ring retained chunks")
				}
				s.Shrink()
			}
			b.assertReleased(t)
		})
	}
}

func TestRecvBufferEmptyPush(t *testing.T) {
	var b recvBuffer
	b.push(recvChunk{poolPtr: getChunk(1024), data: nil})
	b.assertReleased(t)
}
