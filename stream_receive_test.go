// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package yamux

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"
)

func TestStreamReceiveCloseWaitsForPartialFrame(t *testing.T) {
	for _, mode := range []string{"timeout", "force close"} {
		for _, buffered := range []string{"", "buffered"} {
			t.Run(mode+"/"+buffered, func(t *testing.T) {
				resetSynctest(t, func(t *testing.T) {
					s, peer := resetWireSession(t)
					s.config.StreamCloseTimeout = time.Second
					stream := openResetWireStream(t, s, peer, true)
					if mode == "timeout" {
						closing := resetAsync(stream.Close)
						if h := readResetWireHeader(t, peer); h.Flags() != flagFIN {
							t.Fatalf("FIN: %v", h)
						}
						if err := awaitSendResult(t, closing); err != nil {
							t.Fatal(err)
						}
					}
					writeResetWireFrame(t, peer, typeData, 0, stream.id, []byte(buffered))
					h := header(make([]byte, headerSize))
					h.encode(typeData, 0, stream.id, 7)
					if err := writeFrame(peer, append(h, []byte("par")...)); err != nil {
						t.Fatal(err)
					}
					var got []byte
					read := resetAsync(func() error {
						var err error
						got, err = io.ReadAll(stream)
						return err
					})
					synctest.Wait() // DATA has only partially arrived; Read has drained published bytes.
					if mode == "timeout" {
						time.Sleep(time.Second)
						assertRST(t, readResetWireHeader(t, peer), stream.id)
					} else {
						stream.forceClose()
					}
					synctest.Wait()
					select {
					case err := <-read:
						t.Fatalf("ReadAll returned before the DATA tail: %q, %v", got, err)
					default:
					}
					if err := writeFrame(peer, []byte("tial")); err != nil {
						t.Fatal(err)
					}
					if err := awaitSendResult(t, read); err != nil || string(got) != buffered+"partial" {
						t.Fatalf("ReadAll lost DATA: %q, %v", got, err)
					}
					// A frame dispatched after the terminal transition cannot make
					// data readable after EOF, even if its stream pointer was retained.
					writeResetWireFrame(t, peer, typeData, 0, stream.id, []byte("late"))
					synctest.Wait()
					if n, err := stream.Read(make([]byte, 8)); n != 0 || err != io.EOF {
						t.Fatalf("Read after EOF: %d, %v", n, err)
					}
					next := openResetWireStream(t, s, peer, true)
					writeResetWireFrame(t, peer, typeData, 0, next.id, []byte("ok"))
					buf := make([]byte, 2)
					if _, err := io.ReadFull(next, buf); err != nil || string(buf) != "ok" {
						t.Fatalf("framing lost: %q, %v", buf, err)
					}
				})
			})
		}
	}
}

func TestStreamReceiveCloseWaitsForFailedFrame(t *testing.T) {
	transportErr := errors.New("partial DATA transport failed")
	for _, failure := range []error{io.EOF, transportErr} {
		t.Run(failure.Error(), func(t *testing.T) {
			resetSynctest(t, func(t *testing.T) {
				stream, _ := newResetTestStream(t)
				reader, writer := io.Pipe()
				defer func() { _ = reader.Close(); _ = writer.Close() }()
				h := header(make([]byte, headerSize))
				h.encode(typeData, 0, stream.id, 7)
				received := resetAsync(func() error { return stream.readData(h, 0, reader) })
				if _, err := writer.Write([]byte("par")); err != nil {
					t.Fatal(err)
				}
				stream.forceClose()
				var got []byte
				read := resetAsync(func() error {
					var err error
					got, err = io.ReadAll(stream)
					return err
				})
				synctest.Wait()
				select {
				case err := <-read:
					t.Fatalf("EOF before the partial frame finished: %q, %v", got, err)
				default:
				}
				if err := writer.CloseWithError(failure); err != nil {
					t.Fatal(err)
				}
				want := failure
				if failure == io.EOF {
					want = io.ErrUnexpectedEOF
				}
				if err := awaitSendResult(t, received); err != want {
					t.Fatalf("readData = %v, want %v", err, want)
				}
				if err := awaitSendResult(t, read); err != nil || string(got) != "par" {
					t.Fatalf("partial bytes lost: %q, %v", got, err)
				}
			})
		})
	}
}

func TestStreamReceiveReadAndShrinkDuringFrame(t *testing.T) {
	resetSynctest(t, func(t *testing.T) {
		s, peer := resetWireSession(t)
		stream := openResetWireStream(t, s, peer, true)
		writeResetWireFrame(t, peer, typeData, 0, stream.id, []byte("old"))
		h := header(make([]byte, headerSize))
		h.encode(typeData, 0, stream.id, 7)
		if err := writeFrame(peer, append(h, []byte("par")...)); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 3)
		if _, err := io.ReadFull(stream, buf); err != nil || string(buf) != "old" {
			t.Fatalf("published data: %q, %v", buf, err)
		}
		stream.Shrink()
		if err := writeFrame(peer, []byte("tial")); err != nil {
			t.Fatal(err)
		}
		buf = make([]byte, 7)
		if _, err := io.ReadFull(stream, buf); err != nil || string(buf) != "partial" {
			t.Fatalf("reserved data: %q, %v", buf, err)
		}
		stream.Shrink()
		stream.recvLock.Lock()
		retained := stream.recvBuf.chunks != nil
		stream.recvLock.Unlock()
		if retained {
			t.Fatal("Shrink retained idle receive storage")
		}
	})
}

func TestStreamReceiveBufferedAllocations(t *testing.T) {
	for _, size := range []int{32 * 1024, 128 * 1024} {
		payload := make([]byte, size)
		s := newStream(newSendTestSession(nil, time.Second), 1, streamEstablished)
		s.recvBuf.seed([]byte{0})
		h := header(make([]byte, headerSize))
		h.encode(typeData, 0, s.id, uint32(size))
		reader := bytes.NewReader(payload)
		warmChunkPool(size)
		allocs := testing.AllocsPerRun(100, func() {
			reader.Reset(payload)
			if err := s.readData(h, 0, reader); err != nil {
				t.Fatal(err)
			}
			// Model a consumer that always leaves one byte buffered, then
			// returns flow-control credit. No network or sender allocation.
			s.recvBuf.consume(size)
			s.recvWindow += uint32(size)
		})
		if allocs != 0 {
			t.Fatalf("%d-byte buffered DATA allocated %g objects/frame, want 0", size, allocs)
		}
		if got := s.recvBuf.len(); got != 1 {
			t.Fatalf("buffered bytes after %d-byte DATA = %d, want 1", size, got)
		}
	}
}

func TestStreamReceiveMultiChunk(t *testing.T) {
	transportErr := errors.New("DATA read failure")
	for _, size := range []int{128 << 10, 300 << 10} {
		payload := make([]byte, size)
		for i := range payload {
			payload[i] = byte(i + i/maxChunkSize)
		}
		// Fragment the prefix, then return the last byte and error together.
		endWith := func(n int, err error) io.Reader {
			return io.MultiReader(
				&fragmentedReader{data: payload[:n-1], step: 4093},
				&terminalErrorReader{data: payload[n-1 : n], err: err},
			)
		}
		partial := size - 17001
		for _, tc := range []struct {
			name    string
			reader  io.Reader
			want    int
			wantErr error
		}{
			{"complete", bytes.NewReader(payload), size, nil},
			{"final EOF", endWith(size, io.EOF), size, nil},
			{"partial failure", endWith(partial, transportErr), partial, transportErr},
			{"partial EOF", endWith(partial, io.EOF), partial, io.ErrUnexpectedEOF},
			{"final failure", endWith(size, transportErr), size, transportErr},
			{"chunk boundary EOF", bytes.NewReader(payload[:maxChunkSize]), maxChunkSize, io.ErrUnexpectedEOF},
			{"immediate failure", &terminalErrorReader{err: transportErr}, 0, transportErr},
		} {
			t.Run(fmt.Sprintf("%d/%s", size, tc.name), func(t *testing.T) {
				session := newSendTestSession(nil, time.Second)
				session.config.MaxStreamWindowSize = 1 << 20
				s := newStream(session, 1, streamEstablished)
				s.recvWindow = s.recvWindowTarget
				h := header(make([]byte, headerSize))
				h.encode(typeData, flagFIN, s.id, uint32(size))
				if err := s.readData(h, flagFIN, tc.reader); err != tc.wantErr {
					t.Fatalf("readData = %v, want %v", err, tc.wantErr)
				}
				wantWindow, wantState := s.recvWindowTarget, streamEstablished
				if tc.wantErr == nil {
					wantWindow -= uint32(size)
					wantState = streamRemoteClose
				}
				if s.recvInFlight || s.recvWindow != wantWindow || s.state != wantState {
					t.Fatalf("inFlight=%v window=%d state=%d, want false/%d/%d", s.recvInFlight, s.recvWindow, s.state, wantWindow, wantState)
				}
				if s.recvBuf.len() != tc.want || s.recvBuf.count != (tc.want+maxChunkSize-1)/maxChunkSize {
					t.Fatalf("buffered %d bytes in %d chunks, want %d bytes", s.recvBuf.len(), s.recvBuf.count, tc.want)
				}
				if tc.want == 0 {
					s.recvBuf.assertReleased(t)
					return
				}
				got := make([]byte, size)
				if n, err := s.Read(got); err != nil || n != tc.want || !bytes.Equal(got[:n], payload[:tc.want]) {
					t.Fatalf("Read = %d, %v, want %d matching bytes", n, err, tc.want)
				}
				if tc.wantErr == nil {
					if n, err := s.Read(got); n != 0 || err != io.EOF {
						t.Fatalf("Read after FIN = %d, %v", n, err)
					}
				}
			})
		}
	}
}

func TestStreamReceiveResetDuringMultiChunk(t *testing.T) {
	// In the larger case five complete chunks, including one overflow chunk,
	// are staged before Reset races the last transport read.
	for _, size := range []int{128 << 10, 384 << 10} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			resetSynctest(t, func(t *testing.T) {
				s, conn := newResetTestStream(t)
				s.recvBuf.seed([]byte("old"))
				s.recvWindowTarget = 1 << 20
				window := s.recvWindowTarget - 3
				s.recvWindow = window
				reader, writer := io.Pipe()
				defer func() { _ = reader.Close(); _ = writer.Close() }()
				h := header(make([]byte, headerSize))
				h.encode(typeData, 0, s.id, uint32(size))
				received := resetAsync(func() error { return s.readData(h, 0, reader) })
				if _, err := writer.Write(make([]byte, size-1)); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				s.recvLock.Lock()
				inFlight, buffered := s.recvInFlight, s.recvBuf.bytes()
				s.recvLock.Unlock()
				if !inFlight || string(buffered) != "old" {
					t.Fatalf("inFlight=%v published=%d bytes before final read", inFlight, len(buffered))
				}
				reset := resetAsync(s.Reset)
				assertRST(t, awaitControlledWrite(t, conn), s.id)
				releaseControlledWrite(t, conn, controlledWriteResult{n: headerSize})
				if err := awaitSendResult(t, reset); err != nil {
					t.Fatal(err)
				}
				assertResetIO(t, s)
				if _, err := writer.Write([]byte{1}); err != nil {
					t.Fatal(err)
				}
				if err := awaitSendResult(t, received); err != nil {
					t.Fatal(err)
				}
				assertResetIO(t, s)
				if s.recvInFlight || s.recvWindow != window {
					t.Fatalf("after reset: inFlight=%v window=%d, want false/%d", s.recvInFlight, s.recvWindow, window)
				}
			})
		})
	}
}

func TestStreamReceiveShrink(t *testing.T) {
	s := newStream(newSendTestSession(nil, time.Second), 1, streamEstablished)
	b := &s.recvBuf
	for range 16 {
		b.seedSlot("ab")
	}
	b.consume(1)
	want := b.bytes()
	for _, inFlight := range []bool{false, true} {
		s.recvInFlight = inFlight
		s.Shrink()
		s.Shrink()
		if !bytes.Equal(b.bytes(), want) {
			t.Fatalf("Shrink changed buffered bytes with inFlight=%v", inFlight)
		}
	}
	b.consume(b.len())
	if cap(b.chunks) != 16 {
		t.Fatalf("expected a reusable 16-slot ring, got %d", cap(b.chunks))
	}
	s.Shrink()
	s.Shrink()
	if cap(b.chunks) != 16 {
		t.Fatal("Shrink released the ring during a frame")
	}
	s.recvInFlight = false
	s.Shrink()
	s.Shrink()
	b.assertReleased(t)
}

func TestStreamReceiveWindowTarget(t *testing.T) {
	conn := newControlledWriteConn()
	session := newSendTestSession(conn, time.Second)
	session.config.MaxStreamWindowSize = 2 * initialStreamWindow
	s := newStream(session, 1, streamEstablished)
	if s.recvWindowTarget != session.config.MaxStreamWindowSize || s.recvWindow != initialStreamWindow {
		t.Fatalf("initial target=%d window=%d", s.recvWindowTarget, s.recvWindow)
	}
	s.recvWindowTarget = 4 * initialStreamWindow
	s.recvWindow = s.recvWindowTarget / 2
	s.recvBuf.seed([]byte{1})
	// The buffered byte keeps the delta one byte below half the target.
	if canceled, err := s.sendWindowUpdateWithHooks(nil); canceled || err != nil {
		t.Fatalf("below threshold: canceled=%v err=%v", canceled, err)
	}
	s.recvWindow--
	done := startSendLoop(session)
	defer stopSendLoop(t, session, done)
	update := resetAsync(s.sendWindowUpdate)
	frame := header(awaitControlledWrite(t, conn))
	releaseControlledWrite(t, conn, controlledWriteResult{n: headerSize})
	if err := awaitSendResult(t, update); err != nil {
		t.Fatal(err)
	}
	if frame.MsgType() != typeWindowUpdate || frame.Length() != s.recvWindowTarget/2 || s.recvWindow != s.recvWindowTarget-1 {
		t.Fatalf("window update=%v window=%d target=%d", frame, s.recvWindow, s.recvWindowTarget)
	}
}
