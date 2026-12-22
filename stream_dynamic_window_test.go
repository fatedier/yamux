// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package yamux

import (
	"bytes"
	"io"
	"math"
	"net"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
)

func TestInitialStreamWindowSize(t *testing.T) {
	if initial := DefaultConfig().InitialStreamWindowSize; initial != 0 {
		t.Fatalf("default initial window = %d", initial)
	}
	const base = initialStreamWindow
	for _, tc := range []struct {
		name           string
		initial, limit uint32
		valid, dynamic bool
		target         uint32
	}{
		{"zero", 0, 2 * base, true, false, 2 * base},
		{"invalid maximum", 0, base - 1, false, false, 0},
		{"below minimum", base - 1, 2 * base, false, false, 0},
		{"minimum", base, 2 * base, true, true, base},
		{"intermediate", base + 1, 2 * base, true, true, base + 1},
		{"maximum", 2 * base, 2 * base, true, false, 2 * base},
		{"above maximum", 2*base + 1, 2 * base, false, false, 0},
		{"uint32 maximum", math.MaxUint32, math.MaxUint32, true, false, math.MaxUint32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.InitialStreamWindowSize, cfg.MaxStreamWindowSize = tc.initial, tc.limit
			clone := cfg.Clone()
			if clone == cfg || clone.InitialStreamWindowSize != tc.initial || clone.MaxStreamWindowSize != tc.limit {
				t.Fatalf("Clone lost window settings: %+v", clone)
			}
			if err := VerifyConfig(clone); (err == nil) != tc.valid {
				t.Fatalf("VerifyConfig = %v, want valid = %v", err, tc.valid)
			}
			if !tc.valid {
				return
			}
			s := &Session{config: clone}
			stream := newStream(s, 1, streamInit)
			if s.dynamicWindowEnabled() != tc.dynamic || stream.recvWindowTarget != tc.target || stream.recvWindow != base {
				t.Fatalf("dynamic=%v target=%d credit=%d", s.dynamicWindowEnabled(), stream.recvWindowTarget, stream.recvWindow)
			}
		})
	}
}

func TestDynamicWindowGrowth(t *testing.T) {
	resetSynctest(t, func(t *testing.T) {
		const base, rtt = initialStreamWindow, 20 * time.Millisecond
		cfg := testConfNoKeepAlive()
		cfg.InitialStreamWindowSize = base
		cfg.MaxStreamWindowSize = 5 * base
		cfg.KeepAliveInterval = time.Hour
		s, peer := newProbeSession(t, cfg)
		receiveProbe(t, peer, 0, rtt)
		stream := openResetWireStream(t, s, peer, true)
		if s.smoothedRTT() != rtt || stream.epochStart != time.Now() {
			t.Fatalf("initial RTT=%v epoch=%v", s.smoothedRTT(), stream.epochStart)
		}
		// Half a window must be consumed in strictly less than two RTTs.
		for _, tc := range []struct {
			elapsed time.Duration
			want    uint32
		}{
			{3 * rtt, base},
			{2 * rtt, base},
			{2*rtt - 1, 2 * base},
			{rtt, 4 * base},
			{rtt, 5 * base},
			{rtt, 5 * base},
		} {
			target := stream.recvWindowTarget
			buf := make([]byte, target/4)
			writeResetWireFrame(t, peer, typeData, 0, stream.id, make([]byte, target/2))
			if _, err := io.ReadFull(stream, buf); err != nil {
				t.Fatal(err)
			}
			if stream.epochBytes != uint64(len(buf)) || stream.recvWindowTarget != target {
				t.Fatalf("below threshold: bytes=%d target=%d", stream.epochBytes, stream.recvWindowTarget)
			}
			time.Sleep(tc.elapsed)
			read := resetAsync(func() error { _, err := io.ReadFull(stream, buf); return err })
			h := readResetWireHeader(t, peer)
			if err := awaitSendResult(t, read); err != nil {
				t.Fatal(err)
			}
			if h.Version() != 0 || h.MsgType() != typeWindowUpdate || h.Flags() != 0 || h.StreamID() != stream.id || h.Length() != tc.want-target/2 {
				t.Fatalf("after %v: update=%v, want delta=%d", tc.elapsed, h, tc.want-target/2)
			}
			if stream.recvWindowTarget != tc.want || stream.recvWindow != tc.want || stream.epochBytes != 0 || stream.epochStart != time.Now() {
				t.Fatalf("after %v: target=%d window=%d bytes=%d epoch=%v", tc.elapsed, stream.recvWindowTarget, stream.recvWindow, stream.epochBytes, stream.epochStart)
			}
		}
	})
}

func TestDynamicWindowUpdateLimits(t *testing.T) {
	const base = initialStreamWindow
	const half = uint64(base / 2)
	const large = math.MaxUint32/2 + 1
	for _, tc := range []struct {
		name         string
		target       uint32
		consumed     uint64
		rtt, elapsed time.Duration
		want         uint32
	}{
		{"no sample", base, half, 0, time.Millisecond, base},
		{"empty epoch", base, 0, time.Second, time.Millisecond, base},
		{"no epoch", base, half, time.Second, 0, base},
		{"spike below cutoff", base, half, time.Hour, 4*time.Second - 1, 2 * base},
		{"spike at cutoff", base, half, time.Hour, 4 * time.Second, base},
		{"fraction capped", base, math.MaxUint64, time.Second, 4 * time.Second, base},
		{"last safe double", large - 1, large, time.Second, time.Millisecond, math.MaxUint32 - 1},
		{"overflow", large, large, time.Second, time.Millisecond, math.MaxUint32},
		{"near maximum", math.MaxUint32 - 1, math.MaxUint32, time.Second, time.Millisecond, math.MaxUint32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetSynctest(t, func(t *testing.T) {
				var frame header
				conn := &scriptedDeadlineConn{write: func(p []byte) (int, error) {
					frame = append(header(nil), p...)
					return len(p), nil
				}}
				s := newSendTestSession(conn, time.Second)
				s.config.InitialStreamWindowSize = tc.target
				s.config.MaxStreamWindowSize = math.MaxUint32
				s.recordRTT(tc.rtt)
				stream := newStream(s, 1, streamEstablished)
				stream.recvBuf.seed([]byte{1})
				defer stream.recvBuf.discard()
				credit := tc.target/2 - 1
				stream.recvWindow = credit
				stream.epochBytes = tc.consumed
				if tc.elapsed != 0 {
					stream.epochStart = time.Now().Add(-tc.elapsed)
				}
				loop := startSendLoop(s)
				defer stopSendLoop(t, s, loop)
				if err := stream.sendWindowUpdate(); err != nil {
					t.Fatal(err)
				}
				if stream.recvWindowTarget != tc.want || stream.recvWindow != tc.want-1 || frame.Length() != tc.want-1-credit {
					t.Fatalf("target=%d credit=%d frame=%v, want target=%d", stream.recvWindowTarget, stream.recvWindow, frame, tc.want)
				}
				if s.smoothedRTT() != tc.rtt {
					t.Fatal("tuning changed the stored RTT")
				}
			})
		})
	}
}

func TestDynamicWindowInterop(t *testing.T) {
	resetSynctest(t, func(t *testing.T) {
		cfg := testConfNoKeepAlive()
		cfg.KeepAliveInterval = time.Hour
		cfg.MaxStreamWindowSize = 3 * initialStreamWindow
		cfg.LogOutput = io.Discard
		dynamic := cfg.Clone()
		dynamic.InitialStreamWindowSize = 2 * initialStreamWindow
		dynamic.MaxStreamWindowSize = 8 * initialStreamWindow
		a, b := net.Pipe()
		client, server := testClientServerConfig(t, a, b, dynamic, cfg)
		synctest.Wait()
		client.recordRTT(50 * time.Millisecond)
		payload := bytes.Repeat([]byte("0123456789abcdef"), 256*1024+1)
		transfer := func(from, to *Stream) {
			t.Helper()
			write := resetAsync(func() error {
				if _, err := from.Write(payload); err != nil {
					return err
				}
				return from.Close()
			})
			got, err := io.ReadAll(to)
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("read through FIN = %d/%d bytes, %v", len(got), len(payload), err)
			}
			if err := awaitSendResult(t, write); err != nil {
				t.Fatal(err)
			}
		}
		// Exercise the dynamic target on both SYN and ACK. The second
		// transfer must remain usable after the first direction sends FIN.
		for _, opener := range []*Session{client, server} {
			acceptor := server
			if opener == server {
				acceptor = client
			}
			out, err := opener.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			in, err := acceptor.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			for _, stream := range []*Stream{out, in} {
				want := cfg.MaxStreamWindowSize
				if stream.session == client {
					want = dynamic.InitialStreamWindowSize
				}
				if stream.recvWindowTarget != want || stream.recvWindow != want || stream.epochStart.IsZero() {
					t.Fatalf("opening window target=%d credit=%d epoch=%v", stream.recvWindowTarget, stream.recvWindow, stream.epochStart)
				}
			}
			transfer(out, in)
			transfer(in, out)
			synctest.Wait()
			for _, stream := range []*Stream{out, in} {
				if got, want := stream.recvWindowTarget, stream.session.config.MaxStreamWindowSize; got != want {
					t.Fatalf("final target = %d, want %d", got, want)
				}
			}
		}
	})
}

func TestDynamicWindowQueuedTimeout(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state streamState
		flags uint16
	}{
		{"SYN", streamInit, flagSYN},
		{"ACK", streamSYNReceived, flagACK},
		{"update", streamEstablished, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetSynctest(t, func(t *testing.T) {
				s := newSendTestSession(nil, time.Second)
				const target = 2 * initialStreamWindow
				s.config.InitialStreamWindowSize = target
				s.config.MaxStreamWindowSize = 2 * target
				s.recordRTT(time.Second)
				stream := newStream(s, 1, tc.state)
				start := time.Now().Add(-time.Millisecond)
				stream.epochStart, stream.epochBytes = start, uint64(target/2)
				update := resetAsync(stream.sendWindowUpdate)
				synctest.Wait()
				ready := <-s.sendCh
				h := header(ready.Hdr)
				want := target
				if tc.flags == 0 {
					want *= 2
				}
				stream.recvLock.Lock()
				queuedTarget, credit := stream.recvWindowTarget, stream.recvWindow
				epoch, consumed := stream.epochStart, stream.epochBytes
				stream.recvLock.Unlock()
				if h.Flags() != tc.flags || h.Length() != want-initialStreamWindow || queuedTarget != want || credit != want {
					t.Fatalf("queued update=%v target=%d credit=%d", h, queuedTarget, credit)
				}
				if epoch != time.Now() || consumed != 0 {
					t.Fatal("queued update did not start a new epoch")
				}
				time.Sleep(s.config.ConnectionWriteTimeout)
				if err := awaitSendResult(t, update); err != ErrConnectionWriteTimeout {
					t.Fatalf("queued update = %v", err)
				}
				if _, ok := ready.claim(); ok {
					t.Fatal("canceled update was still eligible for transmission")
				}
				if stream.recvWindowTarget != target || stream.recvWindow != initialStreamWindow || stream.state != tc.state {
					t.Fatalf("rollback target=%d credit=%d state=%d", stream.recvWindowTarget, stream.recvWindow, stream.state)
				}
				if stream.epochStart != start || stream.epochBytes != uint64(target/2) {
					t.Fatalf("rollback epoch=%v bytes=%d", stream.epochStart, stream.epochBytes)
				}
			})
		})
	}
}

func TestDynamicWindowQueuedResetDuringRead(t *testing.T) {
	const target = initialStreamWindow
	for _, tc := range []struct {
		name         string
		before, want uint64
	}{
		{"added", uint64(target / 2), uint64(target/2) + 3},
		{"saturated", math.MaxUint64 - 1, math.MaxUint64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream, conn := newResetTestStream(t)
			s := stream.session
			s.config.InitialStreamWindowSize = target
			s.config.MaxStreamWindowSize = 2 * target
			s.recordRTT(time.Second)
			blockResetTransport(t, s, conn)
			start := time.Now().Add(-time.Millisecond)
			stream.epochStart, stream.epochBytes = start, tc.before
			stream.recvBuf.seed([]byte("abc"))
			stream.recvWindow = target/2 - 3
			update := resetAsync(stream.sendWindowUpdate)
			// Take the queued request without claiming it, leaving the
			// reservation in place while Read drains the buffered bytes.
			var queued *sendReady
			select {
			case queued = <-s.sendCh:
			case <-time.After(time.Second):
				t.Fatal("window update was not queued")
			}
			if h := header(queued.Hdr); h.Length() != target+target/2 {
				t.Fatalf("growth delta = %v", h)
			}
			var buf [3]byte
			read := resetAsync(func() error { _, err := stream.Read(buf[:]); return err })
			// Read blocks on controlHdrLock after charging the new epoch.
			deadline := time.Now().Add(time.Second)
			for {
				stream.recvLock.Lock()
				consumed := stream.recvBuf.len() == 0 && stream.epochBytes == 3
				stream.recvLock.Unlock()
				if consumed {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("Read did not consume the queued epoch")
				}
				runtime.Gosched()
			}
			reset := resetAsync(stream.Reset)
			if err := awaitSendResult(t, update); err != ErrConnectionReset {
				t.Fatalf("queued update = %v", err)
			}
			if err := awaitSendResult(t, read); err != nil || string(buf[:]) != "abc" {
				t.Fatalf("concurrent read = %q, %v", buf, err)
			}
			if _, ok := queued.claim(); ok {
				t.Fatal("reset left a sendable window update")
			}
			if stream.recvWindowTarget != target || stream.recvWindow != target/2-3 || stream.epochStart != start || stream.epochBytes != tc.want {
				t.Fatalf("rollback target=%d credit=%d epoch=%v bytes=%d", stream.recvWindowTarget, stream.recvWindow, stream.epochStart, stream.epochBytes)
			}
			releaseControlledWrite(t, conn, controlledWriteResult{n: headerSize})
			assertRST(t, awaitControlledWrite(t, conn), stream.id)
			releaseControlledWrite(t, conn, controlledWriteResult{n: headerSize})
			if err := awaitSendResult(t, reset); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDynamicWindowCommittedReset(t *testing.T) {
	resetSynctest(t, func(t *testing.T) {
		stream, conn := newResetTestStream(t)
		const target = initialStreamWindow
		s := stream.session
		s.config.InitialStreamWindowSize = target
		s.config.MaxStreamWindowSize = 2 * target
		s.recordRTT(time.Second)
		stream.epochStart = time.Now().Add(-time.Millisecond)
		stream.epochBytes = math.MaxUint64 - 1
		stream.recvBuf.seed([]byte("abcd"))
		stream.recvWindow = target / 2
		if n, err := stream.Read(make([]byte, 2)); n != 2 || err != nil || stream.epochBytes != math.MaxUint64 {
			t.Fatalf("saturating read = %d, %v, bytes=%d", n, err, stream.epochBytes)
		}
		now := time.Now()
		read := resetAsync(func() error { _, err := stream.Read(make([]byte, 2)); return err })
		if h := header(awaitControlledWrite(t, conn)); h.MsgType() != typeWindowUpdate || h.Length() != target+target/2 {
			t.Fatalf("committed update = %v", h)
		}
		reset := resetAsync(stream.Reset)
		synctest.Wait()
		select {
		case err := <-read:
			t.Fatalf("committed read returned before write completion: %v", err)
		default:
		}
		releaseControlledWrite(t, conn, controlledWriteResult{err: io.ErrShortWrite})
		if err := awaitSendResult(t, read); err != nil {
			t.Fatalf("read after committed transport failure = %v", err)
		}
		if err := awaitSendResult(t, reset); err != ErrSessionShutdown {
			t.Fatalf("reset after failed write = %v", err)
		}
		if stream.recvWindowTarget != 2*target || stream.recvWindow != 2*target || stream.epochStart != now || stream.epochBytes != 0 {
			t.Fatalf("committed growth lost: target=%d credit=%d epoch=%v bytes=%d", stream.recvWindowTarget, stream.recvWindow, stream.epochStart, stream.epochBytes)
		}
	})
}

func TestDynamicWindowPartialFrameCredit(t *testing.T) {
	s := newSendTestSession(nil, time.Second)
	s.config.InitialStreamWindowSize = initialStreamWindow
	s.config.MaxStreamWindowSize = 2 * initialStreamWindow
	stream := newStream(s, 1, streamEstablished)
	h := make(header, headerSize)
	h.encode(typeData, 0, stream.id, 4)
	if err := stream.readData(h, 0, bytes.NewReader([]byte("abc"))); err != io.ErrUnexpectedEOF {
		t.Fatalf("truncated frame = %v", err)
	}
	defer stream.recvBuf.discard()
	// A partial read of an uncharged frame must not produce a negative delta.
	if n, err := stream.Read(make([]byte, 1)); n != 1 || err != nil {
		t.Fatalf("partial read = %d, %v", n, err)
	}
	if stream.recvWindow != initialStreamWindow || len(s.sendCh) != 0 {
		t.Fatalf("partial frame changed credit=%d queued=%d", stream.recvWindow, len(s.sendCh))
	}
}
