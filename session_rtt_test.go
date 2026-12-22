// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package yamux

import (
	"io"
	"math"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestSessionSmoothedRTT(t *testing.T) {
	s := new(Session)
	for _, tc := range []struct{ sample, want time.Duration }{
		{0, 0}, {-1, 0}, {11, 11}, {7, 8}, {0, 8}, {-1, 8},
		{math.MaxInt64, math.MaxInt64/2 + 4},
	} {
		s.recordRTT(tc.sample)
		if got := s.smoothedRTT(); got != tc.want {
			t.Fatalf("after sample %v: got %v, want %v", tc.sample, got, tc.want)
		}
	}

	// Identical concurrent samples give the same result in any order.
	want := s.smoothedRTT()
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() { s.recordRTT(2) })
		want = want/2 + 1
	}
	wg.Wait()
	if got := s.smoothedRTT(); got != want {
		t.Fatalf("concurrent samples: got %v, want %v", got, want)
	}
}

func TestSessionRTTEarlyPong(t *testing.T) {
	resetSynctest(t, func(t *testing.T) {
		conn := newControlledWriteConn()
		s := newSendTestSession(conn, time.Second)
		s.config.InitialStreamWindowSize = initialStreamWindow
		s.config.MaxStreamWindowSize = 2 * initialStreamWindow

		var rtt time.Duration
		ping := resetAsync(func() error {
			var err error
			rtt, err = s.Ping()
			return err
		})
		checkProbes(t, s, 1, 1)
		time.Sleep(50 * time.Millisecond) // Leave the ping queued before commitment.
		loop := startSendLoop(s)
		defer stopSendLoop(t, s, loop)
		defer func() { _ = conn.Close() }()
		h := header(awaitControlledWrite(t, conn))
		const delay = 20 * time.Millisecond
		time.Sleep(delay)
		h.encode(typePing, flagACK, 0, h.Length())
		if err := s.handlePing(h); err != nil {
			t.Fatal(err)
		}
		// The peer responded, but the transport has not returned from Write.
		time.Sleep(30 * time.Millisecond)
		releaseControlledWrite(t, conn, controlledWriteResult{n: headerSize})
		if err := awaitSendResult(t, ping); err != nil {
			t.Fatal(err)
		}
		if rtt != delay || s.smoothedRTT() != delay {
			t.Fatalf("early pong: RTT=%v smoothed=%v, want %v", rtt, s.smoothedRTT(), delay)
		}
		checkProbes(t, s, 1, 0)

		// Reading half the window in 30 ms qualifies for growth at a 20 ms RTT.
		stream := newStream(s, 1, streamEstablished)
		stream.epochStart = time.Now().Add(-30 * time.Millisecond)
		stream.epochBytes = uint64(initialStreamWindow / 2)
		stream.recvWindow = initialStreamWindow / 2
		update := resetAsync(stream.sendWindowUpdate)
		frame := header(awaitControlledWrite(t, conn))
		releaseControlledWrite(t, conn, controlledWriteResult{n: headerSize})
		if err := awaitSendResult(t, update); err != nil {
			t.Fatal(err)
		}
		if stream.recvWindowTarget != 2*initialStreamWindow || frame.Length() != 3*initialStreamWindow/2 {
			t.Fatalf("window target=%d update=%v", stream.recvWindowTarget, frame)
		}
	})
}

func TestSessionRTTEarlyPongSendTimeout(t *testing.T) {
	resetSynctest(t, func(t *testing.T) {
		conn := newControlledWriteConn()
		s := newSendTestSession(conn, 100*time.Millisecond)
		loop := startSendLoop(s)
		defer stopSendLoop(t, s, loop)
		defer func() { _ = conn.Close() }()
		ping := resetAsync(func() error { _, err := s.Ping(); return err })
		h := header(awaitControlledWrite(t, conn))
		time.Sleep(20 * time.Millisecond)
		h.encode(typePing, flagACK, 0, h.Length())
		if err := s.handlePing(h); err != nil {
			t.Fatal(err)
		}
		// The send wait times out before Ping can consume the stored timestamp.
		if err := awaitSendResult(t, ping); err != ErrConnectionWriteTimeout || s.smoothedRTT() != 0 {
			t.Fatalf("timed out send: err=%v smoothed=%v", err, s.smoothedRTT())
		}
		checkProbes(t, s, 1, 0)
		releaseControlledWrite(t, conn, controlledWriteResult{n: headerSize})
	})
}

func newProbeSession(t *testing.T, cfg *Config) (*Session, net.Conn) {
	t.Helper()
	local, peer := net.Pipe()
	cfg.LogOutput = io.Discard
	s, err := Client(local, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(); _ = peer.Close() })
	if cap(s.pingCh) != 32 {
		t.Fatalf("ping queue capacity = %d", cap(s.pingCh))
	}
	return s, peer
}

func checkProbes(t *testing.T, s *Session, sent uint32, pending int) {
	t.Helper()
	synctest.Wait()
	s.pingLock.Lock()
	defer s.pingLock.Unlock()
	if s.pingID != sent || len(s.pings) != pending {
		t.Fatalf("pings sent/pending = %d/%d, want %d/%d", s.pingID, len(s.pings), sent, pending)
	}
	if pending == 0 && len(s.pingAckTimes) != 0 {
		t.Fatalf("retained pong timestamps = %d", len(s.pingAckTimes))
	}
}

func receiveProbe(t *testing.T, peer net.Conn, id uint32, delay time.Duration) {
	t.Helper()
	h := readResetWireHeader(t, peer)
	if h.Version() != 0 || h.MsgType() != typePing || h.Flags() != flagSYN || h.StreamID() != 0 || h.Length() != id {
		t.Fatalf("probe %d = %v", id, h)
	}
	synctest.Wait() // Ping has completed its write and is waiting for the reply.
	if delay > 0 {
		time.Sleep(delay)
		h.encode(typePing, flagACK, 0, id)
		if err := writeFrame(peer, h); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
	}
}

func TestSessionWindowProbes(t *testing.T) {
	for _, mode := range []string{"disabled", "equal", "dynamic", "dynamic keepalive", "static keepalive"} {
		t.Run(mode, func(t *testing.T) {
			resetSynctest(t, func(t *testing.T) {
				cfg := testConfNoKeepAlive()
				cfg.MaxStreamWindowSize = 2 * initialStreamWindow
				cfg.KeepAliveInterval = time.Second
				cfg.EnableKeepAlive = mode == "dynamic keepalive" || mode == "static keepalive"
				switch mode {
				case "equal":
					cfg.InitialStreamWindowSize = cfg.MaxStreamWindowSize
				case "dynamic", "dynamic keepalive":
					cfg.InitialStreamWindowSize = initialStreamWindow
				}
				s, peer := newProbeSession(t, cfg)
				switch mode {
				case "disabled", "equal":
					time.Sleep(3 * cfg.KeepAliveInterval)
					checkProbes(t, s, 0, 0)
					return
				case "static keepalive":
					checkProbes(t, s, 0, 0)
					time.Sleep(cfg.KeepAliveInterval)
					checkProbes(t, s, 1, 1)
					receiveProbe(t, peer, 0, time.Millisecond)
					checkProbes(t, s, 1, 0)
					return
				}

				checkProbes(t, s, 1, 1)
				receiveProbe(t, peer, 0, 0) // Drop the initial response.
				time.Sleep(cfg.ConnectionWriteTimeout)
				checkProbes(t, s, 1, 0)
				if s.IsClosed() || s.smoothedRTT() != 0 {
					t.Fatal("missing initial reply closed the session or produced a sample")
				}
				// Keepalive starts at session creation. The measurement loop
				// waits an interval after completing each probe.
				wait := cfg.KeepAliveInterval
				if cfg.EnableKeepAlive {
					wait -= cfg.ConnectionWriteTimeout
				}
				time.Sleep(wait)
				checkProbes(t, s, 2, 1)
				receiveProbe(t, peer, 1, 20*time.Millisecond)
				if got := s.smoothedRTT(); got != 20*time.Millisecond {
					t.Fatalf("first successful sample = %v", got)
				}
				time.Sleep(cfg.KeepAliveInterval)
				checkProbes(t, s, 3, 1)
				receiveProbe(t, peer, 2, 0)
				time.Sleep(cfg.ConnectionWriteTimeout)
				checkProbes(t, s, 3, 0)
				if cfg.EnableKeepAlive {
					if !s.IsClosed() || s.shutdownError() != ErrKeepAliveTimeout {
						t.Fatalf("missed keepalive: %v", s.shutdownError())
					}
					return
				}
				if s.IsClosed() {
					t.Fatal("a missed periodic RTT sample closed the session")
				}
				time.Sleep(cfg.KeepAliveInterval)
				checkProbes(t, s, 4, 1)
				receiveProbe(t, peer, 3, 40*time.Millisecond)
				if got := s.smoothedRTT(); got != 30*time.Millisecond {
					t.Fatalf("smoothed RTT = %v", got)
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				time.Sleep(3 * cfg.KeepAliveInterval)
				checkProbes(t, s, 4, 0)
			})
		})
	}
}

func TestSessionWindowProbeShutdown(t *testing.T) {
	resetSynctest(t, func(t *testing.T) {
		cfg := testConfNoKeepAlive()
		cfg.InitialStreamWindowSize = initialStreamWindow
		cfg.MaxStreamWindowSize = 2 * initialStreamWindow
		cfg.ConnectionWriteTimeout = time.Hour
		s, peer := newProbeSession(t, cfg)
		receiveProbe(t, peer, 0, 0)
		start := time.Now()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		checkProbes(t, s, 1, 0)
		if !time.Now().Equal(start) {
			t.Fatal("shutdown waited for the outstanding probe timeout")
		}
		// synctest also requires all session goroutines to exit.
	})
}

// Leave the first DATA frame partially written, then fill the normal queue.
func saturateDataQueue(t *testing.T, s *Session, peer net.Conn) {
	t.Helper()
	h := make(header, headerSize)
	h.encode(typeData, 0, 1, 1)
	s.sendCh <- newSendReadyWithHooks(h, []byte{0}, nil)
	if got := readResetWireHeader(t, peer); got.MsgType() != typeData || got.Length() != 1 {
		t.Fatalf("first DATA header = %v", got)
	}
	for i := range cap(s.sendCh) {
		s.sendCh <- newSendReadyWithHooks(h, []byte{byte(i + 1)}, nil)
	}
}

func TestSessionPingPriority(t *testing.T) {
	resetSynctest(t, func(t *testing.T) {
		s, peer := newProbeSession(t, testConfNoKeepAlive())
		saturateDataQueue(t, s, peer)
		ping := resetAsync(func() error { _, err := s.Ping(); return err })
		checkProbes(t, s, 1, 1)
		h := make(header, headerSize)
		h.encode(typePing, flagSYN, 0, 123)
		if err := writeFrame(peer, h); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(s.pingCh) != 2 || len(s.sendCh) != cap(s.sendCh) {
			t.Fatalf("queued ping/data = %d/%d", len(s.pingCh), len(s.sendCh))
		}
		time.Sleep(50 * time.Millisecond)
		var body [1]byte
		if _, err := io.ReadFull(peer, body[:]); err != nil || body[0] != 0 {
			t.Fatalf("interrupted DATA body = %v, %v", body, err)
		}
		receiveProbe(t, peer, 0, 10*time.Millisecond)
		if err := awaitSendResult(t, ping); err != nil || s.smoothedRTT() != 10*time.Millisecond {
			t.Fatalf("ping included queue time: RTT = %v, err = %v", s.smoothedRTT(), err)
		}
		pong := readResetWireHeader(t, peer)
		if pong.Version() != 0 || pong.MsgType() != typePing || pong.Flags() != flagACK || pong.StreamID() != 0 || pong.Length() != 123 {
			t.Fatalf("priority reply = %v", pong)
		}
		for i := range cap(s.sendCh) {
			h := readResetWireHeader(t, peer)
			if h.MsgType() != typeData || h.StreamID() != 1 || h.Length() != 1 {
				t.Fatalf("DATA %d header = %v", i, h)
			}
			if _, err := io.ReadFull(peer, body[:]); err != nil || body[0] != byte(i+1) {
				t.Fatalf("DATA %d body = %v, %v", i, body, err)
			}
		}
	})
}

func TestSessionPingStreamProgress(t *testing.T) {
	resetSynctest(t, func(t *testing.T) {
		cfg := testConfNoKeepAlive()
		cfg.ConnectionWriteTimeout = 100 * time.Millisecond
		s, peer := newProbeSession(t, cfg)
		writeResetWireFrame(t, peer, typePing, flagSYN, 0, nil)
		synctest.Wait() // The first pong is blocked in Write.
		opened := resetAsync(func() error { _, err := s.OpenStream(); return err })
		synctest.Wait()

		const interval = 10 * time.Millisecond
		for pongs := 0; pongs < int(cfg.ConnectionWriteTimeout/interval); pongs++ {
			// Queue another reply before allowing the current write to finish.
			writeResetWireFrame(t, peer, typePing, flagSYN, 0, nil)
			synctest.Wait()
			time.Sleep(interval)
			h := readResetWireHeader(t, peer)
			if h.MsgType() == typePing && h.Flags() == flagACK {
				continue
			}
			if h.MsgType() != typeWindowUpdate || h.Flags() != flagSYN || h.StreamID() != 1 {
				t.Fatalf("unexpected frame after %d pongs: %v", pongs, h)
			}
			if err := awaitSendResult(t, opened); err != nil {
				t.Fatalf("OpenStream after %d pongs: %v", pongs, err)
			}
			if pongs != maxConsecutivePingSends {
				t.Fatalf("sent %d pongs before the queued SYN, want %d", pongs, maxConsecutivePingSends)
			}
			return
		}
		t.Fatalf("continuous pongs starved OpenStream: %v", awaitSendResult(t, opened))
	})
}

func TestSessionPingPriorityCancellation(t *testing.T) {
	resetSynctest(t, func(t *testing.T) {
		local, peer := net.Pipe()
		defer func() { _ = peer.Close() }()
		cfg := testConfNoKeepAlive()
		cfg.LogOutput = io.Discard
		s, err := Client(withoutWriteDeadline{local}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		saturateDataQueue(t, s, peer)
		if _, err := s.Ping(); err != ErrConnectionWriteTimeout {
			t.Fatalf("queued Ping = %v", err)
		}
		checkProbes(t, s, 1, 0)
		ping := resetAsync(func() error { _, err := s.Ping(); return err })
		checkProbes(t, s, 2, 1)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := awaitSendResult(t, ping); err != ErrSessionShutdown || s.shutdownError() != ErrSessionShutdown {
			t.Fatalf("Ping after Close = %v, shutdown = %v", err, s.shutdownError())
		}
		checkProbes(t, s, 2, 0)
		for range 2 {
			if _, claimed := (<-s.pingCh).claim(); claimed {
				t.Fatal("canceled ping was still eligible for transmission")
			}
		}
	})
}

func TestSessionPongWriteDeadline(t *testing.T) {
	resetSynctest(t, func(t *testing.T) {
		cfg := testConfNoKeepAlive()
		s, peer := newProbeSession(t, cfg)
		writeResetWireFrame(t, peer, typePing, flagSYN, 0, nil)
		synctest.Wait() // Leave the reply blocked in the transport.
		time.Sleep(cfg.ConnectionWriteTimeout)
		synctest.Wait()
		if !s.IsClosed() || s.shutdownError() != ErrConnectionWriteTimeout {
			t.Fatalf("blocked pong shutdown = %v", s.shutdownError())
		}
	})
}

func TestSessionShutdownPrecedesPingPriority(t *testing.T) {
	s := newSendTestSession(nil, time.Second)
	h := make(header, headerSize)
	h.encode(typeData, 0, 1, 0)
	s.sendCh <- newSendReady(h)
	h.encode(typePing, flagACK, 0, 123)
	s.pingCh <- newSendReady(h)
	close(s.shutdownCh)
	if err := s.sendLoop(); err != nil || len(s.sendCh) != 1 || len(s.pingCh) != 1 {
		t.Fatalf("send after shutdown: err=%v data=%d ping=%d", err, len(s.sendCh), len(s.pingCh))
	}
}
