// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package yamux

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestKeepAliveTimeoutConfig(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.KeepAliveTimeout != 0 || cfg.ConnectionWriteTimeout != 10*time.Second {
		t.Fatalf("default probe/write timeouts = %v/%v", cfg.KeepAliveTimeout, cfg.ConnectionWriteTimeout)
	}
	cfg.ConnectionWriteTimeout = 3 * time.Second
	for _, timeout := range []time.Duration{0, time.Second, -1} {
		cfg.KeepAliveTimeout = timeout
		clone := cfg.Clone()
		if clone == cfg || clone.KeepAliveTimeout != timeout {
			t.Fatalf("Clone lost KeepAliveTimeout %v", timeout)
		}
		err := VerifyConfig(clone)
		if timeout < 0 {
			if err == nil || err.Error() != "keep-alive timeout must be non-negative" {
				t.Fatalf("negative KeepAliveTimeout: %v", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		want := timeout
		if timeout == 0 {
			want = cfg.ConnectionWriteTimeout
		}
		s := &Session{config: clone}
		if got := s.keepAliveTimeout(); got != want {
			t.Fatalf("KeepAliveTimeout %v: got %v, want %v", timeout, got, want)
		}
	}
}

func TestSessionPingTimeoutBudget(t *testing.T) {
	const writeTimeout = 100 * time.Millisecond
	for _, tc := range []struct {
		name          string
		timeout, want time.Duration
	}{
		{"fallback", 0, writeTimeout},
		{"shorter", writeTimeout / 2, writeTimeout / 2},
		{"longer", 3 * writeTimeout, 3 * writeTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := testConfNoKeepAlive()
				cfg.ConnectionWriteTimeout = writeTimeout
				cfg.KeepAliveTimeout = tc.timeout
				s, peer := newProbeSession(t, cfg)

				// Spend part of the budget queued behind another frame, then
				// part in the committed Ping write. Never send the ACK.
				s.sendCh <- newSendReady(s.goAway(goAwayNormal))
				synctest.Wait()
				start := time.Now()
				ping := resetAsync(func() error { _, err := s.Ping(); return err })
				checkProbes(t, s, 1, 1)
				time.Sleep(10 * time.Millisecond)
				if h := readResetWireHeader(t, peer); h.MsgType() != typeGoAway {
					t.Fatalf("expected GoAway, got %v", h)
				}
				synctest.Wait()
				time.Sleep(10 * time.Millisecond)
				receiveProbe(t, peer, 0, 0)
				if err := awaitSendResult(t, ping); err != ErrTimeout || time.Since(start) != tc.want {
					t.Fatalf("missing Pong: %v after %v, want ErrTimeout after %v", err, time.Since(start), tc.want)
				}
				checkProbes(t, s, 1, 0)
				if s.IsClosed() {
					t.Fatal("missing Pong closed the session")
				}
			})
		})
	}
}

func TestSessionPingTimeoutQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSendTestSession(nil, time.Second)
		s.config.KeepAliveTimeout = 20 * time.Millisecond
		s.pingCh = make(chan *sendReady, 1)
		// One probe is queued, the other cannot enter the queue.
		start := time.Now()
		ping := func() error { _, err := s.Ping(); return err }
		first, second := resetAsync(ping), resetAsync(ping)
		checkProbes(t, s, 2, 2)
		for _, result := range []<-chan error{first, second} {
			if err := awaitSendResult(t, result); err != ErrTimeout || time.Since(start) != s.config.KeepAliveTimeout {
				t.Fatalf("queued Ping: %v after %v", err, time.Since(start))
			}
		}
		checkProbes(t, s, 2, 0)
		if len(s.pingCh) != 1 {
			t.Fatal("expected one canceled Ping in the queue")
		}
		if _, ok := (<-s.pingCh).claim(); ok {
			t.Fatal("canceled Ping reached commitment")
		}
	})
}

func TestSessionPingTimeoutCommitted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfNoKeepAlive()
		cfg.KeepAliveTimeout = 20 * time.Millisecond
		s, peer := newProbeSession(t, cfg)
		start := time.Now()
		ping := resetAsync(func() error { _, err := s.Ping(); return err })
		checkProbes(t, s, 1, 1)
		// Race an ACK against timeout while the transport Write is blocked.
		time.Sleep(cfg.KeepAliveTimeout)
		writeResetWireFrame(t, peer, typePing, flagACK, 0, nil)
		if err := awaitSendResult(t, ping); err != ErrTimeout || time.Since(start) != cfg.KeepAliveTimeout {
			t.Fatalf("committed Ping: %v after %v", err, time.Since(start))
		}
		checkProbes(t, s, 1, 0)

		// Finish the abandoned write, then deliver a late reply. Neither
		// should produce an RTT sample or interfere with the next Ping.
		receiveProbe(t, peer, 0, time.Millisecond)
		checkProbes(t, s, 1, 0)
		if s.smoothedRTT() != 0 {
			t.Fatal("abandoned Ping produced an RTT sample")
		}
		next := resetAsync(func() error { _, err := s.Ping(); return err })
		receiveProbe(t, peer, 1, time.Millisecond)
		if err := awaitSendResult(t, next); err != nil || s.smoothedRTT() != time.Millisecond {
			t.Fatalf("next Ping: %v, RTT %v", err, s.smoothedRTT())
		}
		checkProbes(t, s, 2, 0)
	})
}

func TestSessionPingTransportFailure(t *testing.T) {
	for _, tc := range []struct {
		name           string
		shutdown, want error
	}{
		{"write deadline", ErrConnectionWriteTimeout, ErrConnectionWriteTimeout},
		{"close", ErrSessionShutdown, ErrSessionShutdown},
		{"keepalive shutdown", ErrKeepAliveTimeout, ErrSessionShutdown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := testConfNoKeepAlive()
				cfg.KeepAliveTimeout = 2 * cfg.ConnectionWriteTimeout
				s, peer := newProbeSession(t, cfg)
				start := time.Now()
				ping := resetAsync(func() error { _, err := s.Ping(); return err })
				checkProbes(t, s, 1, 1)
				// An early ACK must not mask a failed write or leave a timestamp.
				writeResetWireFrame(t, peer, typePing, flagACK, 0, nil)
				synctest.Wait()
				var elapsed time.Duration
				switch tc.shutdown {
				case ErrConnectionWriteTimeout:
					elapsed = cfg.ConnectionWriteTimeout
				case ErrSessionShutdown:
					if err := s.Close(); err != nil {
						t.Fatal(err)
					}
				case ErrKeepAliveTimeout:
					s.exitErr(ErrKeepAliveTimeout)
				}
				if err := awaitSendResult(t, ping); err != tc.want || time.Since(start) != elapsed {
					t.Fatalf("Ping: %v after %v, want %v after %v", err, time.Since(start), tc.want, elapsed)
				}
				checkProbes(t, s, 1, 0)
				if s.shutdownError() != tc.shutdown || s.smoothedRTT() != 0 {
					t.Fatalf("shutdown = %v, RTT = %v", s.shutdownError(), s.smoothedRTT())
				}
			})
		})
	}
}

// Stream writes and sendNoWait use the session timer pool. Exercise those
// paths in real time so the tests do not need to replace the shared pool.
func TestSessionKeepAliveTimeoutStreamWrite(t *testing.T) {
	cfg := testConfNoKeepAlive()
	cfg.KeepAliveTimeout = 10 * time.Millisecond
	cfg.ConnectionWriteTimeout = 100 * time.Millisecond
	s, _ := newProbeSession(t, cfg)
	stream := newStream(s, 1, streamEstablished)
	start := time.Now()
	// Leave the DATA frame blocked in the transport.
	n, err := stream.Write([]byte("data"))
	if n != 0 || err != ErrConnectionWriteTimeout || time.Since(start) < cfg.ConnectionWriteTimeout {
		t.Fatalf("Write: %d, %v after %v", n, err, time.Since(start))
	}
}

func TestSessionKeepAliveTimeoutPongQueue(t *testing.T) {
	s := newSendTestSession(nil, 100*time.Millisecond)
	s.config.KeepAliveTimeout = 10 * time.Millisecond
	s.pingCh = make(chan *sendReady) // No send loop is available to take the reply.
	h := make(header, headerSize)
	h.encode(typePing, flagACK, 0, 1)
	start := time.Now()
	if err := s.sendNoWait(h); err != ErrConnectionWriteTimeout || time.Since(start) < s.config.ConnectionWriteTimeout {
		t.Fatalf("queueing Pong: %v after %v", err, time.Since(start))
	}
}

func TestSessionKeepAliveTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConf()
		cfg.KeepAliveTimeout = 20 * time.Millisecond
		start := time.Now()
		s, peer := newProbeSession(t, cfg)
		receiveProbe(t, peer, 0, 0)
		awaitDeadlineEvent(t, s.CloseChan())
		if err := s.shutdownError(); err != ErrKeepAliveTimeout || time.Since(start) != cfg.KeepAliveInterval+cfg.KeepAliveTimeout {
			t.Fatalf("keepalive shutdown: %v after %v", err, time.Since(start))
		}
		checkProbes(t, s, 1, 0)
	})
}

func TestSessionKeepAliveTimeoutRTTProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfNoKeepAlive()
		cfg.KeepAliveTimeout = 20 * time.Millisecond
		cfg.InitialStreamWindowSize = initialStreamWindow
		cfg.MaxStreamWindowSize = 2 * initialStreamWindow
		s, peer := newProbeSession(t, cfg)
		receiveProbe(t, peer, 0, 0)
		time.Sleep(cfg.KeepAliveTimeout)
		checkProbes(t, s, 1, 0)
		if s.IsClosed() {
			t.Fatal("missing RTT probe reply closed the session")
		}
		time.Sleep(cfg.KeepAliveInterval)
		checkProbes(t, s, 2, 1)
		receiveProbe(t, peer, 1, time.Millisecond)
		checkProbes(t, s, 2, 0)
	})
}
