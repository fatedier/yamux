// Copyright IBM Corp. 2014, 2026
// SPDX-License-Identifier: MPL-2.0

package yamux

import (
	"errors"
	"io"
	"math"
	"sync/atomic"
	"testing"
	"time"
)

func windowUpdateHeader(streamID, delta uint32, flags uint16) header {
	hdr := header(make([]byte, headerSize))
	hdr.encode(typeWindowUpdate, flags, streamID, delta)
	return hdr
}

func TestStreamIncrSendWindowRejectsOverflow(t *testing.T) {
	session := newOpenTestSession(nil, time.Hour)
	stream := newStream(session, 1, streamEstablished)

	// The initial window plus this delta is exactly 2^32, which used to wrap
	// the uint32 send window back to zero.
	delta := uint32(math.MaxUint32-initialStreamWindow) + 1
	if err := stream.incrSendWindow(windowUpdateHeader(stream.id, delta, 0), 0); err != ErrSendWindowExceeded {
		t.Fatalf("overflow update: got %v, want %v", err, ErrSendWindowExceeded)
	}
	if got := atomic.LoadUint32(&stream.sendWindow); got != initialStreamWindow {
		t.Fatalf("send window changed after rejected update: got %d, want %d", got, initialStreamWindow)
	}
}

func TestStreamIncrSendWindowOverflowDoesNotApplyFlags(t *testing.T) {
	session := newOpenTestSession(nil, time.Hour)
	stream := newStream(session, 1, streamEstablished)

	delta := uint32(math.MaxUint32-initialStreamWindow) + 1
	if err := stream.incrSendWindow(windowUpdateHeader(stream.id, delta, flagFIN), flagFIN); err != ErrSendWindowExceeded {
		t.Fatalf("overflow FIN: got %v, want %v", err, ErrSendWindowExceeded)
	}
	stream.stateLock.Lock()
	state := stream.state
	stream.stateLock.Unlock()
	if state != streamEstablished {
		t.Fatalf("overflow FIN changed state: got %v, want %v", state, streamEstablished)
	}
	if got := atomic.LoadUint32(&stream.sendWindow); got != initialStreamWindow {
		t.Fatalf("overflow FIN changed window: got %d, want %d", got, initialStreamWindow)
	}
}

func TestStreamIncrSendWindowAllowsMaximum(t *testing.T) {
	session := newOpenTestSession(nil, time.Hour)
	stream := newStream(session, 1, streamEstablished)

	maxDelta := uint32(math.MaxUint32 - initialStreamWindow)
	if err := stream.incrSendWindow(windowUpdateHeader(stream.id, maxDelta, 0), 0); err != nil {
		t.Fatalf("update to max window: %v", err)
	}
	if got := atomic.LoadUint32(&stream.sendWindow); got != math.MaxUint32 {
		t.Fatalf("send window: got %d, want %d", got, uint32(math.MaxUint32))
	}

	if err := stream.incrSendWindow(windowUpdateHeader(stream.id, 1, 0), 0); err != ErrSendWindowExceeded {
		t.Fatalf("update past max: got %v, want %v", err, ErrSendWindowExceeded)
	}
	if got := atomic.LoadUint32(&stream.sendWindow); got != math.MaxUint32 {
		t.Fatalf("send window changed after rejected update: got %d, want %d", got, uint32(math.MaxUint32))
	}
}

func TestStreamIncrSendWindowAppliesFlagsAtZeroDelta(t *testing.T) {
	session := newOpenTestSession(nil, time.Hour)
	stream := newStream(session, 1, streamEstablished)

	if err := stream.incrSendWindow(windowUpdateHeader(stream.id, 0, flagFIN), flagFIN); err != nil {
		t.Fatalf("zero-delta FIN: %v", err)
	}
	stream.stateLock.Lock()
	state := stream.state
	stream.stateLock.Unlock()
	if state != streamRemoteClose {
		t.Fatalf("stream state: got %v, want %v", state, streamRemoteClose)
	}
	if got := atomic.LoadUint32(&stream.sendWindow); got != initialStreamWindow {
		t.Fatalf("zero-delta update changed window: got %d, want %d", got, initialStreamWindow)
	}
}

func newControlledStream(t *testing.T) (*controlledWriteConn, *Stream) {
	t.Helper()
	conn := newControlledWriteConn()
	session := newOpenTestSession(conn, time.Hour)
	loopErr := startSendLoop(session)
	stream := newStream(session, 1, streamEstablished)
	session.streamLock.Lock()
	session.streams[stream.id] = stream
	session.streamLock.Unlock()
	t.Cleanup(func() {
		_ = conn.Close()
		close(session.shutdownCh)
		<-loopErr
	})
	return conn, stream
}

func TestStreamIncrSendWindowAllowsInFlightReplenishment(t *testing.T) {
	conn, stream := newControlledStream(t)

	atomic.StoreUint32(&stream.sendWindow, math.MaxUint32)
	writeErrCh := make(chan error, 1)
	go func() {
		_, err := stream.Write([]byte{1})
		writeErrCh <- err
	}()

	// Wait until the DATA header is committed but its body is still blocked.
	var frame []byte
	select {
	case frame = <-conn.writes:
	case <-time.After(time.Second):
		t.Fatal("DATA header was not committed")
	}
	if len(frame) != headerSize {
		t.Fatalf("first write length: got %d, want header %d", len(frame), headerSize)
	}

	// The peer has received the byte represented by the committed header, so a
	// one-byte replenishment is valid even though the writer has not debited it.
	if err := stream.incrSendWindow(windowUpdateHeader(stream.id, 1, 0), 0); err != nil {
		t.Fatalf("in-flight replenishment: %v", err)
	}

	conn.results <- controlledWriteResult{n: len(frame)}
	var body []byte
	select {
	case body = <-conn.writes:
	case <-time.After(time.Second):
		t.Fatal("DATA body was not written")
	}
	if len(body) != 1 {
		t.Fatalf("body length: got %d, want 1", len(body))
	}
	conn.results <- controlledWriteResult{n: len(body)}

	select {
	case err := <-writeErrCh:
		if err != nil {
			t.Fatalf("write: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("write did not complete")
	}
	if got := atomic.LoadUint32(&stream.sendWindow); got != math.MaxUint32 {
		t.Fatalf("send window after in-flight replenishment: got %d, want %d", got, uint32(math.MaxUint32))
	}
}

func TestStreamCommittedWriteFailureRefundsWindow(t *testing.T) {
	conn, stream := newControlledStream(t)
	atomic.StoreUint32(&stream.sendWindow, 1000)

	writeErrCh := make(chan error, 1)
	go func() {
		_, err := stream.Write([]byte("abc"))
		writeErrCh <- err
	}()

	select {
	case <-conn.writes:
	case <-time.After(time.Second):
		t.Fatal("DATA header was not committed")
	}
	if got := atomic.LoadUint32(&stream.sendWindow); got != 997 {
		t.Fatalf("pre-deducted window: got %d, want 997", got)
	}

	transportErr := errors.New("committed write failed")
	conn.results <- controlledWriteResult{n: 0, err: transportErr}
	select {
	case err := <-writeErrCh:
		if !errors.Is(err, transportErr) {
			t.Fatalf("write error: got %v, want %v", err, transportErr)
		}
	case <-time.After(time.Second):
		t.Fatal("write did not complete")
	}
	if got := atomic.LoadUint32(&stream.sendWindow); got != 1000 {
		t.Fatalf("refunded window: got %d, want 1000", got)
	}
}

func TestStreamCommittedWriteFailureRefundClampsAtMaximum(t *testing.T) {
	conn, stream := newControlledStream(t)
	atomic.StoreUint32(&stream.sendWindow, 1000)

	writeErrCh := make(chan error, 1)
	go func() {
		_, err := stream.Write([]byte("abc"))
		writeErrCh <- err
	}()

	select {
	case <-conn.writes:
	case <-time.After(time.Second):
		t.Fatal("DATA header was not committed")
	}
	delta := uint32(math.MaxUint32 - 997)
	if err := stream.incrSendWindow(windowUpdateHeader(stream.id, delta, 0), 0); err != nil {
		t.Fatalf("fill window after pre-deduction: %v", err)
	}
	if got := atomic.LoadUint32(&stream.sendWindow); got != math.MaxUint32 {
		t.Fatalf("window before failure: got %d, want %d", got, uint32(math.MaxUint32))
	}

	transportErr := errors.New("committed write failed at max window")
	conn.results <- controlledWriteResult{n: 0, err: transportErr}
	select {
	case err := <-writeErrCh:
		if !errors.Is(err, transportErr) {
			t.Fatalf("write error: got %v, want %v", err, transportErr)
		}
	case <-time.After(time.Second):
		t.Fatal("write did not complete")
	}
	if got := atomic.LoadUint32(&stream.sendWindow); got != math.MaxUint32 {
		t.Fatalf("refund at max wrapped: got %d, want %d", got, uint32(math.MaxUint32))
	}
}

func TestStreamIncrSendWindowConcurrentWithWrite(t *testing.T) {
	clientConn, serverConn := testConnPipe(t)
	client, server := testClientServerConfig(t, clientConn, serverConn, testConfNoKeepAlive(), testConfNoKeepAlive())

	clientStream, err := client.OpenStream()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	serverStream, err := server.AcceptStream()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}

	const total = 2048
	// Start with one byte of credit; the updater supplies the other total-1
	// bytes one at a time while the writer is concurrently subtracting credit.
	atomic.StoreUint32(&serverStream.sendWindow, 1)
	if err := serverStream.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set write deadline: %v", err)
	}

	writeErrCh := make(chan error, 1)
	go func() {
		n, err := serverStream.Write(make([]byte, total))
		if err != nil {
			writeErrCh <- err
			return
		}
		if n != total {
			writeErrCh <- io.ErrShortWrite
			return
		}
		writeErrCh <- nil
	}()

	readErrCh := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(clientStream, make([]byte, total))
		readErrCh <- err
	}()

	for i := 0; i < total-1; i++ {
		if err := serverStream.incrSendWindow(windowUpdateHeader(serverStream.id, 1, 0), 0); err != nil {
			t.Fatalf("credit update %d: %v", i, err)
		}
	}

	select {
	case err := <-writeErrCh:
		if err != nil {
			t.Fatalf("write: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("write did not complete")
	}
	select {
	case err := <-readErrCh:
		if err != nil {
			t.Fatalf("read: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("read did not complete")
	}
	if got := atomic.LoadUint32(&serverStream.sendWindow); got != 0 {
		t.Fatalf("send window: got %d, want 0", got)
	}
}

func TestSessionIncrSendWindowOverflowQueuesGoAway(t *testing.T) {
	session := newOpenTestSession(nil, time.Hour)
	stream := newStream(session, 1, streamEstablished)
	session.streamLock.Lock()
	session.streams[stream.id] = stream
	session.streamLock.Unlock()

	delta := uint32(math.MaxUint32-initialStreamWindow) + 1
	if err := session.handleStreamMessage(windowUpdateHeader(stream.id, delta, 0)); err != ErrSendWindowExceeded {
		t.Fatalf("overflow frame: got %v, want %v", err, ErrSendWindowExceeded)
	}
	if got := atomic.LoadInt32(&session.localGoAway); got != 1 {
		t.Fatalf("local go away: got %d, want 1", got)
	}
	select {
	case ready := <-session.sendCh:
		hdr := header(ready.Hdr)
		if hdr.MsgType() != typeGoAway || hdr.Length() != goAwayProtoErr {
			t.Fatalf("queued frame: %v, want GoAway protocol error", hdr)
		}
	default:
		t.Fatal("overflow error did not queue a GoAway")
	}
}

func TestSessionSendWindowOverflowWakesBlockedWriter(t *testing.T) {
	clientConn, serverConn := testConnPipe(t)
	client, server := testClientServerConfig(t, clientConn, serverConn, testConfNoKeepAlive(), testConfNoKeepAlive())

	if _, err := client.OpenStream(); err != nil {
		t.Fatalf("open blocked stream: %v", err)
	}
	blockedStream, err := server.AcceptStream()
	if err != nil {
		t.Fatalf("accept blocked stream: %v", err)
	}
	overflowStream, err := client.OpenStream()
	if err != nil {
		t.Fatalf("open overflow stream: %v", err)
	}
	if _, err := server.AcceptStream(); err != nil {
		t.Fatalf("accept overflow stream: %v", err)
	}

	// Simulate a writer with no remaining credit on one stream. The overflow
	// on the other stream must close the session and wake this writer before
	// its write deadline expires.
	atomic.StoreUint32(&blockedStream.sendWindow, 0)
	if err := blockedStream.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set write deadline: %v", err)
	}
	writeResultCh := make(chan error, 1)
	started := make(chan struct{})
	go func() {
		close(started)
		n, err := blockedStream.Write([]byte{1})
		if n != 0 {
			err = io.ErrShortWrite
		}
		writeResultCh <- err
	}()
	<-started
	select {
	case err := <-writeResultCh:
		t.Fatalf("zero-window write returned before overflow: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	delta := uint32(math.MaxUint32-initialStreamWindow) + 1
	if _, err := clientConn.Write(windowUpdateHeader(overflowStream.StreamID(), delta, 0)); err != nil {
		t.Fatalf("write overflow frame: %v", err)
	}
	select {
	case err := <-writeResultCh:
		if err == nil || err == ErrTimeout {
			t.Fatalf("blocked writer: got %v, want session shutdown", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked writer was not woken by session close")
	}
}

func TestSessionSendWindowOverflowClosesSession(t *testing.T) {
	clientConn, serverConn := testConnPipe(t)
	client, server := testClientServerConfig(t, clientConn, serverConn, testConfNoKeepAlive(), testConfNoKeepAlive())

	clientStream, err := client.OpenStream()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := server.AcceptStream(); err != nil {
		t.Fatalf("accept: %v", err)
	}

	delta := uint32(math.MaxUint32-initialStreamWindow) + 1
	if _, err := clientConn.Write(windowUpdateHeader(clientStream.StreamID(), delta, 0)); err != nil {
		t.Fatalf("write overflow frame: %v", err)
	}

	select {
	case <-server.CloseChan():
	case <-time.After(2 * time.Second):
		t.Fatal("server session did not close")
	}
	if err := server.shutdownError(); err != ErrSendWindowExceeded {
		t.Fatalf("server shutdown error: got %v, want %v", err, ErrSendWindowExceeded)
	}

	// The server closes the transport after queueing the GoAway. The client
	// sees either the protocol-error GoAway or EOF; both must terminate it.
	select {
	case <-client.CloseChan():
	case <-time.After(2 * time.Second):
		t.Fatal("client session did not close")
	}
}
