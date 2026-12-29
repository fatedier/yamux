// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package yamux

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"testing"
	"time"
)

func TestSessionCoalescedWrites(t *testing.T) {
	var writes [][]byte
	conn := &scriptedDeadlineConn{write: func(p []byte) (int, error) {
		writes = append(writes, bytes.Clone(p))
		return len(p), nil
	}}
	session := newSendTestSession(conn, time.Second)
	loop := startSendLoop(session)
	defer stopSendLoop(t, session, loop)

	// Grow the buffer on one session, then send a smaller frame and a control frame.
	const recordSize = 16 * 1024
	const boundary = recordSize - headerSize
	for _, size := range []int{0, 1, 64, 1200, boundary, boundary + 1, 32 * 1024, 7, 0} {
		hdr := make(header, headerSize)
		if size == 0 {
			hdr.encode(typePing, flagACK, 0, 123)
		} else {
			hdr.encode(typeData, 0, 1, uint32(size))
		}
		body := make([]byte, size)
		for i := range body {
			body[i] = byte(i + size)
		}
		frame := bytes.Join([][]byte{hdr, body}, nil)
		want := [][]byte{frame}
		if size > boundary {
			want = [][]byte{frame[:recordSize], frame[recordSize:]}
		}

		writes = nil
		if err := session.waitForSend(hdr, body); err != nil {
			t.Fatalf("body size %d: %v", size, err)
		}
		if len(writes) != len(want) {
			t.Fatalf("body size %d: got %d writes, want %d", size, len(writes), len(want))
		}
		for i, p := range want {
			if !bytes.Equal(writes[i], p) {
				t.Fatalf("body size %d: write %d differs (got %d bytes, want %d)", size, i+1, len(writes[i]), len(p))
			}
		}
	}
}

func TestSessionCoalescedConcurrentStreams(t *testing.T) {
	local, peer := net.Pipe()
	client, server := testClientServerConfig(t, local, peer, testConfNoKeepAlive(), testConfNoKeepAlive())
	const boundary = maxCoalesceWriteSize - headerSize
	for range 4 {
		sender, err := client.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		receiver, err := server.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		t.Run(fmt.Sprint(sender.id), func(t *testing.T) {
			t.Parallel()
			var want []byte
			for i, size := range []int{1, boundary, 64, boundary + 1, 32 * 1024, 1200} {
				body := bytes.Repeat([]byte{byte(sender.id), byte(i)}, (size+1)/2)[:size]
				want = append(want, body...)
				if n, err := sender.Write(body); err != nil || n != size {
					t.Fatalf("Write(%d) = %d, %v", size, n, err)
				}
			}
			if err := sender.Close(); err != nil {
				t.Fatal(err)
			}
			if err := receiver.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(receiver)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("stream data differs: got %d bytes, %v, want %d bytes", len(got), err, len(want))
			}
		})
	}
}
