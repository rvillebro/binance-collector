package websocket

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func drain(s *Streamer) []string {
	var got []string
	for {
		select {
		case msg := <-s.msgChan:
			got = append(got, string(msg.Data))
		default:
			return got
		}
	}
}

func TestProcessMessage_DropsCopiesFromALaggingConnection(t *testing.T) {
	s := NewStreamer([]string{"s"}, "", 0, 0, 0)

	// The leading connection delivers A, B, C; the lagging one then delivers
	// the same A, B, C. Comparing with only the last payload would let them through.
	for _, data := range []string{`{"a":1}`, `{"b":2}`, `{"c":3}`, `{"a":1}`, `{"b":2}`, `{"c":3}`} {
		s.processMessage(Message{Stream: "s", Data: json.RawMessage(data)})
	}

	got := drain(s)
	want := []string{`{"a":1}`, `{"b":2}`, `{"c":3}`}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("message %d: got %s, want %s", i, got[i], want[i])
		}
	}
}

func TestRecentPayloads_ForgetsOldestBeyondWindow(t *testing.T) {
	r := newRecentPayloads()
	for h := uint64(0); h < recentWindow+1; h++ {
		if r.seenOrAdd(h) {
			t.Fatalf("hash %d reported as seen on first add", h)
		}
	}
	if r.seenOrAdd(0) {
		t.Error("expected the oldest hash to be evicted once the window is full")
	}
	if !r.seenOrAdd(recentWindow) {
		t.Error("expected the newest hash to still be remembered")
	}
	if len(r.set) != recentWindow {
		t.Errorf("expected %d remembered hashes, got %d", recentWindow, len(r.set))
	}
}

func TestProcessMessage_OverlapSignalsOnceEveryStreamDuplicates(t *testing.T) {
	s := NewStreamer([]string{"a", "b"}, "", 0, 0, 0)
	dup := make(chan struct{})
	s.duplicateChan = dup

	send := func(stream, data string) {
		s.processMessage(Message{Stream: stream, Data: json.RawMessage(data)})
	}
	send("a", `{"n":1}`)
	send("a", `{"n":1}`) // stream a overlaps
	send("a", `{"n":2}`) // a new message on a must not undo that
	send("b", `{"n":1}`)
	select {
	case <-dup:
		t.Fatal("signalled before stream b overlapped")
	default:
	}
	send("b", `{"n":1}`) // stream b overlaps

	select {
	case <-dup:
	default:
		t.Fatal("expected the overlap signal once every stream had a duplicate")
	}
	drain(s)
}

// gatedServer accepts the first connection and refuses later ones until open
// is set. It reports when the first connection is closed by the client.
func gatedServer(t *testing.T, open *atomic.Bool) (*httptest.Server, <-chan struct{}) {
	t.Helper()
	var conns atomic.Int64
	firstClosed := make(chan struct{})
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := conns.Add(1)
		if n > 1 && !open.Load() {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				if n == 1 {
					close(firstClosed)
				}
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv, firstClosed
}

func TestSeamlessReconnect_KeepsOldConnectionUntilNewOneConnects(t *testing.T) {
	var open atomic.Bool
	srv, firstClosed := gatedServer(t, &open)

	s := NewStreamer([]string{"s"}, wsURL(srv), 100*time.Millisecond, 5*time.Second, time.Minute)
	s.switchWait = 50 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	// The refresh fires at 100 ms and the switch window passes at 150 ms, but
	// the new connection is refused, so the old one must stay open.
	select {
	case <-firstClosed:
		t.Fatal("old connection was closed before the new one connected")
	case <-time.After(600 * time.Millisecond):
	}

	// Let the new connection through; the switch should now retire the old one.
	open.Store(true)
	select {
	case <-firstClosed:
	case <-time.After(5 * time.Second):
		t.Fatal("old connection was not closed after the new one connected")
	}
}
