package websocket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestStreamer(t *testing.T) {
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() {
			_ = c.Close()
		}()

		// Send a test message
		msg := Message{
			Stream: "btcusdt@aggTrade",
			Data:   json.RawMessage(`{"e":"aggTrade","E":123456789,"s":"BTCUSDT"}`),
		}
		data, _ := json.Marshal(msg)
		if err := c.WriteMessage(websocket.TextMessage, data); err != nil {
			return
		}

		// Wait for context to be done
		time.Sleep(100 * time.Millisecond)
	}))
	defer server.Close()

	// Convert http:// to ws://
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	s := NewStreamer([]string{"btcusdt@aggTrade"}, wsURL, 1*time.Hour, 45*time.Second, time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- s.Run(ctx)
	}()

	select {
	case msg := <-s.Messages():
		if msg.Stream != "btcusdt@aggTrade" {
			t.Errorf("expected stream btcusdt@aggTrade, got %s", msg.Stream)
		}
		var data map[string]interface{}
		if err := json.Unmarshal(msg.Data, &data); err != nil {
			t.Errorf("failed to unmarshal message data: %v", err)
		}
		if data["e"] != "aggTrade" {
			t.Errorf("expected event aggTrade, got %v", data["e"])
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for message")
	}

	cancel()
	if err := <-errCh; err != nil && err != context.DeadlineExceeded && err != context.Canceled {
		t.Errorf("Run failed: %v", err)
	}
}

func TestStreamer_ConcurrentProcessMessage(t *testing.T) {
	s := NewStreamer([]string{"stream1", "stream2"}, "ws://test", time.Hour, 45*time.Second, time.Minute)

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			msg := Message{
				Stream: fmt.Sprintf("stream%d", n%2+1),
				Data:   json.RawMessage(fmt.Sprintf(`{"id":%d}`, n)),
			}
			s.processMessage(msg)
		}(i)
	}
	wg.Wait()
}

func TestStreamer_ChannelFull(t *testing.T) {
	s := NewStreamer([]string{"test"}, "ws://test", time.Hour, 45*time.Second, time.Minute)
	// Fill the channel
	for i := 0; i < 1000; i++ {
		s.processMessage(Message{Stream: fmt.Sprintf("test-%d", i), Data: json.RawMessage(`{}`)})
	}
	// Verify droppedMessages counter increments
	s.processMessage(Message{Stream: "test-new", Data: json.RawMessage(`{"new":true}`)})
	if s.DroppedMessages() == 0 {
		t.Error("expected dropped messages")
	}
}

// floodServer accepts WebSocket connections and writes unique messages as fast
// as it can until the client goes away.
func floodServer(t *testing.T) *httptest.Server {
	t.Helper()
	var seq atomic.Int64
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		for {
			msg := fmt.Sprintf(`{"stream":"s","data":{"n":%d}}`, seq.Add(1))
			if err := c.WriteMessage(websocket.TextMessage, []byte(msg)); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func wsURL(srv *httptest.Server) string {
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

// runUntilCancelled starts s.Run, cancels it after d, and waits for Run to
// return. Run closes the message channel when it returns, so any connection
// goroutine still delivering messages at that point panics with "send on
// closed channel" and crashes the test binary.
func runUntilCancelled(t *testing.T, s *Streamer, d time.Duration) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.Run(ctx)
	}()
	time.Sleep(d)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
	// Run must have closed the channel; draining must terminate.
	for range s.Messages() {
	}
	// Give any stray connection goroutine a chance to hit the closed channel.
	time.Sleep(20 * time.Millisecond)
}

func TestStreamer_ShutdownWhileReceiving(t *testing.T) {
	srv := floodServer(t)
	for i := 0; i < 20; i++ {
		s := NewStreamer([]string{"s"}, wsURL(srv), time.Hour, 5*time.Second, time.Minute)
		runUntilCancelled(t, s, 30*time.Millisecond)
	}
}

func TestStreamer_ShutdownDuringSeamlessReconnect(t *testing.T) {
	srv := floodServer(t)
	for i := 0; i < 10; i++ {
		// Unique messages never duplicate, so the reconnect stays in its
		// wait phase with two live connections when the context is cancelled.
		s := NewStreamer([]string{"s"}, wsURL(srv), 20*time.Millisecond, 5*time.Second, time.Minute)
		runUntilCancelled(t, s, 80*time.Millisecond)
	}
}

// countingServer counts accepted connections and runs serve on each one.
func countingServer(t *testing.T, serve func(*websocket.Conn)) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var conns atomic.Int64
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		conns.Add(1)
		serve(c)
	}))
	t.Cleanup(srv.Close)
	return srv, &conns
}

func TestStreamer_ReadTimeoutReconnects(t *testing.T) {
	stop := make(chan struct{})
	defer close(stop)
	// A silent server simulates a half-open connection.
	srv, conns := countingServer(t, func(*websocket.Conn) { <-stop })

	s := NewStreamer([]string{"s"}, wsURL(srv), time.Hour, 5*time.Second, 200*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = s.Run(ctx) }()

	deadline := time.Now().Add(4 * time.Second)
	for conns.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("expected a reconnect after read timeout, got %d connection(s)", conns.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestStreamer_PingsKeepConnectionAlive(t *testing.T) {
	stop := make(chan struct{})
	defer close(stop)
	var pongs atomic.Int64
	srv, conns := countingServer(t, func(c *websocket.Conn) {
		c.SetPongHandler(func(string) error { pongs.Add(1); return nil })
		go func() { // read loop so pong frames are processed
			for {
				if _, _, err := c.ReadMessage(); err != nil {
					return
				}
			}
		}()
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if err := c.WriteControl(websocket.PingMessage, []byte("hi"), time.Now().Add(time.Second)); err != nil {
					return
				}
			}
		}
	})

	s := NewStreamer([]string{"s"}, wsURL(srv), time.Hour, 5*time.Second, 200*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = s.Run(ctx) }()

	time.Sleep(800 * time.Millisecond)
	if n := conns.Load(); n != 1 {
		t.Errorf("expected pings to keep a single connection alive, got %d connections", n)
	}
	if pongs.Load() == 0 {
		t.Error("expected client to answer pings with pongs")
	}
}
