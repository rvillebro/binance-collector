package websocket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

	s := NewStreamer([]string{"btcusdt@aggTrade"}, wsURL, 1*time.Hour, 45*time.Second)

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
	s := NewStreamer([]string{"stream1", "stream2"}, "ws://test", time.Hour, 45*time.Second)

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
	s := NewStreamer([]string{"test"}, "ws://test", time.Hour, 45*time.Second)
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
