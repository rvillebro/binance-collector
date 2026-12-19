package notifier

import (
	"fmt"
	"net"
	"os"
	"sync"
)

// Notifier handles systemd service notifications and watchdog heartbeat.
type Notifier struct {
	mu      sync.Mutex
	conn    net.Conn
	address string
}

// NewNotifier creates a new Notifier. It reads the NOTIFY_SOCKET environment variable
// to determine where to send notifications. If the variable is not set, notifications
// are disabled.
func NewNotifier() (*Notifier, error) {
	addr := os.Getenv("NOTIFY_SOCKET")
	if addr == "" {
		return &Notifier{}, nil
	}

	// For systemd, we use unixgram (SOCK_DGRAM)
	conn, err := net.Dial("unixgram", addr)
	if err != nil {
		return nil, fmt.Errorf("failed to dial notify socket: %w", err)
	}

	return &Notifier{
		conn:    conn,
		address: addr,
	}, nil
}

func (n *Notifier) send(msg string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.conn == nil {
		return nil
	}
	_, err := n.conn.Write([]byte(msg))
	return err
}

// Enabled returns true if the notifier is configured and enabled.
func (n *Notifier) Enabled() bool {
	return n.address != ""
}

// Ready reports service initialization completion to systemd.
func (n *Notifier) Ready() error {
	return n.send("READY=1\n")
}

// Status sets a service status message in systemd.
func (n *Notifier) Status(msg string) error {
	return n.send(fmt.Sprintf("STATUS=%s\n", msg))
}

// Notify reports a healthy service state (heartbeat) to systemd watchdog.
func (n *Notifier) Notify() error {
	return n.send("WATCHDOG=1\n")
}

// NotifyError reports an error to systemd and triggers a watchdog failure.
func (n *Notifier) NotifyError(msg string) error {
	if msg != "" {
		_ = n.Status(msg)
	}
	return n.send("WATCHDOG=trigger\n")
}

// Close closes the notifier connection.
func (n *Notifier) Close() error {
	if n.conn != nil {
		return n.conn.Close()
	}
	return nil
}
