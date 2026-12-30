package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

var errAuthRejected = errors.New("the broker rejected the credentials")

// connWatch reports connection failures that franz-go would otherwise retry
// silently and without limit.
type connWatch struct {
	stderr io.Writer
	stop   context.CancelCauseFunc

	mu        sync.Mutex
	connected bool // at least one connection has succeeded
	failing   bool // reset by the next successful connection
	done      bool // the command has finished
}

var _ kgo.HookBrokerConnect = (*connWatch)(nil)

// watchConnections returns a context that is canceled when the broker rejects
// the credentials before any connection has succeeded. Later rejections are
// retried, since a rotated token or password can still recover.
// The returned function also silences later reports: closing a client does not
// wait for its connection attempts.
func watchConnections(ctx context.Context, stderr io.Writer) (context.Context, *connWatch, context.CancelFunc) {
	ctx, stop := context.WithCancelCause(ctx)
	w := &connWatch{stderr: stderr, stop: stop}
	return ctx, w, func() {
		stop(nil)
		w.mu.Lock()
		defer w.mu.Unlock()
		w.done = true
	}
}

// OnBrokerConnect runs after the TLS and SASL handshakes.
func (w *connWatch) OnBrokerConnect(meta kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, kgo.ErrClientClosed) {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return
	}
	if err == nil {
		w.connected, w.failing = true, false
		return
	}
	first := !w.failing
	w.failing = true
	if !w.connected && isAuthRejection(err) {
		w.stop(fmt.Errorf("%w: %w", errAuthRejected, err))
		return
	}
	// Report each outage once.
	if first {
		addr := net.JoinHostPort(meta.Host, strconv.Itoa(int(meta.Port)))
		fmt.Fprintf(w.stderr, "kafko: cannot connect to broker %s, retrying: %v\n", addr, err)
	}
}

func isAuthRejection(err error) bool {
	return errors.Is(err, kerr.SaslAuthenticationFailed) || errors.Is(err, kerr.UnsupportedSaslMechanism)
}

// authRejection returns the rejection that canceled ctx, if any.
func authRejection(ctx context.Context) error {
	if cause := context.Cause(ctx); errors.Is(cause, errAuthRejected) {
		return cause
	}
	return nil
}
