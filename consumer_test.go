package jsconsumer_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	jsconsumer "github.com/snapp-incubator/jetstream-consumer"
)

// startServer runs an embedded JetStream server. port 0 picks a free port;
// storeDir "" makes a fresh temp dir. Both are returned so the caller can
// restart the same server.
func startServer(t *testing.T, port int, storeDir string) (*server.Server, int, string) {
	t.Helper()
	if storeDir == "" {
		storeDir = t.TempDir()
	}
	if port == 0 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port = l.Addr().(*net.TCPAddr).Port
		_ = l.Close()
	}
	opts := &server.Options{
		Host:      "127.0.0.1",
		Port:      port,
		JetStream: true,
		StoreDir:  storeDir,
		NoLog:     true,
		NoSigs:    true,
	}
	s, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("server not ready")
	}
	t.Cleanup(s.Shutdown)
	return s, port, storeDir
}

func connect(t *testing.T, port int) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	nc, err := nats.Connect(fmt.Sprintf("nats://127.0.0.1:%d", port),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(100*time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return nc, js
}

func createStream(t *testing.T, js jetstream.JetStream, name string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     name,
		Subjects: []string{name + ".>"},
		Storage:  jetstream.FileStorage,
	}); err != nil {
		t.Fatal(err)
	}
}

func publish(t *testing.T, js jetstream.JetStream, subject, body string, hdr nats.Header) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	msg := &nats.Msg{Subject: subject, Data: []byte(body), Header: hdr}
	if _, err := js.PublishMsg(ctx, msg); err != nil {
		t.Fatal(err)
	}
}

func testConfig(stream, durable string) jsconsumer.Config {
	return jsconsumer.Config{
		Stream: stream,
		Consumer: jetstream.ConsumerConfig{
			Durable:       durable,
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       2 * time.Second,
			MaxAckPending: 50,
		},
		Workers:            2,
		BatchSize:          10,
		MinBackoff:         100 * time.Millisecond,
		MaxBackoff:         500 * time.Millisecond,
		StallCheckInterval: 200 * time.Millisecond,
		Logger:             slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Propagator:         propagation.TraceContext{},
	}
}

// runInBackground starts Run and fails the test if it returns anything but
// the context error.
func runInBackground(t *testing.T, js jetstream.JetStream, cfg jsconsumer.Config, h jsconsumer.Handler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- jsconsumer.Run(ctx, js, cfg, h) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("Run returned %v, want context.Canceled", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("Run did not return after cancel")
		}
	})
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestDeliverAckAndTraceContext(t *testing.T) {
	_, port, _ := startServer(t, 0, "")
	_, js := connect(t, port)
	createStream(t, js, "T1")

	var mu sync.Mutex
	got := map[string]trace.TraceID{}
	runInBackground(t, js, testConfig("T1", "c1"), func(ctx context.Context, msg jetstream.Msg) error {
		mu.Lock()
		got[string(msg.Data())] = trace.SpanContextFromContext(ctx).TraceID()
		mu.Unlock()
		return nil
	})

	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	publish(t, js, "T1.a", "with-trace", nats.Header{"traceparent": []string{traceparent}})
	publish(t, js, "T1.a", "no-trace", nil)

	waitFor(t, 10*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 2
	}, "both messages")

	mu.Lock()
	defer mu.Unlock()
	if got["with-trace"].String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Errorf("trace id = %s, want 4bf92f3577b34da6a3ce929d0e0e4736", got["with-trace"])
	}
	if got["no-trace"].IsValid() {
		t.Errorf("message without traceparent got trace id %s", got["no-trace"])
	}

	// Everything acked: nothing pending, nothing in flight.
	waitFor(t, 5*time.Second, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c, err := js.Consumer(ctx, "T1", "c1")
		if err != nil {
			return false
		}
		info, err := c.Info(ctx)
		return err == nil && info.NumPending == 0 && info.NumAckPending == 0
	}, "acks")
}

func TestHandlerErrorNaksAndRedelivers(t *testing.T) {
	_, port, _ := startServer(t, 0, "")
	_, js := connect(t, port)
	createStream(t, js, "T2")

	var deliveries atomic.Int32
	runInBackground(t, js, testConfig("T2", "c2"), func(_ context.Context, _ jetstream.Msg) error {
		if deliveries.Add(1) == 1 {
			return errors.New("boom")
		}
		return nil
	})
	publish(t, js, "T2.a", "x", nil)
	waitFor(t, 10*time.Second, func() bool { return deliveries.Load() >= 2 }, "redelivery after nak")
}

func TestPanicNaksAndRedelivers(t *testing.T) {
	_, port, _ := startServer(t, 0, "")
	_, js := connect(t, port)
	createStream(t, js, "T2p")

	var deliveries atomic.Int32
	runInBackground(t, js, testConfig("T2p", "c2p"), func(_ context.Context, _ jetstream.Msg) error {
		if deliveries.Add(1) == 1 {
			panic("boom")
		}
		return nil
	})
	publish(t, js, "T2p.a", "x", nil)
	waitFor(t, 10*time.Second, func() bool { return deliveries.Load() >= 2 }, "redelivery after panic")
}

func TestTerminateIsNotRedelivered(t *testing.T) {
	_, port, _ := startServer(t, 0, "")
	_, js := connect(t, port)
	createStream(t, js, "T3")

	var deliveries atomic.Int32
	cfg := testConfig("T3", "c3")
	cfg.Consumer.AckWait = 500 * time.Millisecond
	runInBackground(t, js, cfg, func(_ context.Context, _ jetstream.Msg) error {
		deliveries.Add(1)
		return fmt.Errorf("bad message: %w", jsconsumer.ErrTerminate)
	})
	publish(t, js, "T3.a", "x", nil)
	waitFor(t, 10*time.Second, func() bool { return deliveries.Load() >= 1 }, "first delivery")
	time.Sleep(2 * time.Second) // several AckWait periods
	if n := deliveries.Load(); n != 1 {
		t.Fatalf("terminated message delivered %d times, want 1", n)
	}
}

func TestRebuildAfterConsumerDeleted(t *testing.T) {
	_, port, _ := startServer(t, 0, "")
	_, js := connect(t, port)
	createStream(t, js, "T4")

	var rebuilds atomic.Int32
	seen := newSeen()
	cfg := testConfig("T4", "c4")
	cfg.OnError = func(error) { rebuilds.Add(1) }
	runInBackground(t, js, cfg, func(_ context.Context, msg jetstream.Msg) error {
		seen.add(string(msg.Data()))
		return nil
	})
	publish(t, js, "T4.a", "before", nil)
	waitFor(t, 10*time.Second, func() bool { return seen.has("before") }, "first message")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := js.DeleteConsumer(ctx, "T4", "c4"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool { return rebuilds.Load() >= 1 }, "rebuild")

	// The recreated consumer starts from the beginning of the stream, so
	// "before" is redelivered; only "after" proves the new session works.
	publish(t, js, "T4.a", "after", nil)
	waitFor(t, 10*time.Second, func() bool { return seen.has("after") }, "message after rebuild")
}

func TestRecoverAfterServerRestart(t *testing.T) {
	s, port, storeDir := startServer(t, 0, "")
	_, js := connect(t, port)
	createStream(t, js, "T5")

	var rebuilds atomic.Int32
	seen := newSeen()
	cfg := testConfig("T5", "c5")
	cfg.OnError = func(error) { rebuilds.Add(1) }
	runInBackground(t, js, cfg, func(_ context.Context, msg jetstream.Msg) error {
		seen.add(string(msg.Data()))
		return nil
	})
	publish(t, js, "T5.a", "before", nil)
	waitFor(t, 10*time.Second, func() bool { return seen.has("before") }, "first message")

	s.Shutdown()
	s.WaitForShutdown()
	time.Sleep(time.Second)
	startServer(t, port, storeDir)

	waitFor(t, 15*time.Second, func() bool { return rebuilds.Load() >= 1 }, "rebuild after reconnect")
	publish(t, js, "T5.a", "after", nil)
	waitFor(t, 15*time.Second, func() bool { return seen.has("after") }, "message after restart")
}

type seenSet struct {
	mu sync.Mutex
	m  map[string]int
}

func newSeen() *seenSet { return &seenSet{m: map[string]int{}} }

func (s *seenSet) add(k string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[k]++
}

func (s *seenSet) has(k string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m[k] > 0
}

func TestConfigValidation(t *testing.T) {
	_, port, _ := startServer(t, 0, "")
	_, js := connect(t, port)
	noop := func(context.Context, jetstream.Msg) error { return nil }

	cases := map[string]struct {
		cfg jsconsumer.Config
		h   jsconsumer.Handler
	}{
		"no stream":     {cfg: jsconsumer.Config{Consumer: jetstream.ConsumerConfig{Durable: "d"}}, h: noop},
		"no durable":    {cfg: jsconsumer.Config{Stream: "s"}, h: noop},
		"negative":      {cfg: jsconsumer.Config{Stream: "s", Consumer: jetstream.ConsumerConfig{Durable: "d"}, Workers: -1}, h: noop},
		"backoff order": {cfg: jsconsumer.Config{Stream: "s", Consumer: jetstream.ConsumerConfig{Durable: "d"}, MinBackoff: time.Minute, MaxBackoff: time.Second}, h: noop},
		"nil handler":   {cfg: jsconsumer.Config{Stream: "s", Consumer: jetstream.ConsumerConfig{Durable: "d"}}, h: nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if err := jsconsumer.Run(context.Background(), js, tc.cfg, tc.h); err == nil {
				t.Fatal("expected a validation error")
			}
		})
	}
}
