// Command example consumes a stream with jsconsumer until interrupted.
//
//	nats-server -js &
//	nats stream add ORDERS --subjects 'orders.>' --defaults
//	go run ./example
//	nats pub orders.new hello
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	jsconsumer "github.com/snapp-incubator/jetstream-consumer"
)

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("run", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	url := os.Getenv("NATS_URL")
	if url == "" {
		url = nats.DefaultURL
	}
	nc, err := nats.Connect(url, nats.MaxReconnects(-1))
	if err != nil {
		return err
	}
	defer nc.Drain() //nolint:errcheck // shutting down

	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}

	cfg := jsconsumer.Config{
		Stream: "ORDERS",
		Consumer: jetstream.ConsumerConfig{
			Durable:       "orders-worker",
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       30 * time.Second,
			MaxAckPending: 1000,
		},
		Workers:   8,
		BatchSize: 100,
		NakDelay:  5 * time.Second,
		OnError: func(err error) {
			// Count these; a steady rate means the cluster or the consumer is unhappy.
			slog.Warn("consumer rebuilt", "cause", err)
		},
	}

	handler := func(ctx context.Context, msg jetstream.Msg) error {
		if len(msg.Data()) == 0 {
			return errors.New("empty payload") // nak, retried after NakDelay
		}
		if string(msg.Data()) == "poison" {
			return jsconsumer.ErrTerminate // term, never redelivered
		}
		slog.InfoContext(ctx, "order", "subject", msg.Subject(), "data", string(msg.Data()))
		return nil // ack
	}

	return jsconsumer.Run(ctx, js, cfg, handler)
}
