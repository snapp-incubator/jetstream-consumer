// Package jsconsumer supervises a durable JetStream pull consumer.
//
// It creates (or updates) the consumer, pulls from it with a blocking
// Messages() iterator, fans the messages out to a bounded worker pool, and
// rebuilds the whole thing with backoff whenever the session ends for any
// reason other than context cancellation: an iterator error, a reconnect, a
// deleted consumer, or a stall detected by the watchdog.
package jsconsumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/textproto"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// ErrTerminate can be returned (or wrapped) by a Handler to Term the message
// instead of Nak-ing it, so the server never redelivers it.
var ErrTerminate = errors.New("jsconsumer: terminate message")

// errReconnected ends a session after the NATS connection was re-established.
var errReconnected = errors.New("jsconsumer: connection re-established")

// errStalled ends a session when the watchdog sees pending messages but no
// outstanding pull request on the server.
var errStalled = errors.New("jsconsumer: consumer stalled")

// Handler processes one message. A nil return acks the message, an error naks
// it (with Config.NakDelay when set) and an error wrapping ErrTerminate terms
// it. A panic is recovered, logged and treated as an error.
type Handler func(ctx context.Context, msg jetstream.Msg) error

// Config describes the consumer to supervise.
type Config struct {
	// Stream is the name of the stream the consumer reads from.
	Stream string
	// Consumer is passed to CreateOrUpdateConsumer on every rebuild.
	// Durable must be set.
	Consumer jetstream.ConsumerConfig
	// Workers is the number of goroutines running the Handler. Default 1.
	Workers int
	// BatchSize is the pull batch (PullMaxMessages) and the size of the
	// buffer between the puller and the workers. Default 100. It is clamped
	// to Consumer.MaxAckPending when that is set.
	BatchSize int
	// NakDelay, when positive, is used for NakWithDelay instead of Nak.
	NakDelay time.Duration
	// MinBackoff and MaxBackoff bound the exponential backoff between
	// rebuilds. Defaults 1s and 30s.
	MinBackoff time.Duration
	MaxBackoff time.Duration
	// StallCheckInterval is how often the watchdog asks the server for
	// consumer info. Two consecutive checks with pending messages and no
	// waiting pull request end the session. Default 30s; a negative value
	// disables the watchdog.
	StallCheckInterval time.Duration
	// Logger defaults to slog.Default().
	Logger *slog.Logger
	// Propagator extracts trace context from message headers into the
	// Handler's context. Defaults to otel.GetTextMapPropagator().
	Propagator propagation.TextMapPropagator
	// OnError is called with the cause of every rebuild.
	OnError func(err error)
}

func (c *Config) validate() error {
	if c.Stream == "" {
		return errors.New("jsconsumer: Stream is required")
	}
	if c.Consumer.Durable == "" {
		return errors.New("jsconsumer: Consumer.Durable is required")
	}
	if c.Workers < 0 || c.BatchSize < 0 || c.NakDelay < 0 || c.MinBackoff < 0 || c.MaxBackoff < 0 {
		return errors.New("jsconsumer: durations and counts must not be negative")
	}
	if c.MinBackoff > 0 && c.MaxBackoff > 0 && c.MinBackoff > c.MaxBackoff {
		return errors.New("jsconsumer: MinBackoff must not exceed MaxBackoff")
	}
	return nil
}

func (c *Config) withDefaults() Config {
	out := *c
	if out.Workers == 0 {
		out.Workers = 1
	}
	if out.BatchSize == 0 {
		out.BatchSize = 100
	}
	if out.Consumer.MaxAckPending > 0 && out.BatchSize > out.Consumer.MaxAckPending {
		out.BatchSize = out.Consumer.MaxAckPending
	}
	if out.MinBackoff == 0 {
		out.MinBackoff = time.Second
	}
	if out.MaxBackoff == 0 {
		out.MaxBackoff = 30 * time.Second
	}
	if out.MaxBackoff < out.MinBackoff {
		out.MaxBackoff = out.MinBackoff
	}
	if out.StallCheckInterval == 0 {
		out.StallCheckInterval = 30 * time.Second
	}
	if out.Logger == nil {
		out.Logger = slog.Default()
	}
	if out.Propagator == nil {
		out.Propagator = otel.GetTextMapPropagator()
	}
	return out
}

// Run supervises the consumer until ctx is cancelled and returns ctx.Err().
// A configuration error is returned immediately.
func Run(ctx context.Context, js jetstream.JetStream, cfg Config, h Handler) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	if h == nil {
		return errors.New("jsconsumer: Handler is required")
	}
	cfg = cfg.withDefaults()
	log := cfg.Logger.With("stream", cfg.Stream, "consumer", cfg.Consumer.Durable)

	backoff := cfg.MinBackoff
	for {
		delivered, err := runSession(ctx, js, cfg, log, h)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			err = errors.New("jsconsumer: session ended without a cause")
		}
		log.Warn("consumer session ended, rebuilding", "error", err, "delivered", delivered, "backoff", backoff)
		if cfg.OnError != nil {
			cfg.OnError(err)
		}
		if delivered > 0 {
			backoff = cfg.MinBackoff
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(jitter(backoff)):
		}
		backoff = min(backoff*2, cfg.MaxBackoff)
	}
}

func jitter(d time.Duration) time.Duration {
	// ±20%
	f := 0.8 + rand.Float64()*0.4 //nolint:gosec // jitter, not security
	return time.Duration(float64(d) * f)
}

type task struct {
	ctx context.Context
	msg jetstream.Msg
}

// runSession runs one create-pull-process cycle and returns the number of
// messages handed to workers and the reason it ended.
func runSession(ctx context.Context, js jetstream.JetStream, cfg Config, log *slog.Logger, h Handler) (uint64, error) {
	consumer, err := js.CreateOrUpdateConsumer(ctx, cfg.Stream, cfg.Consumer)
	if err != nil {
		return 0, fmt.Errorf("create consumer: %w", err)
	}

	msgs, err := consumer.Messages(jetstream.PullMaxMessages(cfg.BatchSize))
	if err != nil {
		return 0, fmt.Errorf("open iterator: %w", err)
	}

	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// stopCause is set by whichever watcher stops the iterator, so the puller
	// can report it instead of a bare ErrMsgIteratorClosed.
	var stopCause atomic.Pointer[error]
	stopWith := func(cause error) {
		if stopCause.CompareAndSwap(nil, &cause) {
			msgs.Stop()
		}
	}

	var watchers sync.WaitGroup
	watchers.Add(1)
	go func() {
		defer watchers.Done()
		watchReconnect(sessionCtx, js.Conn(), stopWith)
	}()
	if cfg.StallCheckInterval > 0 {
		watchers.Add(1)
		go func() {
			defer watchers.Done()
			watchStall(sessionCtx, consumer, cfg.StallCheckInterval, log, stopWith)
		}()
	}

	tasks := make(chan task, cfg.BatchSize)
	var workers sync.WaitGroup
	for i := range cfg.Workers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			worker(cfg, log.With("worker", i), h, tasks)
		}()
	}

	log.Info("consuming", "workers", cfg.Workers, "batch", cfg.BatchSize)
	delivered, pullErr := pull(ctx, cfg, msgs, tasks)
	// Ordering matters: the iterator is stopped (by pull) before the channel
	// is closed, so nothing can send on a closed channel; workers then drain
	// whatever is already buffered.
	close(tasks)
	workers.Wait()
	cancel()
	watchers.Wait()

	if pullErr != nil && errors.Is(pullErr, jetstream.ErrMsgIteratorClosed) {
		if cause := stopCause.Load(); cause != nil {
			pullErr = *cause
		}
	}
	return delivered, pullErr
}

// pull runs the iterator until ctx is cancelled or Next returns an error. The
// iterator is stopped before returning.
func pull(ctx context.Context, cfg Config, msgs jetstream.MessagesContext, tasks chan<- task) (delivered uint64, err error) {
	defer msgs.Stop()

	for {
		// Next must be allowed to block: nats.go arms the missed-heartbeat
		// monitor and tracks connection status per call, so a short deadline
		// here would disable both. NextContext still lets ctx end the call.
		msg, nerr := msgs.Next(jetstream.NextContext(ctx))
		if nerr != nil {
			if ctx.Err() != nil {
				return delivered, ctx.Err()
			}
			return delivered, nerr
		}
		if msg == nil {
			continue
		}

		mctx := ctx
		if hdr := msg.Headers(); len(hdr) > 0 {
			mctx = cfg.Propagator.Extract(ctx, headerCarrier(hdr))
		}
		select {
		case tasks <- task{ctx: mctx, msg: msg}:
			delivered++
		case <-ctx.Done():
			// The message stays unacked and comes back after AckWait.
			return delivered, ctx.Err()
		}
	}
}

func worker(cfg Config, log *slog.Logger, h Handler, tasks <-chan task) {
	for t := range tasks {
		handle(cfg, log, h, t)
	}
}

func handle(cfg Config, log *slog.Logger, h Handler, t task) {
	err := func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				log.Error("handler panic", "panic", r, "stack", string(debug.Stack()))
				err = fmt.Errorf("handler panic: %v", r)
			}
		}()
		return h(t.ctx, t.msg)
	}()

	var ackErr error
	switch {
	case err == nil:
		ackErr = t.msg.Ack()
	case errors.Is(err, ErrTerminate):
		ackErr = t.msg.Term()
	case cfg.NakDelay > 0:
		ackErr = t.msg.NakWithDelay(cfg.NakDelay)
	default:
		ackErr = t.msg.Nak()
	}
	if err != nil {
		log.Warn("handler failed", "subject", t.msg.Subject(), "error", err)
	}
	if ackErr != nil {
		log.Warn("ack failed", "subject", t.msg.Subject(), "error", ackErr)
	}
}

// watchReconnect stops the session when the connection comes back. The
// iterator's pull-request accounting still points at the server that went
// away, so a fresh session with a fresh pull request is the safe way out.
func watchReconnect(ctx context.Context, nc *nats.Conn, stop func(error)) {
	if nc == nil {
		return
	}
	ch := nc.StatusChanged(nats.CONNECTED)
	defer nc.RemoveStatusListener(ch)
	select {
	case _, ok := <-ch:
		if ok {
			stop(errReconnected)
		}
	case <-ctx.Done():
	}
}

// watchStall ends the session when the server holds pending messages but no
// pull request from us on two consecutive checks.
func watchStall(ctx context.Context, c jetstream.Consumer, every time.Duration, log *slog.Logger, stop func(error)) {
	t := time.NewTicker(every)
	defer t.Stop()
	strikes := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		info, err := c.Info(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Debug("stall check: consumer info failed", "error", err)
			continue
		}
		if info.NumWaiting == 0 && info.NumPending > 0 {
			strikes++
			if strikes >= 2 {
				stop(fmt.Errorf("%w: %d pending, no waiting pull request", errStalled, info.NumPending))
				return
			}
			continue
		}
		strikes = 0
	}
}

// headerCarrier adapts nats.Header for a TextMapPropagator. NATS headers are
// case-sensitive and publishers write "traceparent" as often as
// "Traceparent", so lookups fall back to a case-insensitive scan.
type headerCarrier nats.Header

func (h headerCarrier) Get(key string) string {
	if v := nats.Header(h).Get(key); v != "" {
		return v
	}
	if v := nats.Header(h).Get(textproto.CanonicalMIMEHeaderKey(key)); v != "" {
		return v
	}
	for k, vs := range h {
		if strings.EqualFold(k, key) && len(vs) > 0 {
			return vs[0]
		}
	}
	return ""
}

func (h headerCarrier) Set(key, value string) { nats.Header(h).Set(key, value) }

func (h headerCarrier) Keys() []string {
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	return keys
}
