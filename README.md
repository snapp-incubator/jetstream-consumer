# jetstream-consumer

A small supervisor for durable JetStream pull consumers in Go. It creates the consumer, pulls from it with a bounded worker pool, and rebuilds the whole thing with backoff whenever the session stops for any reason other than shutdown.

## The problem

A durable pull consumer written on top of `nats.go`'s `Messages()` iterator can go silent after a NATS cluster restart while its connection looks perfectly healthy. The iterator only sends a new pull request once its pending count drops below a threshold, and the two mechanisms that reset that count after the server holding the parked request goes away, the missed-heartbeat monitor and the reconnect handler, only run while a `Next()` call is in flight. Any code that calls `Next()` with a short deadline, which is the obvious way to make the loop observe a context, disables both. Nothing errors, nothing logs, and the server reports zero waiting pull requests forever. A fix is proposed upstream in [nats-io/nats.go#2135](https://github.com/nats-io/nats.go/pull/2135); until it is released, the reconnect watcher below covers it.

Even without that bug, every application ends up writing the same loop: create or update the consumer, pull, handle `ErrConsumerDeleted` and friends, back off, recreate. That loop is where most of the subtle mistakes live, and it is copied from service to service.

## What it does

- Supervises one durable consumer: `CreateOrUpdateConsumer`, one `Messages()` session, and on any exit that is not context cancellation an exponential backoff with jitter and a rebuild. The cause of every rebuild is logged and passed to `OnError`.
- Calls `Next()` with `NextContext` and no per-call deadline, so `nats.go`'s own heartbeat and reconnect handling stays armed.
- Ends the session on reconnect, so the new connection gets a fresh pull request instead of inheriting accounting that points at a server that is gone.
- Runs a stall watchdog that asks the server for consumer info and ends the session when it sees pending messages but no waiting pull request on two consecutive checks. This catches the silent failure class regardless of client library behavior.
- Feeds a bounded channel into `Workers` goroutines, so the pull batch is the backpressure and messages are never buffered beyond what the consumer's `MaxAckPending` allows.
- Acks on a nil return, naks on an error (with `NakDelay` when set), terms on `ErrTerminate`, and recovers a handler panic into a nak so the message is redelivered instead of lost.
- Extracts W3C trace context from message headers into the handler's context with the configured OpenTelemetry propagator, case-insensitively, because NATS headers are not canonicalized.
- Stops the iterator before closing the worker channel on shutdown, drains what is already buffered, and leaves unacked messages to `AckWait` rather than terminating them.

## What it deliberately does not do

- No push consumers, no ordered consumers, no ephemeral consumers. `Durable` is required.
- No metrics. Count `OnError` calls and watch `num_waiting` / `num_pending` on the server side, which is what the watchdog looks at too.
- No retries with dead-letter routing beyond nak, delayed nak and term. Redelivery policy belongs to the consumer configuration.
- No logger or tracer abstraction. It takes a `*slog.Logger` and a `propagation.TextMapPropagator` and nothing else.

## Usage

```go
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
}

err := jsconsumer.Run(ctx, js, cfg, func(ctx context.Context, msg jetstream.Msg) error {
	if string(msg.Data()) == "poison" {
		return jsconsumer.ErrTerminate // term: never redelivered
	}
	return process(ctx, msg) // nil acks, an error naks
})
```

`Run` blocks until `ctx` is cancelled and then returns `ctx.Err()`. A configuration error is returned immediately. See `example/main.go` for a runnable program.

## Configuration

| Field | Default | Meaning |
| --- | --- | --- |
| `Stream` | required | Stream the consumer reads from. |
| `Consumer` | required `Durable` | Passed to `CreateOrUpdateConsumer` on every rebuild. |
| `Workers` | 1 | Goroutines running the handler. |
| `BatchSize` | 100 | Pull batch and worker channel size. Clamped to `Consumer.MaxAckPending` when set. |
| `NakDelay` | 0 | When positive, failed messages are nak'd with this delay. |
| `MinBackoff`, `MaxBackoff` | 1s, 30s | Bounds of the rebuild backoff. Reset after a session that delivered at least one message. |
| `StallCheckInterval` | 30s | Watchdog period. Negative disables the watchdog. |
| `Logger` | `slog.Default()` | Structured logger. |
| `Propagator` | `otel.GetTextMapPropagator()` | Extracts trace context from message headers. |
| `OnError` | nil | Called with the cause of every rebuild. |

## Why not just `Consume()`

`nats.go`'s callback `Consume()` handles reconnects and heartbeats in its own goroutine and does not have the stall described above. If you can process messages one at a time on its callback goroutine, use it directly. What it does not give you is a bounded worker pool with backpressure, a rebuild after the consumer is deleted or the iterator terminates, panic recovery, or trace propagation, and that is exactly the part this package exists for. Both `Consume()` and `Messages()` leave the recreate-with-backoff loop to the application.

## Operational notes

- `InactiveThreshold` on the consumer should be longer than any restart you expect to survive. A durable that stalls for longer than its threshold is deleted by the server together with its ack state. The supervisor recreates it, but redelivery then starts from the consumer's `DeliverPolicy`.
- `AckWait` bounds how long a message stays with a crashed worker before redelivery. Keep it above the slowest expected handler run.
- A rebuild is not free: in-flight messages are redelivered after `AckWait`. A rebuild every few minutes is a symptom, and `OnError` is the place to count them.

## License

Apache 2.0.
