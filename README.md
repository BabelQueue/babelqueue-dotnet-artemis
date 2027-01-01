# BabelQueue — Apache ActiveMQ Artemis (.NET)

BabelQueue is an open-source, broker-agnostic message standard and SDK family that lets PHP (Laravel, Symfony), Python, Go, Node.js, Java and .NET services, plus Rust in a 0.x preview, exchange queue jobs over one strict, versioned JSON envelope on brokers you already run, such as Redis, RabbitMQ or Kafka, with no PHP `serialize()` on the wire. Documentation: [babelqueue.com](https://babelqueue.com).

`BabelQueue.Artemis` — an Apache ActiveMQ Artemis transport for
[BabelQueue](https://babelqueue.com), built on **AMQP 1.0** (AMQPNetLite) and the
framework-agnostic [`BabelQueue.Core`](https://www.nuget.org/packages/BabelQueue.Core).

A canonical-envelope **publisher** and a URN-routed AMQP 1.0 **consumer**, so an Artemis-based
.NET service speaks the same wire contract (envelope shape, URN identity, trace propagation) as
the Java, Python, Go and Node SDKs. Implements
[§7 of the broker-bindings contract](https://babelqueue.com/docs/spec/1.x/broker-bindings#apache-activemq-artemis).

Artemis speaks AMQP 1.0 (not RabbitMQ's 0-9-1), and gives the binding native primitives —
per-message settlement, scheduled delivery, a delivery counter and a dead-letter address — so
this transport maps onto them (the envelope stays `schema_version: 1`):

- the envelope JSON is the message **body**; the contract fields are mirrored onto the AMQP a JMS
  peer reads — `correlation-id` = `trace_id`, `creation-time` = `meta.created_at`, the
  `x-opt-jms-type` message annotation = URN (so a Java/JMS or AMQP consumer routes on `JMSType`
  without decoding the body) — plus the `bq-` application properties;
- consume settles per message: **`Accept` after success**; a throwing handler settles the
  message **`Modified{delivery-failed: true}`** so the broker redelivers it and increments the AMQP
  `delivery-count`;
- **`attempts = max(body, delivery-count)`** — the AMQP delivery-count header is 0-based (0 on
  first delivery), so it maps directly with no −1 (the Java JMS binding reads the 1-based
  `JMSXDeliveryCount` and subtracts 1, arriving at the same 0-based `attempts`);
- delay uses Artemis's **native** AMQP scheduled delivery (`x-opt-delivery-time`); terminal
  failures go to an opt-in `<queue>.dlq` carrying the canonical envelope plus the additive
  `dead_letter` block, cross-language alongside Artemis's own dead-letter address.

## Install

```bash
dotnet add package BabelQueue.Artemis
```

It pulls `BabelQueue.Core` and `AMQPNetLite.Core` transitively.

## Produce

```csharp
using Amqp;
using BabelQueue.Artemis;

var connection = new Connection(new Address("amqp://user:pass@localhost:5672"));
var session = new Session(connection);
var sender = new AmqpSenderLink(new SenderLink(session, "orders-sender", "orders"), "orders");

var id = await new ArtemisPublisher(sender)
    .PublishAsync("urn:babel:orders:created", new Dictionary<string, object?> { ["order_id"] = 1042 });
```

`PublishAsync(urn, data)` returns the message `meta.id`; overloads add a `traceId` and a relative
`TimeSpan delay` (native scheduled delivery).

## Consume

```csharp
using Amqp;
using BabelQueue;
using BabelQueue.Artemis;

var receiver = new AmqpReceiverLink(new ReceiverLink(session, "orders-worker", "orders"));
var dlq = new AmqpSenderLink(new SenderLink(session, "dlq-sender", "orders.dlq"), "orders.dlq");

var handlers = new Dictionary<string, BabelHandler>
{
    ["urn:babel:orders:created"] = (env, message, ct) =>
    {
        // env.Data, env.TraceId, env.Attempts ...
        return Task.CompletedTask;
    },
};

var options = new ArtemisConsumerOptions
{
    DeadLetterSender = dlq,   // enables the cross-language <queue>.dlq
    MaxTries = 3,
    OnError = (err, env, msg) => Console.Error.WriteLine(err),
};

var worker = new ArtemisConsumer(receiver, handlers, options);
await worker.RunAsync(cancellationToken); // receive → process → Accept, until cancelled
```

A successful handler `Accept`s the message. A throwing handler settles it
`Modified{delivery-failed: true}` (the broker redelivers and bumps `delivery-count`; a plain `Release` would
*not* bump it, so `MaxTries` would never be reached); once `MaxTries` is reached the envelope goes to
`<queue>.dlq` with a `dead_letter` block. The consumer routes on the `x-opt-jms-type` annotation
(falling back to the body URN), so it never decodes a message it cannot handle. Unknown-URN
strategy is one of `fail` / `delete` / `release` / `dead_letter`.

**Keep `max-delivery-attempts` ≥ `MaxTries`.** Because a failing handler now advances `delivery-count`, Artemis's native `max-delivery-attempts` (broker default 10) applies to this path too. If it is lower than `MaxTries` (e.g. `MaxTries = 15` with the default 10), the broker moves the message to its native dead-letter address first — verbatim, without the `dead_letter` block — and `<queue>.dlq` never fills. Set it on the address/queue to at least `MaxTries`.

**Custom receivers.** `IAmqpReceiver.ModifyAsync` is a default interface method that falls back to `ReleaseAsync`; a custom `IAmqpReceiver` (not `AmqpReceiverLink`) must override it with a *modified / delivery-failed* settle, otherwise a throwing handler redelivers without bumping the counter.

**Schema-version gate (ADR-0037).** Before decoding, the consumer reads the `bq_schema_version` application property (underscores — ADR-0017). Absent or blank decodes as usual; any other value must be exactly `"1"`, otherwise the message is settled on its **first delivery** (whatever the counters say), never decoded, never retried, never handed to a handler: under `UnknownUrn = delete` it is accepted (dropped); with a `DeadLetterSender` its body is written **exactly as received** (byte for byte, no `dead_letter` block; a binary body stays binary) to `<queue>.dlq` and then accepted; with no `DeadLetterSender` it is accepted and dropped with a terminal-drop warning (ADR-0044, below). Only the configured `UnknownUrn` strategy is read (`release` behaves as `fail`). If the DLQ write itself fails, the message is **not** accepted: it is `Release`d for redelivery (a plain AMQP *released* outcome, not *modified / delivery-failed*), reported via `OnError` (after the settle; a throwing `OnError` cannot leave it unsettled), the consumer backs off for one `ReceiveTimeout` and `RunAsync` keeps running.

**Poison (ADR-0037).** A body that can never reach a handler — invalid UTF-8, not a JSON object, an object without a valid `job`/`urn`, or any other non-conformant envelope — is never retried. With a `DeadLetterSender` it is written to `<queue>.dlq` as the ADR-0035 record (`reason: "poison"`; a strict JSON object is spliced byte for byte, anything else is wrapped as `raw`, base64 for invalid UTF-8) and accepted only after the write; a failed write releases it exactly like the gate. `dead_letter.original_queue` is `ArtemisConsumerOptions.Queue`, else the `DeadLetterSender` address without its `.dlq` suffix. Under `UnknownUrn = delete`, or with no `DeadLetterSender`, it is accepted and dropped (with no sender: a terminal-drop warning, below). **Behaviour change:** before, a non-conformant body was forwarded raw to `<queue>.dlq` (no `dead_letter` block).

**No `DeadLetterSender`: the terminal drop (ADR-0044).** Without a sender a message the consumer accepts without handling and
keeps nowhere is never dropped silently: an exhausted handler failure (`MaxTries` reached), the `dead_letter` unknown-URN
strategy (which never writes while the DLQ is off), a poison body and a version-gated message are accepted and **one**
`System.Diagnostics.Trace` warning is written, as `key=value` pairs:
`BabelQueue.Artemis: terminal drop, no dead-letter sender is configured: reason=exhausted meta_id=… trace_id=… queue=orders attempts=3`
(`reason` is `exhausted` or `dead_letter_disabled`; `meta_id` / `trace_id` are empty for a body that is not an envelope). `delete`
and a retry below the cap do not warn. An unknown URN under `fail` / `release` is left to the broker (redelivery,
`max-delivery-attempts` and its dead-letter address own it), so it is not a terminal drop.

> `AmqpSenderLink` / `AmqpReceiverLink` wrap the AMQPNetLite links; the publisher and consumer
> depend on the `IAmqpSender` / `IAmqpReceiver` seams, so they unit-test against mocks with no
> broker. A receiver link is single-threaded — run one `ArtemisConsumer` per link.

## Contract mapping (§7)

| Envelope | Apache ActiveMQ Artemis (AMQP 1.0) |
| :--- | :--- |
| body | message body (byte-identical across SDKs) |
| `job` (URN) | `x-opt-jms-type` annotation → JMSType (consumer routes on this) |
| `trace_id` | `correlation-id` → JMSCorrelationID |
| `meta.created_at` | `creation-time` → JMSTimestamp (Unix ms) |
| `meta.schema_version` | application property `bq-schema-version` (`"1"`) |
| `meta.lang` | application property `bq-source-lang` |
| `attempts` | `max(body, delivery-count)` (AMQP counter is 0-based) |
| reserve / ack | `Receive` → process → **`Accept`** |
| retry / delay | `Modified{delivery-failed}` redelivery (handler failure) · plain `Release` (gate / poison DLQ-write failure, `release` unknown-URN) · native `x-opt-delivery-time` |
| dead-letter | `<queue>.dlq` + `dead_letter` block (alongside the native DLA) |

The `bq-` application-property values are strings (integers as decimal, e.g. `"1"`); `bq-app-id`
is `"babelqueue"`. The envelope is unchanged (`schema_version` stays `1`); Artemis is purely
additive.

## Tracing a publish (ADR-0028, ADR-0038)

`PublishEnvelopeAsync(envelope, headers, ...)` sends an **already-built** envelope exactly as given (the same
§7 projection, header overlay and scheduled delivery as `PublishWithHeadersAsync`, no rebuild). Use it as the `send` callback of
`BabelQueue.Core`'s `Telemetry.PublishAsync`, so the producer span's `messaging.message.id` is the `meta.id` that
reaches the wire and the span's `traceparent` rides beside the envelope:

```csharp
using BabelQueue.Tracing;

var headers = new Dictionary<string, string>();
await Telemetry.PublishAsync("urn:babel:orders:created", data, headers,
    env => publisher.PublishEnvelopeAsync(env, headers), "orders", Telemetry.Systems.ActiveMq);
```

The `queue` argument you give `Telemetry.PublishAsync` becomes `meta.queue`; `PublishEnvelopeAsync` does not change
the envelope. The envelope is unchanged (`schema_version` stays `1`). Needs no `BabelQueue.Core` newer than the
one this package already requires.

## Build & test

```bash
dotnet test
```

The AMQP send/receive seams are mocked with Moq and `Amqp.Message` is constructed directly — no
Artemis, no network. The vendored conformance suite (v1.13.0: `poison_dlq`, `version_gate_artemis`) is run too. xUnit, ≥90% line coverage (Coverlet).

## License

MIT
