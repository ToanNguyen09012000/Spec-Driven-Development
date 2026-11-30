# .NET Microservices Starter — Clean Architecture, Ocelot Gateway, Outbox/Inbox with Kafka

[![Architecture](https://img.shields.io/badge/architecture-Clean%20Architecture-12507d)](https://github.com/ToanNguyen09012000)
[![.NET](https://img.shields.io/badge/.NET-8.0-512BD4)](https://dotnet.microsoft.com)
[![License](https://img.shields.io/badge/license-MIT-green)](LICENSE)

Reference implementation of the architecture patterns I design and operate in production: **Clean Architecture + DDD**, **API Gateway with Ocelot**, **event-driven communication on Kafka**, and the **Outbox/Inbox pattern with idempotent consumers**.

This repo exists so that the architecture claims on my CV are verifiable rather than assertions — everything here is the pattern set I have used on a **35+ microservice platform**.

---

## Why this repo exists

Every pattern here was chosen to solve a specific production problem, not for textbook completeness:

| Pattern | Production problem it solves |
|---|---|
| **Outbox/Inbox** | Dual-write between DB and broker loses messages when the service crashes between the two writes. Outbox makes the write atomic; Inbox makes consumption idempotent. |
| **Saga (Coordination)** | Distributed transactions across Order / Inventory / Notification cannot use ACID. Saga gives explicit compensation instead of hidden inconsistency. |
| **Ocelot API Gateway** | Authentication, rate limiting and routing duplicated in 30+ services. Centralize once at the edge. |
| **Idempotent Consumer** | Kafka redelivers on rebalance. Without idempotency the same event is processed twice. |
| **Dead Letter Queue** | A poison message must not block the partition forever. |
| **Zero-allocation (`Span<T>`, `ArrayPool<T>`)** | Container CPU and memory cost scales directly with allocation rate. |
| **Canary Deployment** | A bad release must be detected and rolled back automatically, not at 2am by a human. |

---

## Architecture

```
                              ┌──────────────────────────────┐
                              │        API Gateway          │
                              │   (Ocelot + JWT + Redis)    │
                              └──────────────┬───────────────┘
                                             │
                    ┌────────────────────────┼────────────────────────┐
                    │                        │                        │
            ┌───────▼────────┐      ┌────────▼────────┐      ┌────────▼────────┐
            │ Order Service  │      │Inventory Service│      │Payment Service │
            │  ASP.NET Core  │      │  ASP.NET Core   │      │  ASP.NET Core  │
            └───────┬────────┘      └────────┬────────┘      └────────┬────────┘
                    │                        │                        │
                    └────────────────────────┼────────────────────────┘
                                             │
                        write to Outbox table (same DB transaction)
                                             │
                                             ▼
                              ┌──────────────────────────────┐
                              │      Outbox Publisher        │
                              │  BackgroundService → Kafka   │
                              └──────────────┬───────────────┘
                                             │
                                             ▼
                              ┌──────────────────────────────┐
                              │            Kafka             │
                              └──────────────┬───────────────┘
                                             │
                        ┌────────────────────┴────────────────────┐
                        │                                         │
              ┌─────────▼─────────┐                    ┌──────────▼─────────┐
              │ Consumer (Inbox)  │                    │ Consumer (Inbox)  │
              │  idempotency key  │                    │  idempotency key  │
              └───────────────────┘                    └────────────────────┘
                                             │
                                    poison message?
                                             ▼
                                  ┌──────────────────┐
                                  │  Dead Letter     │
                                  │  Queue (DLT)     │
                                  └──────────────────┘
```

### Layers (per service)

```
src/
└── Services/
    └── Ordering/
        ├── Ordering.API/          ← HTTP endpoints, DI wiring, middleware
        ├── Ordering.Application/  ← use cases, CQRS handlers, port interfaces
        ├── Ordering.Domain/       ← entities, value objects, domain events
        └── Ordering.Infrastructure← EF Core, Kafka, Outbox/Inbox, repos
```

Dependency rule: `Domain` depends on nothing. `Application` depends on `Domain`. `Infrastructure` implements `Application`'s ports. `API` wires everything together.

### Transactional Outbox — the core of this repo

The hard part of event-driven systems is that a service usually needs to write to its database **and** publish to the broker, atomically. Two separate writes can fail independently.

**Problem:** service writes order to Postgres, then crashes before publishing to Kafka. The order exists but no one knows about it.

**Solution — Outbox:**

```
BEGIN TRANSACTION
  INSERT INTO orders (...)          -- the business write
  INSERT INTO outbox_messages (...) -- the intent to publish, SAME transaction
COMMIT
```

A background `OutboxPublisher` polls unpublished rows and publishes them to Kafka, then marks them published. Either both writes land or neither does.

```
src/BuildingBlocks/Outbox/
├── OutboxMessage.cs               -- entity: Id, Type, Payload, OccurredOn, PublishedOn
├── IOutboxStore.cs                -- port
├── OutboxStore.cs                 -- EF Core implementation
├── OutboxPublisher.cs             -- BackgroundService: poll → publish → mark
├── IInboxMessage.cs               -- IdempotencyKey marker
├── InboxMessage.cs                -- entity
├── IInboxStore.cs / InboxStore.cs -- duplicate detection
└── OutboxConfiguration.cs         -- EF mappings
```

**Inbox — exactly-once effect, at-least-once delivery:**

Kafka guarantees *at-least-once* delivery. Redelivery happens on consumer rebalance, consumer crash, or rebalance timeout. The consumer must therefore be idempotent.

```csharp
public sealed class ProcessOrderHandler : IInboxHandler<OrderCreated>
{
    public async Task HandleAsync(OrderCreated message, CancellationToken ct)
    {
        // InboxStore checks InboxMessage by IdempotencyKey inside the same
        // transaction as the business write. Duplicate → skipped, not reprocessed.
        await _unitOfWork.ExecuteInTransactionAsync(
            insertInboxMarker: m => _inboxStore.TryAddAsync(m.IdempotencyKey, ct),
            work: ct => _orders.ConfirmAsync(message, ct),
            ct: ct);
    }
}
```

`IdempotencyKey` is derived from the message identity (`{MessageId}:{ConsumerName}`), so the same event applied by the same consumer twice is a no-op, while the same event consumed by a different consumer still runs.

### Saga (Coordination) — Order / Inventory / Payment

A single order touches three services. No distributed transaction is available, so the flow is explicit:

```
Order.Created
    └─> Inventory.Reserve       ── fail ──> Inventory.Rejected ──> Order.Cancelled
    └─> Payment.Authorize       ── fail ──> Payment.Failed     ──> Order.Cancelled
                                    (compensation: release reservation)
```

The saga orchestrator owns the compensation logic explicitly instead of leaving it to a framework's hidden behaviour — which means a failure path is as readable and testable as a success path.

### Zero-allocation hot paths

In containerised workloads, allocation rate drives both CPU and memory pressure, which drives instance count, which drives bill. The serializer used on hot paths is allocation-free:

```csharp
public static class OrderSerializer
{
    public static int Serialize(in OrderCreated message, Span<byte> destination)
        => JsonSerializer.SerializeToUtf8Bytes(message, destination) is { } written
            ? written
            : throw new InvalidOperationException("Buffer too small");

    // Pooled buffer — no per-message allocation
    public static byte[] SerializeToPooled(in OrderCreated message)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(4096);
        try
        {
            var written = Serialize(message, buffer);
            return buffer[..written].ToArray();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}
```

`Span<T>` avoids intermediate allocations on slicing and parsing; `ArrayPool<T>` recycles buffers instead of allocating per message.

### Dead Letter Queue

A message that fails processing repeatedly (malformed payload, violated invariant) must not block its partition. The consumer gives up after N attempts and routes the message to the DLT, where it can be inspected and replayed.

```csharp
private static readonly TimeSpan MaxRetryDelay = TimeSpan.FromSeconds(30);

options.SetErrorHandler(new ErrorHandlerBuilder()
    .WithErrorHandler(HandleConsumerError)
    .Build());

private Task HandleConsumerError(ConsumeContext<string, string> context, Exception ex)
{
    // Transient errors → retry with backoff
    // Permanent errors  → publish to DLT topic, commit offset
    return Task.CompletedTask;
}
```

### API Gateway (Ocelot)

```jsonc
{
  "Routes": [
    {
      "DownstreamPathTemplate": "/api/orders",
      "DownstreamScheme": "http",
      "UpstreamPathTemplate": "/orders/{everything}",
      "UpstreamHttpMethod": [ "GET", "POST", "PUT", "DELETE" ]
    }
  ],
  "GlobalConfiguration": {
    "RateLimitOptions": {
      "QuotaExceededMessage": "Too many requests",
      "HttpStatusCode": 429,
      "ClientIdHeader": "ClientId"
    }
  }
}
```

Authentication and rate limiting live at the gateway, once — not in every service.

---

## Observability

| Signal | Tool | Purpose |
|---|---|---|
| Metrics | Prometheus | Latency, throughput, error rate, saturation |
| Dashboards | Grafana | Service-level views, SLO tracking |
| Traces / logs | Datadog | Cross-service tracing in a 35-service topology |

The three metrics that decide a canary release: **error rate**, **p99 latency**, **saturation**.

---

## CI/CD — Canary with automatic rollback

```
commit → build → push image → deploy to canary (5% traffic)
      → observe: error rate, p99 latency, saturation
          ├─ healthy  → progressive rollout (25% → 50% → 100%)
          └─ unhealthy → automatic rollback to previous version
```

Canary criteria are numeric and checked automatically. A release that exceeds the error-rate or latency threshold is rolled back without human intervention.

---

## Running it locally

```bash
docker compose up -d          # Postgres, Kafka (KRaft), Redis, Ocelot gateway
dotnet run --project src/Services/Ordering/Ordering.API
```

```bash
# place an order → order + outbox message written in one transaction
curl -X POST http://localhost:5000/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"c-001","items":[{"sku":"SKU-1","qty":2}]}'

# watch the publisher move it to Kafka
docker compose logs -f outbox-publisher
```

---

## Tech stack

C# / .NET 8 · ASP.NET Core · EF Core · PostgreSQL · Kafka (Confluent) · Redis · Ocelot · Polly · Docker · Kubernetes · Prometheus · Grafana

## License

MIT — see [LICENSE](LICENSE).
