# Architecture Decision Records

Short version of the decisions that matter, and why. Each ADR answers one question: *why this and not the obvious alternative?*

---

## ADR-001 — Transactional Outbox over direct publish

**Context.** A service must write to its database and publish a domain event to Kafka. These are two separate systems.

**Decision.** Write the business record and an `outbox_messages` row in one database transaction. A background publisher polls, publishes, then marks the row published.

**Alternatives rejected.**

| Option | Why rejected |
|---|---|
| Write DB, then publish | Dual-write problem. Crash between the two writes leaves the database and the broker inconsistent — the order exists, no event was emitted, downstream never learns about it. |
| Publish, then write DB | Same problem, inverted. Broker has an event for something that was rolled back. |
| Kafka as the source of truth, no DB | Loses relational querying and transactional guarantees across aggregates. |
| XA / two-phase commit | Kafka does not support it. Even where available, throughput cost and operational complexity are not justified. |

**Consequence.** At-least-once delivery to the broker; the database is the single source of truth. Combined with ADR-002, the overall effect is exactly-once *processing*.

---

## ADR-002 — Idempotent consumers via Inbox table

**Context.** Kafka delivers at-least-once. Redelivery happens on consumer rebalance, consumer crash, and rebalance timeout.

**Decision.** Every consumer writes an `inbox_messages` row keyed by `{MessageId}:{ConsumerName}` in the same transaction as its business write. A duplicate key means skip.

**Alternatives rejected.**

| Option | Why rejected |
|---|---|
| Rely on Kafka exactly-once semantics | Kafka EOS is scoped to Kafka reads/writes, not to side effects on Postgres, Redis or an external API. It does not make a database write idempotent. |
| Deduplicate in application memory | Lost on restart and not shared across instances. |
| Tolerate duplicate side effects | Sending an email or charging a card twice is not tolerable. |

**Consequence.** Consumers must be re-runnable. This is a deliberate constraint — it forces business logic to be safe to replay, which is what makes replay and reprocessing possible at all.

---

## ADR-003 — Saga (Coordination) over Saga (Choreography)

**Context.** One order touches Order, Inventory and Notification. No distributed transaction is available across them.

**Decision.** An explicit orchestrator drives the flow and owns the compensation logic.

**Alternatives rejected.**

| Option | Why rejected |
|---|---|
| Choreography (event-only) | Each service reacts to events. Simple for 2 services; at 35 services the resulting event graph becomes hard to reason about and failure paths become invisible. |
| Distributed transaction (XA) | Not supported by the broker or by most of the databases in use. |
| Let the caller retry | Turns a business failure into an operational burden on the caller, with no compensation path. |

**Consequence.** The orchestration logic is code we own, testable and reviewable. The trade-off is that the orchestrator becomes a component that needs care.

---

## ADR-004 — Centralized authentication at the Ocelot gateway

**Context.** Authentication, rate limiting and routing were implemented per service, duplicated across 30+ services and drifting.

**Decision.** All three live at the gateway. Services trust the gateway's identity header and do not re-validate tokens.

**Alternatives rejected.**

| Option | Why rejected |
|---|---|
| Keep auth in each service | Duplication, drift, and 30+ places to fix a vulnerability. |
| API gateway without auth | Gateway still needs to terminate and validate auth. |

**Consequence.** The gateway becomes a critical dependency and needs its own availability and security posture. In exchange, adding a service costs almost nothing at the edge.

---

## ADR-005 — Zero-allocation in hot paths

**Context.** Container CPU and memory limits are billed directly. Allocation rate drives GC pressure, which drives CPU, which drives instance count, which drives the bill.

**Decision.** `Span<T>` for slicing and parsing, `ArrayPool<T>` for buffers, allocation-free serialization on hot paths.

**Alternatives rejected.**

| Option | Why rejected |
|---|---|
| Accept allocations, scale out | Works, and costs more for every request. |
| `GC.TryStartNoGCRegion` | Reduces pauses but does not reduce allocation volume or the underlying cost. |

**Consequence.** Measurable reduction in container resource usage — around 30% on the workloads where this was applied. Requires discipline at every call site, which is why it is a code-review standard rather than a one-off optimisation.

---

## ADR-006 — Canary deployment with numeric rollback criteria

**Context.** A bad release reached all users before anyone noticed.

**Decision.** Deploy to 5% of traffic, then observe error rate, p99 latency and saturation against numeric thresholds. Healthy → progressive rollout (25% → 50% → 100%). Unhealthy → automatic rollback.

**Alternatives rejected.**

| Option | Why rejected |
|---|---|
| Blue/green with manual switch | Requires a human to notice and act — detection is the bottleneck. |
| Full rollout + monitoring | Same detection problem, worse blast radius. |

**Consequence.** A bad release affects a small slice instead of everyone. Requires the observability stack to be trustworthy, which is why metrics are treated as release criteria and not just dashboards.

---

## ADR-007 — Shared component libraries over copy-paste

**Context.** Cross-cutting concerns — auth middleware, logging, error handling, Kafka wiring, base entities — were copied between services and then diverged.

**Decision.** Extract into shared libraries referenced by every service, versioned independently.

**Alternatives rejected.**

| Option | Why rejected |
|---|---|
| Keep copy-pasting | Divergence is guaranteed; fixes must be applied N times and N is forgotten. |
| A single shared monolith project | Couples all services' release cycles together. |

**Consequence.** One fix lands everywhere. This is a large part of the 40% reduction in feature development time — new services start from working foundations rather than an empty project.
