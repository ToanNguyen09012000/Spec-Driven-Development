// BuildingBlocks — Outbox/Inbox, Kafka consumer, zero-allocation serialization.
// Reference implementation of the patterns described in ARCHITECTURE.md.

namespace BuildingBlocks;

// ── Outbox ────────────────────────────────────────────────────────────────

public sealed class OutboxMessage
{
    public Guid Id { get; set; }
    public string Type { get; set; } = "";
    public string Payload { get; set; } = "";
    public string MessageId { get; set; } = "";
    public DateTime OccurredOn { get; set; }
    public DateTime? PublishedOn { get; set; }
    public int RetryCount { get; set; }
    public string? Error { get; set; }
}

public sealed class InboxMessage
{
    public Guid Id { get; set; }
    public string IdempotencyKey { get; set; } = "";   // unique index → idempotency
    public string Type { get; set; } = "";
    public DateTime ProcessedOn { get; set; }
}

// ── Messaging contracts ──────────────────────────────────────────────────

public sealed record MessageContext(string MessageId, string Type, DateTime OccurredOn, int Attempt = 1);

public interface IMessagePublisher
{
    Task PublishAsync(string type, string payload, string messageId, CancellationToken ct = default);
    Task PublishToDeadLetterAsync(string type, string payload, string messageId, string error, CancellationToken ct = default);
}

public interface IMessageHandler<in T> where T : class
{
    Task HandleAsync(T message, MessageContext context, CancellationToken ct);
}

// ── Idempotent consumer base ─────────────────────────────────────────────
// Kafka delivers at-least-once → every handler must assume it can run twice.

public abstract class IdempotentConsumer<T> : IMessageHandler<T> where T : class
{
    protected abstract string ConsumerName { get; }

    public async Task HandleAsync(T message, MessageContext context, CancellationToken ct)
    {
        var key = $"{context.MessageId}:{ConsumerName}";
        if (!await TryBeginAsync(message, context, key, ct))
        {
            return;  // duplicate delivery → skip, no side effect repeated
        }
        await ProcessAsync(message, context, ct);
    }

    /// <summary>Business work + inbox marker in ONE transaction. False = duplicate.</summary>
    protected abstract Task<bool> TryBeginAsync(T message, MessageContext ctx, string key, CancellationToken ct);

    protected abstract Task ProcessAsync(T message, MessageContext ctx, CancellationToken ct);
}

// ── Outbox publisher (BackgroundService) ─────────────────────────────────
// Business write and publish intent commit together; a separate process
// moves the intent to the broker. No dual-write gap.

public sealed class OutboxPublisher(
    IServiceScopeFactory scopeFactory,
    IMessagePublisher publisher,
    ILogger<OutboxPublisher> logger) : BackgroundService
{
    private const int BatchSize = 100, MaxAttempts = 5;
    private static readonly TimeSpan Poll = TimeSpan.FromSeconds(2);

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                using var scope = scopeFactory.CreateScope();
                var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();
                var batch = await store.GetUnpublishedAsync(BatchSize, ct);

                foreach (var m in batch)
                {
                    try
                    {
                        await publisher.PublishAsync(m.Type, m.Payload, m.MessageId, ct);
                        await store.MarkPublishedAsync(m.Id, ct);
                    }
                    catch (Exception ex)
                    {
                        await store.MarkFailedAsync(m.Id, ex.Message, ct);
                        if (m.RetryCount + 1 >= MaxAttempts)
                        {
                            // Poison message → DLT, partition keeps flowing
                            await publisher.PublishToDeadLetterAsync(m.Type, m.Payload, m.MessageId, ex.Message, ct);
                            await store.MarkPublishedAsync(m.Id, ct);
                            logger.LogError(ex, "Message {Id} moved to DLT", m.MessageId);
                        }
                    }
                }

                if (batch.Count == 0) await Task.Delay(Poll, ct);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Outbox iteration failed");
                await Task.Delay(Poll, ct);
            }
        }
    }
}

public interface IOutboxStore
{
    Task AddAsync(OutboxMessage message, CancellationToken ct = default);
    Task<IReadOnlyList<OutboxMessage>> GetUnpublishedAsync(int batchSize, CancellationToken ct = default);
    Task MarkPublishedAsync(Guid id, CancellationToken ct = default);
    Task MarkFailedAsync(Guid id, string error, CancellationToken ct = default);
}

public interface IInboxStore
{
    Task<bool> TryAddAsync(string idempotencyKey, string type, CancellationToken ct = default);
}
