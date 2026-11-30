// Kafka consumer: manual offset commit, exponential backoff, dead letter routing.

using Confluent.Kafka;
using BuildingBlocks;

namespace BuildingBlocks;

public sealed class KafkaConsumer<T>(
    IConsumerConfig config,
    IServiceScopeFactory scopeFactory,
    ILogger<KafkaConsumer<T>> logger) : BackgroundService where T : class
{
    private const int MaxAttempts = 5;
    private static readonly TimeSpan MaxDelay = TimeSpan.FromSeconds(30);

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var cfg = new ConsumerConfig
        {
            BootstrapServers = config.BootstrapServers,
            GroupId = config.GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,   // commit only after a successful handler
            EnableAutoOffsetStore = false,
            SessionTimeoutMs = 45_000
        };

        using var consumer = new ConsumerBuilder<string, string>(cfg)
            .SetErrorHandler((_, e) => logger.LogError("Kafka error: {Reason}", e.Reason))
            .Build();

        consumer.Subscribe(config.Topic);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, string>? result;
                try { result = consumer.Consume(ct); }
                catch (ConsumeException ex)
                {
                    logger.LogError(ex, "Consume failed: {Reason}", ex.Error.Reason);
                    await Task.Delay(MaxDelay, ct);
                    continue;
                }

                if (result is null) continue;

                var ok = await HandleAsync(result, ct);
                consumer.Commit(result);   // handler succeeded, or message already in DLT
            }
        }
        finally { consumer.Close(); }
    }

    private async Task<bool> HandleAsync(ConsumeResult<string, string> result, CancellationToken ct)
    {
        var delay = TimeSpan.FromSeconds(1);

        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            try
            {
                using var scope = scopeFactory.CreateScope();
                var handler = scope.ServiceProvider.GetRequiredService<IMessageHandler<T>>();
                var ctx = new MessageContext(
                    result.Message.Key ?? Guid.NewGuid().ToString(),
                    result.Topic,
                    result.Message.Timestamp.UtcDateTime,
                    attempt);

                await handler.HandleAsync(result.Message.Value, ctx, ct);
                return true;
            }
            catch (Exception ex)
            {
                logger.LogError(ex,
                    "Handler failed at {Topic}[{P}]@{O} (attempt {A}/{Max})",
                    result.Topic, result.Partition.Value, result.Offset.Value, attempt, MaxAttempts);

                if (attempt == MaxAttempts)
                {
                    using var scope = scopeFactory.CreateScope();
                    await scope.ServiceProvider.GetRequiredService<IMessagePublisher>()
                        .PublishToDeadLetterAsync(
                            typeof(T).Name, result.Message.Value,
                            result.Message.Key ?? "", ex.Message, ct);
                    return false;
                }

                await Task.Delay(delay, ct);
                delay = TimeSpan.FromMilliseconds(
                    Math.Min(delay.TotalMilliseconds * 2, MaxDelay.TotalMilliseconds));
            }
        }

        return false;
    }
}

public interface IConsumerConfig
{
    string BootstrapServers { get; }
    string GroupId { get; }
    string Topic { get; }
}
