using Confluent.Kafka;
using Dapper;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace FinBridge.Outbox;

public sealed class KafkaOutboxPublisher : BackgroundService
{
    private const string ClaimSql = """
        WITH pending AS (
            SELECT event_id
            FROM outbox_messages
            WHERE published_at IS NULL
              AND available_at <= NOW()
              AND (locked_until IS NULL OR locked_until < NOW())
            ORDER BY created_at, event_id
            LIMIT @BatchSize
            FOR UPDATE SKIP LOCKED
        )
        UPDATE outbox_messages AS outbox
        SET locked_until = NOW() + (@LeaseSeconds * INTERVAL '1 second'),
            attempt_count = attempt_count + 1
        FROM pending
        WHERE outbox.event_id = pending.event_id
        RETURNING
            outbox.event_id AS "EventId",
            outbox.topic AS "Topic",
            outbox.message_key AS "MessageKey",
            outbox.payload::text AS "Payload",
            outbox.attempt_count AS "AttemptCount"
        """;

    private readonly string _connectionString;
    private readonly ProducerConfig _producerConfig;
    private readonly ILogger<KafkaOutboxPublisher> _logger;
    private readonly TimeSpan _pollInterval;
    private readonly int _batchSize;
    private readonly int _leaseSeconds;
    private readonly int _maxRetrySeconds;

    public KafkaOutboxPublisher(
        IConfiguration configuration,
        ILogger<KafkaOutboxPublisher> logger)
    {
        _connectionString = configuration.GetConnectionString("LedgerDb")
            ?? throw new InvalidOperationException("ConnectionStrings:LedgerDb must be configured.");
        _producerConfig = new ProducerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"]
                ?? throw new InvalidOperationException("Kafka:BootstrapServers must be configured.")
        };
        _logger = logger;
        _pollInterval = TimeSpan.FromMilliseconds(GetPositiveInt(configuration, "Outbox:PollIntervalMilliseconds", 500));
        _batchSize = GetPositiveInt(configuration, "Outbox:BatchSize", 25);
        _leaseSeconds = GetPositiveInt(configuration, "Outbox:LeaseSeconds", 60);
        _maxRetrySeconds = GetPositiveInt(configuration, "Outbox:MaxRetrySeconds", 300);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var producer = new ProducerBuilder<string, string>(_producerConfig).Build();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var messages = await ClaimBatchAsync(stoppingToken);
                if (messages.Count == 0)
                {
                    await Task.Delay(_pollInterval, stoppingToken);
                    continue;
                }

                foreach (var message in messages)
                {
                    try
                    {
                        await producer.ProduceAsync(
                            message.Topic,
                            new Message<string, string>
                            {
                                Key = message.MessageKey,
                                Value = message.Payload
                            },
                            stoppingToken);
                    }
                    catch (KafkaException exception) when (!stoppingToken.IsCancellationRequested)
                    {
                        var retryDelay = GetRetryDelay(message.AttemptCount);
                        await ScheduleRetryAsync(message.EventId, retryDelay, exception.Message, stoppingToken);
                        _logger.LogError(
                            exception,
                            "Failed to publish outbox event {EventId}; retrying in {RetryDelay}.",
                            message.EventId,
                            retryDelay);
                        continue;
                    }

                    await MarkPublishedAsync(message.EventId, stoppingToken);
                    _logger.LogInformation("Published outbox event {EventId} to {Topic}.", message.EventId, message.Topic);
                }
            }
            catch (NpgsqlException exception)
            {
                _logger.LogError(exception, "Outbox database operation failed; retrying after {PollInterval}.", _pollInterval);
                await Task.Delay(_pollInterval, stoppingToken);
            }
        }
    }

    private async Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        var messages = (await connection.QueryAsync<OutboxMessage>(
            new CommandDefinition(
                ClaimSql,
                new { BatchSize = _batchSize, LeaseSeconds = _leaseSeconds },
                transaction,
                cancellationToken: cancellationToken))).AsList();

        await transaction.CommitAsync(cancellationToken);
        return messages;
    }

    private async Task MarkPublishedAsync(Guid eventId, CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);
        await connection.ExecuteAsync(
            new CommandDefinition(
                """
                UPDATE outbox_messages
                SET published_at = NOW(), locked_until = NULL, last_error = NULL
                WHERE event_id = @EventId AND published_at IS NULL
                """,
                new { EventId = eventId },
                cancellationToken: cancellationToken));
    }

    private async Task ScheduleRetryAsync(
        Guid eventId,
        TimeSpan retryDelay,
        string error,
        CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);
        await connection.ExecuteAsync(
            new CommandDefinition(
                """
                UPDATE outbox_messages
                SET available_at = NOW() + (@DelaySeconds * INTERVAL '1 second'),
                    locked_until = NULL,
                    last_error = @Error
                WHERE event_id = @EventId AND published_at IS NULL
                """,
                new
                {
                    EventId = eventId,
                    DelaySeconds = retryDelay.TotalSeconds,
                    Error = error
                },
                cancellationToken: cancellationToken));
    }

    private TimeSpan GetRetryDelay(int attemptCount)
    {
        var exponent = Math.Min(Math.Max(attemptCount - 1, 0), 20);
        var seconds = Math.Min(_maxRetrySeconds, Math.Pow(2, exponent) + Random.Shared.NextDouble());
        return TimeSpan.FromSeconds(seconds);
    }

    private static int GetPositiveInt(IConfiguration configuration, string key, int defaultValue)
    {
        var value = configuration[key];
        if (value is null)
        {
            return defaultValue;
        }

        if (!int.TryParse(value, out var parsedValue) || parsedValue <= 0)
        {
            throw new InvalidOperationException($"Configuration value '{key}' must be a positive integer.");
        }

        return parsedValue;
    }

    private sealed class OutboxMessage
    {
        public Guid EventId { get; set; }

        public string Topic { get; set; } = string.Empty;

        public string MessageKey { get; set; } = string.Empty;

        public string Payload { get; set; } = string.Empty;

        public int AttemptCount { get; set; }
    }
}
