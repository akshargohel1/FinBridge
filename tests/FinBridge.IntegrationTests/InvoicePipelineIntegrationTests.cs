using System.Diagnostics;
using System.Text.Json;
using Confluent.Kafka;
using FinBridge.Contracts;
using FinBridge.McpServer;
using FinBridge.Outbox;
using FinBridge.SyncWorker;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;
using Xunit;

namespace FinBridge.IntegrationTests;

public sealed class InvoicePipelineIntegrationTests : IAsyncLifetime
{
    // Use real disposable Kafka and PostgreSQL services to exercise the cross-component workflow.
    private readonly KafkaContainer _kafka = new KafkaBuilder("apache/kafka:3.9.0").Build();
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine")
        .WithDatabase("finbridge_test")
        .WithUsername("finbridge")
        .WithPassword("integration-test-password")
        .Build();

    private IHost? _workerHost;
    private IConfiguration _configuration = null!;

    // Start infrastructure, initialize the schema, and run both background worker services.
    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        await _kafka.StartAsync();

        var connectionString = _postgres.GetConnectionString();
        var initScript = await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "init.sql"));
        await _postgres.ExecScriptAsync(initScript);

        var settings = new Dictionary<string, string?>
        {
            ["Kafka:BootstrapServers"] = _kafka.GetBootstrapAddress(),
            ["Kafka:GroupId"] = $"finbridge-integration-{Guid.NewGuid():N}",
            ["ConnectionStrings:LedgerDb"] = connectionString
        };

        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.AddInMemoryCollection(settings);
        builder.Services.AddSingleton<DynamicsSyncService>();
        builder.Services.AddHostedService<InvoiceConsumerWorker>();
        builder.Services.AddHostedService<KafkaOutboxPublisher>();

        _configuration = builder.Configuration;
        _workerHost = builder.Build();
        await _workerHost.StartAsync();
    }

    // Stop the worker before disposing its broker and database dependencies.
    public async Task DisposeAsync()
    {
        if (_workerHost is not null)
        {
            await _workerHost.StopAsync();
            _workerHost.Dispose();
        }

        await _kafka.DisposeAsync();
        await _postgres.DisposeAsync();
    }

    // Verify duplicate handling, successful sync, DLQ routing, MCP reads, authorization, and auditing.
    [Fact]
    [Trait("Category", "Integration")]
    public async Task WorkerAndMcpTools_HandleInvoiceOutcomesAndAuditQueries()
    {
        var duplicateEventId = Guid.NewGuid();
        var events = new[]
        {
            CreateInvoice(duplicateEventId, "INV-VALID", "CUST-DE-1001", 125m),
            CreateInvoice(duplicateEventId, "INV-VALID", "CUST-DE-1001", 125m),
            CreateInvoice(Guid.NewGuid(), "INV-NEGATIVE", "CUST-DE-1001", -10m),
            CreateInvoice(Guid.NewGuid(), "INV-UNKNOWN", "CUST-UNKNOWN", 50m)
        };

        await PublishAsync(events);
        await WaitForPipelineAsync(expectedProcessed: 1, expectedDiscrepancies: 2);

        var deadLetters = await ReadDeadLettersAsync(expectedCount: 2);
        Assert.Equal(
            new[] { "MappingFailure", "ValidationFailure" },
            deadLetters.Select(message => message.ErrorCategory).OrderBy(category => category).ToArray());

        var accessor = new HttpContextAccessor { HttpContext = new DefaultHttpContext() };
        accessor.HttpContext.Request.Headers["X-Demo-User"] = "integration-test-user";
        accessor.HttpContext.Request.Headers["X-Demo-Role"] = "FinanceAuditor";

        var auditLogger = new AuditLogger(_configuration);
        var tools = new FinanceReconciliationTools(_configuration, new UserContext(accessor), auditLogger);

        var summary = await tools.GetPipelineHealthSummaryAsync(CancellationToken.None);
        Assert.Equal(1, summary.TotalSyncedCount);
        Assert.Equal(125m, summary.TotalSyncedAmountEur);
        Assert.Equal(2, summary.UnresolvedDiscrepancyCount);
        Assert.NotNull(summary.LastSyncedAt);

        var validationDiscrepancies = await tools.GetUnresolvedDiscrepanciesAsync(
            "ValidationFailure",
            CancellationToken.None);
        Assert.Single(validationDiscrepancies);
        Assert.Equal("INV-NEGATIVE", validationDiscrepancies[0].InvoiceNumber);

        accessor.HttpContext.Request.Headers["X-Demo-Role"] = "FinanceOperator";
        var unauthorized = new FinanceReconciliationTools(
            _configuration,
            new UserContext(accessor),
            auditLogger);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(
            () => unauthorized.GetPipelineHealthSummaryAsync(CancellationToken.None));

        Assert.Equal(2, await GetAuditLogCountAsync());
    }

    // Verify atomic enqueueing, duplicate suppression, relay publication, and transaction rollback.
    [Fact]
    [Trait("Category", "Integration")]
    public async Task OutboxWriter_StoresInvoiceAndPublishesEvent_AndRollsBackOnOutboxFailure()
    {
        var writer = new InvoiceOutboxWriter(_configuration.GetConnectionString("LedgerDb")!);
        var invoiceEvent = CreateInvoice(
            Guid.NewGuid(),
            "INV-OUTBOX",
            "CUST-DE-1001",
            275m);

        Assert.True(await writer.EnqueueAsync(invoiceEvent, CancellationToken.None));
        Assert.False(await writer.EnqueueAsync(invoiceEvent, CancellationToken.None));

        await WaitForOutboxAndProcessingAsync(invoiceEvent.EventId);
        var publishedEvent = await ReadPublishedInvoiceEventAsync(invoiceEvent.EventId);
        Assert.Equal(invoiceEvent, publishedEvent);

        await using var connection = new NpgsqlConnection(_postgres.GetConnectionString());
        await connection.OpenAsync();
        await using (var addConstraint = new NpgsqlCommand(
            """
            ALTER TABLE outbox_messages
            ADD CONSTRAINT reject_outbox_test_message
            CHECK (message_key <> 'INV-ROLLBACK')
            """,
            connection))
        {
            await addConstraint.ExecuteNonQueryAsync();
        }

        var rejectedEvent = CreateInvoice(
            Guid.NewGuid(),
            "INV-ROLLBACK",
            "CUST-DE-1001",
            125m);

        await Assert.ThrowsAsync<PostgresException>(
            () => writer.EnqueueAsync(rejectedEvent, CancellationToken.None));

        await using var verifyRollback = new NpgsqlCommand(
            """
            SELECT
                (SELECT COUNT(*) FROM source_invoices WHERE event_id = @EventId),
                (SELECT COUNT(*) FROM outbox_messages WHERE event_id = @EventId)
            """,
            connection);
        verifyRollback.Parameters.AddWithValue("EventId", rejectedEvent.EventId);
        await using var reader = await verifyRollback.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        Assert.Equal(0, reader.GetInt64(0));
        Assert.Equal(0, reader.GetInt64(1));
    }

    // Publish test events directly to Kafka to isolate consumer and MCP behavior from the outbox test.
    private async Task PublishAsync(IEnumerable<InvoiceCreatedEvent> events)
    {
        var producerConfig = new ProducerConfig { BootstrapServers = _kafka.GetBootstrapAddress() };
        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

        foreach (var invoice in events)
        {
            await producer.ProduceAsync(
                KafkaTopics.InvoicesCreated,
                new Message<string, string>
                {
                    Key = "pipeline-integration",
                    Value = JsonSerializer.Serialize(invoice)
                });
        }

        producer.Flush(TimeSpan.FromSeconds(10));
    }

    // Poll the ledger until processing reaches the expected outcome or the test times out.
    private async Task WaitForPipelineAsync(int expectedProcessed, int expectedDiscrepancies)
    {
        var timeout = Stopwatch.StartNew();
        while (timeout.Elapsed < TimeSpan.FromSeconds(30))
        {
            await using var connection = new NpgsqlConnection(_postgres.GetConnectionString());
            await connection.OpenAsync();

            await using var command = connection.CreateCommand();
            command.CommandText = """
                SELECT
                    (SELECT COUNT(*) FROM processed_events),
                    (SELECT COUNT(*) FROM sync_discrepancies)
                """;

            await using var reader = await command.ExecuteReaderAsync();
            if (await reader.ReadAsync()
                && reader.GetInt64(0) == expectedProcessed
                && reader.GetInt64(1) == expectedDiscrepancies)
            {
                return;
            }

            await Task.Delay(100);
        }

        throw new TimeoutException(
            $"The worker did not record {expectedProcessed} processed invoice(s) and "
            + $"{expectedDiscrepancies} discrepancy record(s) within 30 seconds.");
    }

    // Wait until the outbox row is marked published and the consumer records the same event.
    private async Task WaitForOutboxAndProcessingAsync(Guid eventId)
    {
        var timeout = Stopwatch.StartNew();
        while (timeout.Elapsed < TimeSpan.FromSeconds(30))
        {
            await using var connection = new NpgsqlConnection(_postgres.GetConnectionString());
            await connection.OpenAsync();

            await using var publishedCommand = connection.CreateCommand();
            publishedCommand.CommandText = """
                SELECT EXISTS(
                    SELECT 1 FROM outbox_messages
                    WHERE event_id = @EventId AND published_at IS NOT NULL)
                """;
            publishedCommand.Parameters.AddWithValue("EventId", eventId);
            var isPublished = Convert.ToBoolean(await publishedCommand.ExecuteScalarAsync());

            await using var processedCommand = connection.CreateCommand();
            processedCommand.CommandText = "SELECT EXISTS(SELECT 1 FROM processed_events WHERE event_id = @EventId)";
            processedCommand.Parameters.AddWithValue("EventId", eventId);
            var isProcessed = Convert.ToBoolean(await processedCommand.ExecuteScalarAsync());
            if (isPublished && isProcessed)
            {
                return;
            }

            await Task.Delay(100);
        }

        throw new TimeoutException($"Outbox event {eventId} was not published and processed within 30 seconds.");
    }

    // Read Kafka from the beginning and return the event matching the requested ID.
    private async Task<InvoiceCreatedEvent> ReadPublishedInvoiceEventAsync(Guid eventId)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = _kafka.GetBootstrapAddress(),
            GroupId = $"finbridge-outbox-test-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe(KafkaTopics.InvoicesCreated);

        var timeout = Stopwatch.StartNew();
        while (timeout.Elapsed < TimeSpan.FromSeconds(30))
        {
            var result = consumer.Consume(TimeSpan.FromMilliseconds(250));
            if (result is not null)
            {
                var invoiceEvent = JsonSerializer.Deserialize<InvoiceCreatedEvent>(result.Message.Value);
                if (invoiceEvent?.EventId == eventId)
                {
                    return invoiceEvent;
                }
            }

            await Task.Delay(25);
        }

        throw new TimeoutException($"Outbox event {eventId} was not found on Kafka.");
    }

    // Collect the expected dead-letter envelopes so their categories can be asserted.
    private async Task<IReadOnlyList<DeadLetterEnvelope>> ReadDeadLettersAsync(int expectedCount)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = _kafka.GetBootstrapAddress(),
            GroupId = $"finbridge-dlq-test-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe(KafkaTopics.InvoicesDeadLetter);

        var messages = new List<DeadLetterEnvelope>();
        var timeout = Stopwatch.StartNew();
        while (messages.Count < expectedCount && timeout.Elapsed < TimeSpan.FromSeconds(30))
        {
            var result = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (result is not null)
            {
                var envelope = JsonSerializer.Deserialize<DeadLetterEnvelope>(result.Message.Value);
                if (envelope is not null)
                {
                    messages.Add(envelope);
                }
            }
        }

        Assert.Equal(expectedCount, messages.Count);
        return messages;
    }

    // Check that authorized MCP calls were persisted in the audit table.
    private async Task<int> GetAuditLogCountAsync()
    {
        await using var connection = new NpgsqlConnection(_postgres.GetConnectionString());
        await connection.OpenAsync();

        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT COUNT(*) FROM mcp_audit_logs";
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    // Build deterministic test data while giving each independent event a unique ID.
    private static InvoiceCreatedEvent CreateInvoice(
        Guid eventId,
        string invoiceNumber,
        string customerCode,
        decimal amount)
    {
        return new InvoiceCreatedEvent(
            eventId,
            invoiceNumber,
            customerCode,
            amount,
            "EUR",
            DateTimeOffset.UtcNow);
    }
}
