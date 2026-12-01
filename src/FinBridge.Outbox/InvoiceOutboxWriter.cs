using System.Text.Json;
using Dapper;
using FinBridge.Contracts;
using Npgsql;

namespace FinBridge.Outbox;

// Persists the source invoice and its pending Kafka message as one database operation.
public sealed class InvoiceOutboxWriter(string connectionString)
{
    // Returns false when this event ID already exists; otherwise atomically saves both records.
    public async Task<bool> EnqueueAsync(InvoiceCreatedEvent invoiceEvent, CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        // The event ID is the idempotency key for simulator submissions.
        var insertedEventId = await connection.ExecuteScalarAsync<Guid?>(
            new CommandDefinition(
                """
                INSERT INTO source_invoices (
                    event_id, invoice_number, customer_code, amount, currency, occurred_at)
                VALUES (
                    @EventId, @InvoiceNumber, @CustomerCode, @Amount, @Currency, @OccurredAt)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                invoiceEvent,
                transaction,
                cancellationToken: cancellationToken));

        if (insertedEventId is null)
        {
            // A duplicate source event must not create another outbox message.
            await transaction.CommitAsync(cancellationToken);
            return false;
        }

        // Store the serialized event in the same transaction as the source invoice.
        await connection.ExecuteAsync(
            new CommandDefinition(
                """
                INSERT INTO outbox_messages (event_id, topic, message_key, payload)
                VALUES (@EventId, @Topic, @MessageKey, CAST(@Payload AS jsonb))
                """,
                new
                {
                    invoiceEvent.EventId,
                    Topic = KafkaTopics.InvoicesCreated,
                    MessageKey = invoiceEvent.InvoiceNumber,
                    Payload = JsonSerializer.Serialize(invoiceEvent)
                },
                transaction,
                cancellationToken: cancellationToken));

        // Only expose the invoice and its publish intent after both inserts succeed.
        await transaction.CommitAsync(cancellationToken);
        return true;
    }
}
