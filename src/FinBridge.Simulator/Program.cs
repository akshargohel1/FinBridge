using FinBridge.Contracts;
using FinBridge.Outbox;

// The simulator requires an explicit database connection; it does not publish directly to Kafka.
var connectionString = Environment.GetEnvironmentVariable("ConnectionStrings__LedgerDb")
    ?? throw new InvalidOperationException("Set ConnectionStrings__LedgerDb before running the simulator.");
var outboxWriter = new InvoiceOutboxWriter(connectionString);

// Reuse one ID below to demonstrate database-backed duplicate suppression.
var duplicateEventId = Guid.NewGuid();

// Include valid and invalid samples so the consumer's success and failure routes are visible.
var sampleEvents = new List<InvoiceCreatedEvent>
{
    new(duplicateEventId, "INV-2026-001", "CUST-DE-1001", 4250.00m, "EUR", DateTimeOffset.UtcNow),
    new(Guid.NewGuid(),   "INV-2026-002", "CUST-DE-1002", 1890.50m, "EUR", DateTimeOffset.UtcNow),
    new(duplicateEventId, "INV-2026-001", "CUST-DE-1001", 4250.00m, "EUR", DateTimeOffset.UtcNow),
    new(Guid.NewGuid(),   "INV-2026-003", "CUST-SE-2001", -150.00m, "EUR", DateTimeOffset.UtcNow),
    new(Guid.NewGuid(),   "INV-2026-004", "CUST-UNKNOWN-99", 7400.00m, "EUR", DateTimeOffset.UtcNow)
};

Console.WriteLine("Saving 5 sample invoices and enqueueing events transactionally...\n");

// Each call commits a source invoice and its outbox message together.
foreach (var evt in sampleEvents)
{
    var enqueued = await outboxWriter.EnqueueAsync(evt, CancellationToken.None);
    var outcome = enqueued ? "Queued" : "Skipped duplicate";
    Console.WriteLine($" -> {outcome}: {evt.InvoiceNumber} | Customer: {evt.CustomerCode} | Amount: {evt.Amount} {evt.Currency} | EventId: {evt.EventId}");
}

Console.WriteLine("\nDone! The SyncWorker outbox relay will publish queued events to Kafka.");
