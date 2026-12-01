namespace FinBridge.Contracts;

// Shared message contract sent from the ERP simulator through Kafka to the sync worker.
public sealed record InvoiceCreatedEvent(
    Guid EventId,
    string InvoiceNumber,
    string CustomerCode,
    decimal Amount,
    string Currency,
    DateTimeOffset OccurredAt
);

// Adds failure details around the original event for publication to the dead-letter topic.
public sealed record DeadLetterEnvelope(
    InvoiceCreatedEvent OriginalEvent,
    string ErrorCategory,
    string ErrorMessage,
    DateTimeOffset FailedAt
);

// API shape returned by MCP tools when a financial sync needs investigation.
public sealed record SyncDiscrepancyDto(
    int Id,
    Guid EventId,
    string InvoiceNumber,
    string CustomerCode,
    decimal Amount,
    string Currency,
    string ErrorCategory,
    string ErrorMessage,
    bool Resolved,
    DateTimeOffset CreatedAt
);

// Aggregate pipeline metrics returned to reconciliation clients.
public sealed record LedgerSummaryDto(
    int TotalSyncedCount,
    decimal TotalSyncedAmountEur,
    int UnresolvedDiscrepancyCount,
    DateTimeOffset? LastSyncedAt
);
