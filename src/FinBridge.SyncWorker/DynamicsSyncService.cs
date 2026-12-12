using FinBridge.Contracts;

namespace FinBridge.SyncWorker;

// Contains the demo validation and the simulated external Dynamics synchronization call.
public sealed class DynamicsSyncService
{
    // Stand-in for customer master data in Microsoft Dynamics.
    private static readonly HashSet<string> ValidCustomers = ["CUST-DE-1001", "CUST-DE-1002", "CUST-SE-2001"];

    // Throws categorized errors for invalid invoices; a real implementation would call Dynamics here.
    public Task SyncToMicrosoftDynamicsAsync(InvoiceCreatedEvent evt, CancellationToken ct)
    {
        // Reject invalid financial values before making an external-system call.
        if (evt.Amount <= 0)
        {
            throw new InvalidOperationException($"ValidationFailure: Invoice {evt.InvoiceNumber} has non-positive amount ({evt.Amount}).");
        }

        // Reject invoices whose customer cannot be mapped to Dynamics master data.
        if (!ValidCustomers.Contains(evt.CustomerCode))
        {
            throw new InvalidOperationException($"MappingFailure: CustomerCode '{evt.CustomerCode}' does not exist in Microsoft Dynamics master data.");
        }

        // Simulate network latency and preserve cancellation behavior.
        return Task.Delay(50, ct);
    }
}
