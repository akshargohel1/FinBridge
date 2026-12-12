using FinBridge.Contracts;
using FinBridge.SyncWorker;
using Xunit;

namespace FinBridge.UnitTests;

public sealed class DynamicsSyncServiceTests
{
    private readonly DynamicsSyncService _service = new();

    // A supported customer and positive amount should pass validation.
    [Fact]
    public async Task SyncToMicrosoftDynamicsAsync_AcceptsPositiveInvoiceForKnownCustomer()
    {
        var invoice = CreateInvoice(amount: 125m, customerCode: "CUST-DE-1001");

        await _service.SyncToMicrosoftDynamicsAsync(invoice, CancellationToken.None);
    }

    // Both zero and negative invoice amounts must be classified as validation failures.
    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public async Task SyncToMicrosoftDynamicsAsync_RejectsNonPositiveAmount(decimal amount)
    {
        var invoice = CreateInvoice(amount, customerCode: "CUST-DE-1001");

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => _service.SyncToMicrosoftDynamicsAsync(invoice, CancellationToken.None));

        Assert.StartsWith("ValidationFailure:", exception.Message);
    }

    // A customer absent from the demo master-data set must be classified as a mapping failure.
    [Fact]
    public async Task SyncToMicrosoftDynamicsAsync_RejectsUnknownCustomer()
    {
        var invoice = CreateInvoice(amount: 125m, customerCode: "CUST-UNKNOWN");

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => _service.SyncToMicrosoftDynamicsAsync(invoice, CancellationToken.None));

        Assert.StartsWith("MappingFailure:", exception.Message);
    }

    // Keep individual tests concise by constructing a complete shared invoice contract here.
    private static InvoiceCreatedEvent CreateInvoice(decimal amount, string customerCode)
    {
        return new InvoiceCreatedEvent(
            Guid.NewGuid(),
            "INV-TEST-001",
            customerCode,
            amount,
            "EUR",
            DateTimeOffset.UtcNow);
    }
}
