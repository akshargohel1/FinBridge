namespace FinBridge.Contracts;

// Keep topic names in one shared place so producers and consumers stay aligned.
public static class KafkaTopics
{
    public const string InvoicesCreated = "finance.invoices.created";
    public const string InvoicesDeadLetter = "finance.invoices.dlq";
}
