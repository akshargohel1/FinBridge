using FinBridge.Outbox;
using FinBridge.SyncWorker;

// Configure one host to run both the Kafka consumer and the transactional-outbox relay.
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddSingleton<DynamicsSyncService>();
builder.Services.AddHostedService<InvoiceConsumerWorker>();
builder.Services.AddHostedService<KafkaOutboxPublisher>();

var host = builder.Build();
// Run until the host receives a shutdown signal.
host.Run();
