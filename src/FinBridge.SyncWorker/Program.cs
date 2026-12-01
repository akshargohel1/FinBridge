using FinBridge.Outbox;
using FinBridge.SyncWorker;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddSingleton<DynamicsSyncService>();
builder.Services.AddHostedService<InvoiceConsumerWorker>();
builder.Services.AddHostedService<KafkaOutboxPublisher>();

var host = builder.Build();
host.Run();
