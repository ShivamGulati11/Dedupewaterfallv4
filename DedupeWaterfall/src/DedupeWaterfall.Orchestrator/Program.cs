using Confluent.Kafka;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Data.DependencyInjection;
using DedupeWaterfall.Orchestrator.Workers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.Text.Json;

var host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((ctx, services) =>
    {
        services.AddDedupeData(ctx.Configuration);

        // Kafka consumer
        services.AddSingleton<IConsumer<string, string>>(_ =>
        {
            var consumerConfig = new ConsumerConfig
            {
                BootstrapServers = ctx.Configuration["Kafka:BootstrapServers"],
                GroupId = "waterfall-result-group",
                ClientId = ctx.Configuration["Kafka:ClientId"] ?? "orchestrator-consumer",
                EnableAutoCommit = false,
                EnableAutoOffsetStore = false,
                AutoOffsetReset = AutoOffsetReset.Earliest,
                SessionTimeoutMs = 45000,
                MaxPollIntervalMs = 300000
            };
            return new ConsumerBuilder<string, string>(consumerConfig).Build();
        });

        // Kafka producer
        services.AddSingleton<IKafkaProducer>(sp =>
        {
            var producerConfig = new ProducerConfig
            {
                BootstrapServers = ctx.Configuration["Kafka:BootstrapServers"],
                ClientId = ctx.Configuration["Kafka:ClientId"] ?? "orchestrator-producer",
                Acks = Acks.All,
                EnableIdempotence = true,
                MessageTimeoutMs = 30000,
                RetryBackoffMs = 1000,
                LingerMs = 5
            };
            return new KafkaProducerWrapper(producerConfig);
        });

        services.AddHostedService<LenderResultWorker>();
    })
    .Build();

await host.RunAsync();

// Kafka producer wrapper
public sealed class KafkaProducerWrapper : DedupeWaterfall.Core.Interfaces.IKafkaProducer, IDisposable
{
    private readonly IProducer<string, string> _producer;

    public KafkaProducerWrapper(ProducerConfig config)
    {
        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task ProduceAsync<T>(string topic, string key, T message, CancellationToken ct)
    {
        var json = JsonSerializer.Serialize(message);
        await _producer.ProduceAsync(topic, new Message<string, string> { Key = key, Value = json }, ct);
    }

    public void Dispose() => _producer.Dispose();
}
