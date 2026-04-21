using Confluent.Kafka;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Core.Kafka.Messages;
using DedupeWaterfall.Core.Kafka;
using DedupeWaterfall.Core.Models;
using DedupeWaterfall.Data.DependencyInjection;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.Text.Json;

var host = new HostBuilder()
    .ConfigureFunctionsWorkerDefaults()
    .ConfigureServices((ctx, services) =>
    {
        services.AddDedupeData(ctx.Configuration);

        // Kafka producer
        services.AddSingleton<IKafkaProducer>(sp =>
        {
            var config = new ProducerConfig
            {
                BootstrapServers = ctx.Configuration["Kafka:BootstrapServers"],
                ClientId = ctx.Configuration["Kafka:ClientId"] ?? "blob-function-producer",
                Acks = Acks.All,
                EnableIdempotence = true,
                MessageTimeoutMs = 30000,
                RetryBackoffMs = 1000,
                LingerMs = 5
            };
            return new KafkaProducerWrapper(config);
        });
    })
    .Build();

host.Run();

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
