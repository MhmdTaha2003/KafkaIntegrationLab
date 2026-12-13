
using Confluent.Kafka;
using System.Text.Json;

namespace KafkaIntegrationLab.Services.Producers;

public class DeadLetterProducer : IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly string _topic;

    public DeadLetterProducer(IConfiguration configuration)
    {
        var bootstrapServers = configuration["Kafka:BootstrapServers"]
            ?? throw new InvalidOperationException(
                "Kafka:BootstrapServers is not configured.");

        _topic = configuration["Kafka:DeadLetterTopic"]
            ?? throw new InvalidOperationException(
                "Kafka:DeadLetterTopic is not configured.");

        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers
        };

        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task PublishAsync(
        string originalTopic,
        int partition,
        long offset,
        string key,
        string originalValue,
        string error,
        int retryCount)
    {
        var deadLetterMessage = new
        {
            OriginalTopic = originalTopic,
            OriginalPartition = partition,
            OriginalOffset = offset,
            OriginalKey = key,
            OriginalValue = originalValue,
            Error = error,
            RetryCount = retryCount,
            FailedAtUtc = DateTime.UtcNow
        };

        var message = new Message<string, string>
        {
            Key = key,
            Value = JsonSerializer.Serialize(deadLetterMessage)
        };

        await _producer.ProduceAsync(_topic, message);
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(10));
        _producer.Dispose();
    }
}
