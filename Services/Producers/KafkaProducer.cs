using Confluent.Kafka;
using KafkaIntegrationLab.Models;
using System.Text.Json;

namespace KafkaIntegrationLab.Services.Producers;

public class KafkaProducer : IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly string _topic;

    public KafkaProducer(
        IConfiguration configuration)
    {
        var bootstrapServers = configuration["Kafka:BootstrapServers"]
            ?? throw new InvalidOperationException("Kafka:BootstrapServers is not configured.");
        _topic = configuration["Kafka:CardApplicationTopic"]
            ?? throw new InvalidOperationException("Kafka:CardApplicationTopic is not configured.");

        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            // Fail fast instead of hanging the HTTP request for 5 minutes when the broker is down.
            MessageTimeoutMs = 10000,
            SocketTimeoutMs = 5000
        };

        _producer = new ProducerBuilder<string, string>(config)
            .Build();
    }

    public async Task ProduceAsync(CardApplicationEvent applicationEvent)
    {
        var messageValue = JsonSerializer.Serialize(applicationEvent);

        var message = new Message<string, string>
        {
            Key = applicationEvent.ApplicationId,
            Value = messageValue
        };

        await _producer.ProduceAsync(_topic, message);
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
    }
}
