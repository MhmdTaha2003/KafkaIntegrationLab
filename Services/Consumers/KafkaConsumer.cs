using Confluent.Kafka;
using KafkaIntegrationLab.Models;
using KafkaIntegrationLab.Services.Processing;
using KafkaIntegrationLab.Services.Producers;
using System.Text.Json;

namespace KafkaIntegrationLab.Services.Consumers;

public class KafkaConsumer : BackgroundService
{
    private readonly IConsumer<string, string> _consumer;
    private readonly string _topic;
    private readonly ILogger<KafkaConsumer> _logger;
    private readonly CardApplicationEventHandler _handler;
    private readonly DeadLetterProducer _deadLetterProducer;
    private readonly CardApplicationEventProcessor _processor;

    public KafkaConsumer(IConfiguration configuration, ILogger<KafkaConsumer> logger, 
        CardApplicationEventHandler handler, DeadLetterProducer deadLetterProducer,
        CardApplicationEventProcessor processor)
    {
        _logger = logger;

        var bootstrapServers = configuration["Kafka:BootstrapServers"]
            ?? throw new InvalidOperationException("Kafka:BootstrapServers is not configured.");
        _topic = configuration["Kafka:CardApplicationTopic"]
            ?? throw new InvalidOperationException("Kafka:CardApplicationTopic is not configured.");

        var config = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = "card-application-group",
            AutoOffsetReset = AutoOffsetReset.Earliest,

            EnableAutoCommit = false,
            EnableAutoOffsetStore = false
        };

        _consumer = new ConsumerBuilder<string, string>(config)
            .Build();
        _handler = handler;
        _deadLetterProducer = deadLetterProducer;
        _processor = processor;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        return Task.Run(
            () => ConsumeLoopAsync(stoppingToken),
            CancellationToken.None);
    }

    private async Task ConsumeLoopAsync(CancellationToken stoppingToken)
    {
        try
        {
            _consumer.Subscribe(_topic);

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var result = _consumer.Consume(stoppingToken);

                    if (result?.Message is null)
                        continue;

                    var processed = await ProcessMessageAsync(result);

                    if (processed)
                    {
                        _consumer.Commit(result);

                        _logger.LogInformation(
                            "Message committed. Offset: {Offset}",
                            result.Offset.Value);
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (ConsumeException ex)
                {
                    _logger.LogError(ex, "Kafka consume error.");
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Unexpected consumer error.");
                }
            }
        }
        finally
        {
            try
            {
                _consumer.Close();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Consumer close failed.");
            }
        }
    }

    public override void Dispose()
    {
        _consumer.Dispose();
        base.Dispose();
    }


    private async Task<bool> ProcessMessageAsync(
        ConsumeResult<string, string> result)
    {
        CardApplicationEvent? applicationEvent;
        string? errorMessage = null;
        const int maxRetries = 3;

        // Deserialize
        try
        {
            applicationEvent =
                JsonSerializer.Deserialize<CardApplicationEvent>(
                    result.Message.Value);

            if (applicationEvent is null)
                errorMessage = "Deserialization returned null.";
        }
        catch (JsonException ex)
        {
            applicationEvent = null;
            errorMessage = ex.Message;
        }

        // Retry processing
        if (applicationEvent is not null)
        {
            for (int attempt = 1; attempt <= maxRetries; attempt++)
            {
                try
                {
                    _logger.LogInformation(
                        "Processing attempt {Attempt}/{MaxRetries} for {ApplicationId}",
                        attempt, maxRetries, applicationEvent.ApplicationId);

                    await _handler.HandleAsync(applicationEvent);

                    return true;
                }
                catch (Exception ex)
                {
                    errorMessage = ex.Message;

                    _logger.LogWarning(
                        ex,
                        "Attempt {Attempt}/{MaxRetries} failed for {ApplicationId}",
                        attempt, maxRetries, applicationEvent.ApplicationId);

                    if (attempt < maxRetries)
                        await Task.Delay(1000);
                }
            }
        }

        // All attempts failed, or deserialization failed: publish to DLQ
        try
        {
            await _deadLetterProducer.PublishAsync(
                result.Topic,
                result.Partition.Value,
                result.Offset.Value,
                result.Message.Key,
                result.Message.Value,
                errorMessage ?? "Unknown processing error",
                applicationEvent is null ? 0 : maxRetries);

            _logger.LogWarning(
                "Message sent to DLQ. Original offset: {Offset}",
                result.Offset.Value);

            return true;
        }
        catch (Exception ex)
        {
            _logger.LogError(
                ex,
                "Failed to publish message to DLQ. Offset: {Offset}",
                result.Offset.Value);

            return false;
        }
    }

}
