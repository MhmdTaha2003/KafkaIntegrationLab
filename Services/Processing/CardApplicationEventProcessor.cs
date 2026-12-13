using KafkaIntegrationLab.Models;

namespace KafkaIntegrationLab.Services.Processing;

public class CardApplicationEventProcessor
{
    private readonly ILogger<CardApplicationEventProcessor> _logger;

    public CardApplicationEventProcessor(
        ILogger<CardApplicationEventProcessor> logger)
    {
        _logger = logger;
    }

    public Task ProcessAsync(CardApplicationEvent applicationEvent)
    {
        _logger.LogInformation(
            "Processing Card Application: {ApplicationId}",
            applicationEvent.ApplicationId);

        _logger.LogInformation(
            "Customer: {CustomerId}, Card Type: {CardType}",
            applicationEvent.CustomerId,
            applicationEvent.CardType);

        // Business logic will be implemented here.

        return Task.CompletedTask;
    }
}