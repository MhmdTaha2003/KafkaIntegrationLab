
using KafkaIntegrationLab.Models;

namespace KafkaIntegrationLab.Services.Processing;

public class CardApplicationEventHandler
{
    private readonly ILogger<CardApplicationEventHandler> _logger;

    public CardApplicationEventHandler(
        ILogger<CardApplicationEventHandler> logger)
    {
        _logger = logger;
    }

    public Task HandleAsync(CardApplicationEvent applicationEvent)
    {

        throw new Exception("Simulated processing failure");

        _logger.LogInformation(
            "Processing Card Application: {ApplicationId}",
            applicationEvent.ApplicationId);

        // Business logic will be implemented here.

        _logger.LogInformation(
            "Card Application {ApplicationId} processed successfully.",
            applicationEvent.ApplicationId);

        return Task.CompletedTask;
    }
}
