
using KafkaIntegrationLab.Models;
using KafkaIntegrationLab.Services.Producers;

namespace KafkaIntegrationLab.Services.Processing;

public class CardApplicationService
{
    private readonly KafkaProducer _producer;

    public CardApplicationService(KafkaProducer producer)
    {
        _producer = producer;
    }

    public async Task SubmitApplicationAsync(CardApplicationEvent applicationEvent)
    {
        await _producer.ProduceAsync(applicationEvent);
    }
}
