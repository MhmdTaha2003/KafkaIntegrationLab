namespace KafkaIntegrationLab.Models;

public class CardApplicationEvent
{
    public Guid EventId { get; set; }

    public string ApplicationId { get; set; } = string.Empty;

    public string CustomerId { get; set; } = string.Empty;

    public string CardType { get; set; } = string.Empty;

    public DateTime SubmittedAt { get; set; }
}