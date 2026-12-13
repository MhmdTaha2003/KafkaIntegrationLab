using KafkaIntegrationLab.Models;
using KafkaIntegrationLab.Services.Processing;
using Microsoft.AspNetCore.Mvc;

namespace KafkaIntegrationLab.Controllers;

[ApiController]
[Route("api/[controller]")]
public class CardApplicationsController : ControllerBase
{
    private readonly CardApplicationService _service;

    public CardApplicationsController(CardApplicationService service)
    {
        _service = service;
    }

    [HttpPost]
    public async Task<IActionResult> Submit(CardApplicationEvent applicationEvent)
    {
        if (applicationEvent.EventId == Guid.Empty)
            applicationEvent.EventId = Guid.NewGuid();

        applicationEvent.SubmittedAt = DateTime.UtcNow;

        try
        {
            await _service.SubmitApplicationAsync(applicationEvent);
        }
        catch (Confluent.Kafka.ProduceException<string, string> ex)
        {
            return StatusCode(StatusCodes.Status503ServiceUnavailable, new
            {
                Message = "Unable to publish to Kafka",
                Reason = ex.Error.Reason
            });
        }

        return Ok(new
        {
            Message = "Card application submitted successfully",
            applicationEvent.EventId
        });
    }
}
