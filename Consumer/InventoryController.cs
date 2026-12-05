using Microsoft.AspNetCore.Mvc;

namespace Consumer;

[ApiController]
[Route("api")]
public class InventoryController(InventoryStore store, KafkaWorker worker) : ControllerBase
{
    [HttpGet("inventory")]
    [EndpointSummary("1. Get all documents from MongoDB")]
    public Task<List<InventoryItem>> GetAll() => store.GetAllAsync();

    [HttpGet("messages")]
    [EndpointSummary("2. Messages received from Kafka and the result: INSERT, UPDATE, SKIP, INVALID")]
    public IEnumerable<ReceivedMessage> Messages() => worker.Received;
}
