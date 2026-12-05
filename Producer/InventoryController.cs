using System.ComponentModel;
using System.ComponentModel.DataAnnotations;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;

namespace Producer;

public class CreateItem
{
    [DefaultValue("NVIDIA"), Required] public string Vendor { get; set; } = "";
    [DefaultValue("GeForce RTX 5070 Ti"), Required] public string Model { get; set; } = "";
    [DefaultValue(16), Range(1, 1024)] public int MemoryGb { get; set; }
    [DefaultValue("Kharkiv"), Required] public string Warehouse { get; set; } = "";
    [DefaultValue(30), Range(0, 1000000)] public int Quantity { get; set; }
    [DefaultValue(38999), Range(0, 100000000)] public decimal Price { get; set; }
}

public class UpdateItem
{
    [DefaultValue("Kyiv"), Required] public string Warehouse { get; set; } = "";
    [DefaultValue(10), Range(0, 1000000)] public int Quantity { get; set; }
    [DefaultValue(99999), Range(0, 100000000)] public decimal Price { get; set; }
}

[ApiController]
[Route("api/inventory")]
public class InventoryController(AppDbContext db, KafkaPublisher publisher) : ControllerBase
{
    private const string SampleId = "11111111-0000-0000-0000-000000000000";

    [HttpGet]
    [EndpointSummary("1. Get all records from PostgreSQL")]
    public Task<List<InventoryItem>> GetAll() =>
        db.Inventory.AsNoTracking().OrderBy(x => x.UpdatedAt).ToListAsync();

    [HttpPost]
    [EndpointSummary("2. Operation 1: add a record (INSERT)")]
    public async Task<InventoryItem> Create(CreateItem input)
    {
        var item = new InventoryItem
        {
            Id = Guid.NewGuid(),
            Vendor = input.Vendor,
            Model = input.Model,
            MemoryGb = input.MemoryGb,
            Warehouse = input.Warehouse,
            Quantity = input.Quantity,
            Price = input.Price,
            UpdatedAt = DateTime.UtcNow
        };
        db.Inventory.Add(item);
        await db.SaveChangesAsync();
        return item;
    }

    [HttpPut("{id:guid}")]
    [EndpointSummary("3. Operation 2: change a record (UPDATE)")]
    public async Task<ActionResult<InventoryItem>> Update([DefaultValue(SampleId)] Guid id, UpdateItem input)
    {
        var changed = await db.Inventory.Where(x => x.Id == id).ExecuteUpdateAsync(s => s
            .SetProperty(x => x.Warehouse, input.Warehouse)
            .SetProperty(x => x.Quantity, input.Quantity)
            .SetProperty(x => x.Price, input.Price)
            .SetProperty(x => x.UpdatedAt, DateTime.UtcNow));
        return changed == 0 ? NotFound() : await db.Inventory.AsNoTracking().SingleAsync(x => x.Id == id);
    }

    [HttpPost("{id:guid}/resend")]
    [EndpointSummary("4. Duplicate check: resend a record to Kafka")]
    public async Task<ActionResult<string>> Resend([DefaultValue(SampleId)] Guid id, CancellationToken token)
    {
        var item = await db.Inventory.AsNoTracking().SingleOrDefaultAsync(x => x.Id == id, token);
        return item is null ? NotFound() : await publisher.PublishAsync(item, token);
    }
}
