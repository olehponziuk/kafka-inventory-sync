using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;

namespace Consumer;

public class InventoryItem
{
    [BsonId, BsonGuidRepresentation(GuidRepresentation.Standard)]
    public Guid Id { get; set; }
    public string Vendor { get; set; } = "";
    public string Model { get; set; } = "";
    public int MemoryGb { get; set; }
    public string Warehouse { get; set; } = "";
    public int Quantity { get; set; }
    [BsonRepresentation(BsonType.Decimal128)]
    public decimal Price { get; set; }
    public DateTime UpdatedAt { get; set; }
}

public record ReceivedMessage(DateTime ReceivedAt, string Result, int Partition, long Offset, string Key, string Value);
