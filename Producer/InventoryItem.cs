namespace Producer;

public class InventoryItem
{
    public Guid Id { get; set; }
    public string Vendor { get; set; } = "";
    public string Model { get; set; } = "";
    public int MemoryGb { get; set; }
    public string Warehouse { get; set; } = "";
    public int Quantity { get; set; }
    public decimal Price { get; set; }
    public DateTime UpdatedAt { get; set; }
}

public class SyncState
{
    public int Id { get; set; }
    public DateTime LastProcessedTime { get; set; }
}
