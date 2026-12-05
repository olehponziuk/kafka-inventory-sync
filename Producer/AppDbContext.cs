using Microsoft.EntityFrameworkCore;

namespace Producer;

public class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
{
    public DbSet<InventoryItem> Inventory => Set<InventoryItem>();
    public DbSet<SyncState> SyncStates => Set<SyncState>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<InventoryItem>().Property(x => x.Price).HasPrecision(12, 2);
        modelBuilder.Entity<InventoryItem>().HasIndex(x => x.UpdatedAt);
        modelBuilder.Entity<InventoryItem>().HasData(
            Seed(1, "NVIDIA", "GeForce RTX 5090", 32, "Kyiv", 24, 104999m),
            Seed(2, "NVIDIA", "GeForce RTX 5080", 16, "Kyiv", 60, 56999m),
            Seed(3, "NVIDIA", "H100 SXM5", 80, "Lviv", 8, 1349999m),
            Seed(4, "AMD", "Radeon RX 9070 XT", 16, "Lviv", 45, 32999m),
            Seed(5, "Intel", "Arc B580", 12, "Odesa", 120, 12499m));
        modelBuilder.Entity<SyncState>().HasData(new SyncState { Id = 1, LastProcessedTime = DateTime.UnixEpoch });
    }

    private static InventoryItem Seed(int n, string vendor, string model, int memory, string warehouse, int quantity, decimal price) => new()
    {
        Id = Guid.Parse($"{n}{n}{n}{n}{n}{n}{n}{n}-0000-0000-0000-000000000000"),
        Vendor = vendor,
        Model = model,
        MemoryGb = memory,
        Warehouse = warehouse,
        Quantity = quantity,
        Price = price,
        UpdatedAt = new DateTime(2026, 1, 1, 0, 0, n, DateTimeKind.Utc)
    };
}
