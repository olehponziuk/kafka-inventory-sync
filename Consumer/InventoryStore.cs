using MongoDB.Driver;

namespace Consumer;

public class InventoryStore(IConfiguration config)
{
    private readonly IMongoCollection<InventoryItem> collection = new MongoClient(config["Mongo:Uri"])
        .GetDatabase("DistributedDatabase")
        .GetCollection<InventoryItem>("Inventory");

    public Task<List<InventoryItem>> GetAllAsync() => collection.Find(_ => true).SortBy(x => x.UpdatedAt).ToListAsync();

    public async Task<string> UpsertAsync(InventoryItem item, CancellationToken token)
    {
        var existing = await collection.Find(x => x.Id == item.Id).FirstOrDefaultAsync(token);
        if (existing is not null && existing.UpdatedAt >= item.UpdatedAt)
        {
            return "SKIP";
        }

        var result = await collection.ReplaceOneAsync(x => x.Id == item.Id, item, new ReplaceOptions { IsUpsert = true }, token);
        if (result.UpsertedId is not null)
        {
            return "INSERT";
        }
        return result.ModifiedCount > 0 ? "UPDATE" : "SKIP";
    }
}
