using System.Collections.Concurrent;
using System.Text.Json;
using Confluent.Kafka;
using MongoDB.Driver;

namespace Consumer;

public class KafkaWorker(IConfiguration config, InventoryStore store, ILogger<KafkaWorker> logger) : BackgroundService
{
    private readonly ConcurrentQueue<ReceivedMessage> received = new();

    public IEnumerable<ReceivedMessage> Received => received.Reverse();

    protected override Task ExecuteAsync(CancellationToken token) => Task.Run(() => RunAsync(token), token);

    private async Task RunAsync(CancellationToken token)
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = config["Kafka:BootstrapServers"],
            GroupId = "inventory-consumer",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        }).Build();
        consumer.Subscribe(config["Kafka:Topic"]);

        try
        {
            while (!token.IsCancellationRequested)
            {
                try
                {
                    var message = consumer.Consume(token);
                    await HandleAsync(message, token);
                    consumer.Commit(message);
                }
                catch (KafkaException ex)
                {
                    logger.LogError("Kafka error: {Error}", ex.Message);
                    await Task.Delay(1000, token);
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            consumer.Close();
        }
    }

    private async Task HandleAsync(ConsumeResult<string, string> message, CancellationToken token)
    {
        var item = Deserialize(message.Message.Value);
        var result = item is null ? "INVALID" : await SaveAsync(item, token);

        logger.LogInformation("{Result} partition={Partition} offset={Offset} key={Key}: {Value}",
            result, message.Partition.Value, message.Offset.Value, message.Message.Key, message.Message.Value);
        received.Enqueue(new ReceivedMessage(DateTime.UtcNow, result, message.Partition.Value, message.Offset.Value,
            message.Message.Key, message.Message.Value));
        if (received.Count > 50)
        {
            received.TryDequeue(out _);
        }
    }

    private static InventoryItem? Deserialize(string? json)
    {
        try
        {
            var item = JsonSerializer.Deserialize<InventoryItem>(json ?? "null", JsonSerializerOptions.Web);
            return item is null || item.Id == Guid.Empty ? null : item;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private async Task<string> SaveAsync(InventoryItem item, CancellationToken token)
    {
        while (true)
        {
            try
            {
                return await store.UpsertAsync(item, token);
            }
            catch (Exception ex) when (ex is MongoException or TimeoutException)
            {
                logger.LogWarning("MongoDB unavailable, retrying: {Error}", ex.Message.Split('\n')[0]);
                await Task.Delay(3000, token);
            }
        }
    }
}
