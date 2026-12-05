using System.Text.Json;
using Confluent.Kafka;

namespace Producer;

public class KafkaPublisher(IConfiguration config, ILogger<KafkaPublisher> logger) : IDisposable
{
    private readonly string topic = config["Kafka:Topic"]!;
    private readonly IProducer<string, string> producer = new ProducerBuilder<string, string>(new ProducerConfig
    {
        BootstrapServers = config["Kafka:BootstrapServers"],
        Acks = Acks.All,
        EnableIdempotence = true,
        MessageTimeoutMs = 10000
    }).Build();

    public async Task<string> PublishAsync(InventoryItem item, CancellationToken token)
    {
        var json = JsonSerializer.Serialize(item, JsonSerializerOptions.Web);
        var result = await producer.ProduceAsync(topic, new Message<string, string> { Key = item.Id.ToString(), Value = json }, token);
        logger.LogInformation("Sent to Kafka {Position}: {Json}", result.TopicPartitionOffset, json);
        return result.TopicPartitionOffset.ToString();
    }

    public void Dispose()
    {
        producer.Flush(TimeSpan.FromSeconds(5));
        producer.Dispose();
    }
}
