using System.Text.Json;

namespace KafkaMonitor.Models;

public sealed class ClusterConnection
{
    public string Id { get; set; } = Guid.NewGuid().ToString("N");
    public string Name { get; set; } = "";
    public string BootstrapServers { get; set; } = "";
    public string SecurityProtocol { get; set; } = "PLAINTEXT";
    public string SaslMechanism { get; set; } = "SCRAM-SHA-512";
    public string Username { get; set; } = "";
    public string ProtectedPassword { get; set; } = "";
    public bool IsDemo { get; set; }
}

public sealed record ClusterSummary(string Id, string Name, string BootstrapServers, bool IsDemo);

public sealed record KafkaTopic(string Name, int PartitionCount, string? Error = null);

public sealed record KafkaMessage(
    DateTimeOffset? Timestamp,
    string TimestampType,
    int Partition,
    long Offset,
    string? Key,
    string Value,
    int SizeBytes,
    IReadOnlyList<MessageHeader> Headers);

public sealed record MessageHeader(string Key, string Value);

public sealed record TopicSetting(string Name, string Value, string Source);

public sealed record ConsumerGroup(string GroupId, string State, int Members, long Lag, IReadOnlyList<ConsumerPartition> Partitions);

public sealed record ConsumerPartition(int Partition, long? CommittedOffset, long EndOffset, long? Lag);

public sealed record TopicPartition(int Id, int Leader, string Replicas, string InSyncReplicas, long StartOffset, long EndOffset);

public sealed class MessageQuery
{
    public DateTimeOffset? Start { get; set; }
    public DateTimeOffset? End { get; set; }
    public string KeyMode { get; set; } = "包含";
    public string Key { get; set; } = "";
    public bool NullKeyOnly { get; set; }
    public int Page { get; set; } = 1;
    public int PageSize { get; set; } = 50;
}

public sealed record MessageSearchResult(IReadOnlyList<KafkaMessage> Items, int Total, bool IsTruncated, string? Notice = null);

public sealed record MessageSearchPage(IReadOnlyList<KafkaMessage> Items, int Total, bool IsTruncated, int Page, int PageSize, string? Notice = null)
{
    public int PageCount => Math.Max(1, (int)Math.Ceiling(Total / (double)PageSize));
    public int FirstItem => Total == 0 ? 0 : (Page - 1) * PageSize + 1;
    public int LastItem => Math.Min(Page * PageSize, Total);
}

public sealed record TopicMetadataView(IReadOnlyList<TopicSetting> Settings, IReadOnlyList<ConsumerGroup> Groups, IReadOnlyList<TopicPartition> Partitions);

public sealed class TopicMessageView
{
    public string Topic { get; set; } = "orders.events";
    public IReadOnlyList<KafkaMessage> Messages { get; set; } = [];
    public TopicMetadataView Metadata { get; set; } = new([], [], []);
    public string? Notice { get; set; }
    public bool IsDemo { get; set; }

    public MessageSearchPage Search(MessageQuery query)
    {
        var messages = Messages.AsEnumerable();
        if (query.Start is not null)
        {
            messages = messages.Where(message => message.Timestamp >= query.Start);
        }

        if (query.End is not null)
        {
            messages = messages.Where(message => message.Timestamp < query.End);
        }

        if (query.NullKeyOnly)
        {
            messages = messages.Where(message => message.Key is null);
        }
        else if (!string.IsNullOrWhiteSpace(query.Key))
        {
            messages = query.KeyMode switch
            {
                "精確" => messages.Where(message => string.Equals(message.Key, query.Key, StringComparison.Ordinal)),
                _ => messages.Where(message => message.Key?.Contains(query.Key, StringComparison.Ordinal) == true)
            };
        }

        var result = messages
            .OrderByDescending(message => message.Timestamp)
            .ThenBy(message => message.Partition)
            .ThenByDescending(message => message.Offset)
            .ToArray();

        var pageSize = Math.Clamp(query.PageSize, 25, 100);
        var page = Math.Clamp(query.Page, 1, Math.Max(1, (int)Math.Ceiling(result.Length / (double)pageSize)));
        return new(result.Skip((page - 1) * pageSize).Take(pageSize).ToArray(), result.Length, false, page, pageSize, Notice);
    }
}

public static class DemoKafkaData
{
    public static readonly string[] Topics = ["orders.events", "payments.events", "shipments.events", "customers.updated", "inventory.delta", "audit.log"];

    public static IReadOnlyList<KafkaMessage> MessagesFor(string topic)
    {
        var now = new DateTimeOffset(2026, 12, 10, 14, 38, 12, 406, TimeSpan.FromHours(8));
        return Enumerable.Range(0, 248).Select(index =>
        {
            var timestamp = now.AddMilliseconds(-index * (370 + index % 11 * 83));
            var partition = index % 3;
            var order = 10482 - index;
            var key = index % 31 == 0 ? null : $"order-{order}";
            var json = JsonSerializer.Serialize(new
            {
                orderId = $"order-{order}",
                status = (index % 4) switch { 0 => "confirmed", 1 => "created", 2 => "shipped", _ => "paid" },
                amount = 2480 + index * 17,
                currency = "TWD",
                customerId = "cust-88412",
                createdAt = timestamp.ToString("O")
            }, new JsonSerializerOptions { WriteIndented = true });

            return new KafkaMessage(
                timestamp,
                "CreateTime",
                partition,
                908431 - index,
                key,
                topic == "orders.events" ? json : json.Replace("orders", topic.Split('.')[0], StringComparison.Ordinal),
                System.Text.Encoding.UTF8.GetByteCount(json),
                [new("x-trace-id", $"9f8a2c1e4b7d{index:D2}"), new("x-source-service", "checkout-api")]);
        }).ToArray();
    }

    public static TopicMetadataView MetadataFor(string topic)
    {
        var settings = new[]
        {
            new TopicSetting("cleanup.policy", "delete", "Topic 覆寫"),
            new TopicSetting("retention.ms", "604800000", "Topic 覆寫"),
            new TopicSetting("retention.bytes", "-1", "Broker 預設"),
            new TopicSetting("message.timestamp.type", "CreateTime", "Broker 預設"),
            new TopicSetting("min.insync.replicas", "2", "Topic 覆寫")
        };

        var partitions = Enumerable.Range(0, 3).Select(index => new TopicPartition(
            index,
            1 + index,
            $"{1 + index}, {1 + index % 3}, {1 + (index + 1) % 3}",
            index == 2 ? $"{1 + index}, {1 + index % 3}" : $"{1 + index}, {1 + index % 3}, {1 + (index + 1) % 3}",
            900000 + index * 1200,
            908500 + index * 1200)).ToArray();

        var groups = new[]
        {
            new ConsumerGroup("order-projection", "Stable", 3, 214, [new(0, 907120, 907220, 100), new(1, 907054, 907126, 72), new(2, 907001, 907043, 42)]),
            new ConsumerGroup("order-archive", "Empty · 保留 Offset", 0, 0, [new(0, 908000, 908000, 0)])
        };

        return new(settings, groups, partitions);
    }
}
