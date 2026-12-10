using System.Collections.Concurrent;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaMonitor.Models;

namespace KafkaMonitor.Services;

public sealed class KafkaTopicService(KafkaAdminService adminService)
{
    private const int MaxOffsetsPerPartition = 5000;
    private const int MaxMessagesPerQuery = 15000;

    public async Task<IReadOnlyList<KafkaTopic>> ListTopicsAsync(ClusterConnection cluster, CancellationToken cancellationToken = default)
    {
        return await adminService.ListTopicsAsync(cluster, cancellationToken);
    }

    public async Task<TopicMessageView> LoadAsync(
        ClusterConnection cluster,
        string topic,
        MessageQuery query,
        CancellationToken cancellationToken = default)
    {
        if (cluster.IsDemo)
        {
            return new TopicMessageView
            {
                Topic = topic,
                Messages = DemoKafkaData.MessagesFor(topic),
                Metadata = DemoKafkaData.MetadataFor(topic),
                IsDemo = true
            };
        }

        var data = await Task.Run(() => LoadFromKafka(cluster, topic, query, cancellationToken), cancellationToken);
        return data;
    }

    public async Task<IReadOnlyList<TopicSetting>> LoadSettingsAsync(
        ClusterConnection cluster,
        string topic,
        CancellationToken cancellationToken = default)
    {
        if (cluster.IsDemo)
        {
            return DemoKafkaData.MetadataFor(topic).Settings;
        }

        return await Task.Run<IReadOnlyList<TopicSetting>>(() =>
        {
            using var admin = new AdminClientBuilder(adminService.BuildConfig(cluster)).Build();
            var resources = new[] { new ConfigResource { Type = ResourceType.Topic, Name = topic } };
            var descriptions = admin.DescribeConfigsAsync(resources).GetAwaiter().GetResult();
            cancellationToken.ThrowIfCancellationRequested();

            return descriptions.SelectMany(description => description.Entries)
                .OrderBy(entry => entry.Key, StringComparer.Ordinal)
                .Select(entry => new TopicSetting(
                    entry.Key,
                    entry.Value.IsSensitive ? "受保護" : entry.Value.Value ?? "未設定",
                    entry.Value.IsDefault ? "Broker 預設" : "Topic 覆寫"))
                .ToArray();
        }, cancellationToken);
    }

    private TopicMessageView LoadFromKafka(ClusterConnection cluster, string topic, MessageQuery query, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var messages = new List<KafkaMessage>();
        var notice = $"Live 查詢每個 Partition 最多讀取 {MaxOffsetsPerPartition:N0} 個 Offset。超出讀取範圍時會標示為部分結果。";

        var config = new ConsumerConfig(adminService.BuildConfig(cluster))
        {
            GroupId = $"kafka-monitor-viewer-{Guid.NewGuid():N}",
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            IsolationLevel = IsolationLevel.ReadCommitted,
            EnablePartitionEof = true,
            SocketTimeoutMs = 5000
        };

        using var consumer = new ConsumerBuilder<byte[], byte[]>(config).Build();
        using var metadataAdmin = new AdminClientBuilder(adminService.BuildConfig(cluster)).Build();
        var metadata = metadataAdmin.GetMetadata(topic, TimeSpan.FromSeconds(8));
        var topicMetadata = metadata.Topics.FirstOrDefault(item => item.Topic == topic)
            ?? throw new InvalidOperationException($"找不到 Topic「{topic}」。");

        if (topicMetadata.Error.Code != ErrorCode.NoError)
        {
            throw new InvalidOperationException(topicMetadata.Error.Reason);
        }

        var snapshot = topicMetadata.Partitions.Select(partition =>
        {
            var topicPartition = new Confluent.Kafka.TopicPartition(topic, new Partition(partition.PartitionId));
            var watermarks = consumer.QueryWatermarkOffsets(topicPartition, TimeSpan.FromSeconds(5));
            var end = watermarks.High.Value;
            var start = Math.Max(watermarks.Low.Value, end - MaxOffsetsPerPartition);
            return new TopicPartitionSnapshot(topicPartition, start, end, watermarks.Low.Value);
        }).Where(partition => partition.Start < partition.End).ToArray();

        if (snapshot.Length == 0)
        {
            return new TopicMessageView
            {
                Topic = topic,
                Messages = [],
                Metadata = DemoKafkaData.MetadataFor(topic),
                Notice = "此 Topic 目前沒有可讀取的訊息。"
            };
        }

        consumer.Assign(snapshot.Select(partition => new TopicPartitionOffset(partition.TopicPartition, new Offset(partition.Start))));
        var finished = new HashSet<int>();
        var readCounts = new Dictionary<int, int>();
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();

        while (finished.Count < snapshot.Length && messages.Count < MaxMessagesPerQuery && stopwatch.Elapsed < TimeSpan.FromSeconds(15))
        {
            cancellationToken.ThrowIfCancellationRequested();
            ConsumeResult<byte[], byte[]>? result;
            try
            {
                result = consumer.Consume(TimeSpan.FromMilliseconds(200));
            }
            catch (ConsumeException exception) when (exception.Error.Code == ErrorCode.Local_PartitionEOF)
            {
                if (exception.ConsumerRecord is not null)
                {
                    finished.Add(exception.ConsumerRecord.Partition.Value);
                }

                continue;
            }

            if (result is null)
            {
                continue;
            }

            if (result.IsPartitionEOF)
            {
                finished.Add(result.Partition.Value);
                continue;
            }

            var partitionId = result.Partition.Value;
            var partitionSnapshot = snapshot.FirstOrDefault(item => item.TopicPartition.Partition.Value == partitionId);
            if (partitionSnapshot is null)
            {
                continue;
            }

            if (result.Offset.Value >= partitionSnapshot.End)
            {
                finished.Add(partitionId);
                continue;
            }

            readCounts[partitionId] = readCounts.GetValueOrDefault(partitionId) + 1;
            if (readCounts[partitionId] >= MaxOffsetsPerPartition)
            {
                finished.Add(partitionId);
            }

            DateTimeOffset? timestamp = result.Message.Timestamp.Type == TimestampType.NotAvailable
                ? null
                : DateTimeOffset.FromUnixTimeMilliseconds(result.Message.Timestamp.UnixTimestampMs);

            if (query.Start is not null && timestamp < query.Start || query.End is not null && timestamp >= query.End)
            {
                continue;
            }

            var key = Decode(result.Message.Key);
            if (query.NullKeyOnly && key is not null)
            {
                continue;
            }

            if (!query.NullKeyOnly && !string.IsNullOrWhiteSpace(query.Key))
            {
                var matches = query.KeyMode == "精確"
                    ? string.Equals(key, query.Key, StringComparison.Ordinal)
                    : key?.Contains(query.Key, StringComparison.Ordinal) == true;
                if (!matches)
                {
                    continue;
                }
            }

            var value = Decode(result.Message.Value) ?? "null";
            var headers = result.Message.Headers.Select(header => new MessageHeader(
                header.Key,
                Decode(header.GetValueBytes()) ?? "null")).ToArray();

            messages.Add(new KafkaMessage(
                timestamp,
                result.Message.Timestamp.Type.ToString(),
                partitionId,
                result.Offset.Value,
                key,
                value,
                (result.Message.Key?.Length ?? 0) + (result.Message.Value?.Length ?? 0),
                headers));
        }

        var truncated = snapshot.Any(partition => partition.Start > partition.Low)
            || messages.Count >= MaxMessagesPerQuery
            || finished.Count < snapshot.Length;

        return new TopicMessageView
        {
            Topic = topic,
            Messages = messages,
            Metadata = LoadMetadata(cluster, topic, topicMetadata),
            Notice = truncated ? notice : null
        };
    }

    private TopicMetadataView LoadMetadata(ClusterConnection cluster, string topic, TopicMetadata topicMetadata)
    {
        using var admin = new AdminClientBuilder(adminService.BuildConfig(cluster)).Build();
        var settings = admin.DescribeConfigsAsync(
                [new ConfigResource { Type = ResourceType.Topic, Name = topic }])
            .GetAwaiter()
            .GetResult()
            .SelectMany(description => description.Entries)
            .OrderBy(entry => entry.Key, StringComparer.Ordinal)
            .Select(entry => new TopicSetting(
                entry.Key,
                entry.Value.IsSensitive ? "受保護" : entry.Value.Value ?? "未設定",
                entry.Value.IsDefault ? "Broker 預設" : "Topic 覆寫"))
            .ToArray();

        var consumerConfig = new ConsumerConfig(adminService.BuildConfig(cluster))
        {
            GroupId = $"kafka-monitor-metadata-{Guid.NewGuid():N}",
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            IsolationLevel = IsolationLevel.ReadCommitted
        };
        using var consumer = new ConsumerBuilder<byte[], byte[]>(consumerConfig).Build();

        var partitions = topicMetadata.Partitions.Select(partition =>
        {
            var topicPartition = new Confluent.Kafka.TopicPartition(topic, new Partition(partition.PartitionId));
            var watermarks = consumer.QueryWatermarkOffsets(topicPartition, TimeSpan.FromSeconds(5));
            return new KafkaMonitor.Models.TopicPartition(
                partition.PartitionId,
                partition.Leader,
                string.Join(", ", partition.Replicas),
                string.Join(", ", partition.InSyncReplicas),
                watermarks.Low.Value,
                watermarks.High.Value);
        }).ToArray();

        var targetPartitions = topicMetadata.Partitions
            .Select(partition => new Confluent.Kafka.TopicPartition(topic, new Partition(partition.PartitionId)))
            .ToList();
        var listings = admin.ListConsumerGroupsAsync().GetAwaiter().GetResult();
        var groupIds = listings.Valid.Select(group => group.GroupId).ToArray();
        if (groupIds.Length == 0)
        {
            return new TopicMetadataView(settings, [], partitions);
        }

        var descriptions = admin.DescribeConsumerGroupsAsync(groupIds).GetAwaiter().GetResult().ConsumerGroupDescriptions;
        var groupViews = new List<ConsumerGroup>();
        foreach (var description in descriptions)
        {
            var assignedToTopic = description.Members
                .SelectMany(member => member.Assignment?.TopicPartitions ?? [])
                .Where(assigned => assigned.Topic == topic)
                .ToArray();

            IReadOnlyList<TopicPartitionOffsetError> committedOffsets;
            try
            {
                committedOffsets = admin.ListConsumerGroupOffsetsAsync(
                        [new ConsumerGroupTopicPartitions(description.GroupId, targetPartitions)])
                    .GetAwaiter()
                    .GetResult()
                    .SelectMany(result => result.Partitions)
                    .Where(offset => offset.Topic == topic && offset.Error.Code == ErrorCode.NoError && offset.Offset.Value >= 0)
                    .ToArray();
            }
            catch (KafkaException)
            {
                continue;
            }

            var committedByPartition = committedOffsets.ToDictionary(offset => offset.Partition.Value, offset => offset.Offset.Value);
            if (assignedToTopic.Length == 0 && committedByPartition.Count == 0)
            {
                continue;
            }

            var relevantPartitions = assignedToTopic.Select(assigned => assigned.Partition.Value)
                .Concat(committedByPartition.Keys)
                .Distinct()
                .Order()
                .ToArray();
            var offsetViews = relevantPartitions.Select(partitionId =>
            {
                var current = committedByPartition.GetValueOrDefault(partitionId);
                var committed = committedByPartition.ContainsKey(partitionId) ? current : (long?)null;
                var end = partitions.FirstOrDefault(partition => partition.Id == partitionId)?.EndOffset ?? 0;
                long? lag = committed is null ? null : Math.Max(0, end - committed.Value);
                return new ConsumerPartition(partitionId, committed, end, lag);
            }).ToArray();
            var totalLag = offsetViews.Sum(partition => partition.Lag ?? 0);
            groupViews.Add(new ConsumerGroup(description.GroupId, description.State.ToString(), description.Members.Count, totalLag, offsetViews));
        }

        return new TopicMetadataView(settings, groupViews.OrderBy(group => group.GroupId, StringComparer.Ordinal).ToArray(), partitions);
    }

    private static string? Decode(byte[]? value)
    {
        if (value is null)
        {
            return null;
        }

        try
        {
            return new UTF8Encoding(false, true).GetString(value);
        }
        catch (DecoderFallbackException)
        {
            return $"base64:{Convert.ToBase64String(value)}";
        }
    }

    private sealed record TopicPartitionSnapshot(Confluent.Kafka.TopicPartition TopicPartition, long Start, long End, long Low);
}
