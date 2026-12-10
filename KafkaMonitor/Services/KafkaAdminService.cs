using Confluent.Kafka;
using KafkaMonitor.Models;

namespace KafkaMonitor.Services;

public sealed class KafkaAdminService(ClusterRegistry registry)
{
    public async Task<string> TestConnectionAsync(ClusterConnection cluster, CancellationToken cancellationToken = default)
    {
        if (cluster.IsDemo)
        {
            return "示範資料已就緒，尚未連線至 Kafka。";
        }

        return await Task.Run(() =>
        {
            using var admin = new AdminClientBuilder(BuildConfig(cluster)).Build();
            var metadata = admin.GetMetadata(TimeSpan.FromSeconds(8));
            cancellationToken.ThrowIfCancellationRequested();
            return $"連線成功，已取得 {metadata.Brokers.Count} 個 Broker 的 Metadata。";
        }, cancellationToken);
    }

    public async Task<IReadOnlyList<KafkaTopic>> ListTopicsAsync(ClusterConnection cluster, CancellationToken cancellationToken = default)
    {
        if (cluster.IsDemo)
        {
            return DemoKafkaData.Topics
                .Select((name, index) => new KafkaTopic(name, index == 0 ? 3 : 6))
                .ToArray();
        }

        return await Task.Run<IReadOnlyList<KafkaTopic>>(() =>
        {
            using var admin = new AdminClientBuilder(BuildConfig(cluster)).Build();
            var metadata = admin.GetMetadata(TimeSpan.FromSeconds(8));
            cancellationToken.ThrowIfCancellationRequested();

            return metadata.Topics
                .Where(topic => topic.Error.Code == ErrorCode.NoError)
                .Select(topic => new KafkaTopic(topic.Topic, topic.Partitions.Count))
                .OrderBy(topic => topic.Name, StringComparer.Ordinal)
                .ToArray();
        }, cancellationToken);
    }

    public ClientConfig BuildConfig(ClusterConnection cluster)
    {
        var config = new ClientConfig
        {
            BootstrapServers = cluster.BootstrapServers,
            SecurityProtocol = cluster.SecurityProtocol switch
            {
                "SSL" => SecurityProtocol.Ssl,
                "SASL_SSL" => SecurityProtocol.SaslSsl,
                "SASL_PLAINTEXT" => SecurityProtocol.SaslPlaintext,
                _ => SecurityProtocol.Plaintext
            }
        };

        if (cluster.SecurityProtocol.StartsWith("SASL", StringComparison.Ordinal))
        {
            config.SaslMechanism = cluster.SaslMechanism switch
            {
                "PLAIN" => SaslMechanism.Plain,
                "SCRAM-SHA-256" => SaslMechanism.ScramSha256,
                _ => SaslMechanism.ScramSha512
            };
            config.SaslUsername = cluster.Username;
            config.SaslPassword = registry.GetPassword(cluster);
        }

        return config;
    }
}
