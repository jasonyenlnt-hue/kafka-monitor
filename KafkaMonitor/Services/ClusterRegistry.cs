using System.Text.Json;
using KafkaMonitor.Models;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.Data.Sqlite;

namespace KafkaMonitor.Services;

public sealed class ClusterRegistry
{
    private readonly string _connectionString;
    private readonly string _legacyJsonPath;
    private readonly IDataProtector _protector;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly Lazy<Task> _initializeTask;

    public ClusterRegistry(IWebHostEnvironment environment, IDataProtectionProvider protectionProvider)
    {
        var dataDirectory = Path.Combine(environment.ContentRootPath, "App_Data");
        Directory.CreateDirectory(dataDirectory);
        _connectionString = new SqliteConnectionStringBuilder
        {
            DataSource = Path.Combine(dataDirectory, "kafkamonitor.db"),
            Mode = SqliteOpenMode.ReadWriteCreate,
            Cache = SqliteCacheMode.Shared
        }.ToString();
        _legacyJsonPath = Path.Combine(dataDirectory, "clusters.json");
        _protector = protectionProvider.CreateProtector("KafkaMonitor.ClusterCredentials.v1");
        _initializeTask = new Lazy<Task>(InitializeDatabaseAsync, LazyThreadSafetyMode.ExecutionAndPublication);
    }

    public async Task<IReadOnlyList<ClusterSummary>> GetClustersAsync(CancellationToken cancellationToken = default)
    {
        await EnsureInitializedAsync();
        await _gate.WaitAsync(cancellationToken);
        try
        {
            await using var connection = await OpenConnectionAsync(cancellationToken);
            await using var command = connection.CreateCommand();
            command.CommandText = "SELECT id, name, bootstrap_servers, is_demo FROM clusters ORDER BY rowid";
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            var clusters = new List<ClusterSummary>();
            while (await reader.ReadAsync(cancellationToken))
            {
                clusters.Add(new ClusterSummary(
                    reader.GetString(0),
                    reader.GetString(1),
                    reader.GetString(2),
                    reader.GetInt64(3) != 0));
            }

            return clusters;
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<ClusterConnection?> GetAsync(string id, CancellationToken cancellationToken = default)
    {
        await EnsureInitializedAsync();
        await _gate.WaitAsync(cancellationToken);
        try
        {
            await using var connection = await OpenConnectionAsync(cancellationToken);
            await using var command = connection.CreateCommand();
            command.CommandText = "SELECT id, name, bootstrap_servers, security_protocol, sasl_mechanism, username, protected_password, is_demo FROM clusters WHERE id = $id";
            command.Parameters.AddWithValue("$id", id);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            return await reader.ReadAsync(cancellationToken) ? ReadConnection(reader) : null;
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<ClusterConnection> SaveAsync(ClusterConnection connection, string password, CancellationToken cancellationToken = default)
    {
        await EnsureInitializedAsync();
        await _gate.WaitAsync(cancellationToken);
        try
        {
            await using var database = await OpenConnectionAsync(cancellationToken);
            await using var find = database.CreateCommand();
            find.CommandText = "SELECT protected_password FROM clusters WHERE id = $id";
            find.Parameters.AddWithValue("$id", connection.Id);
            var existingPassword = await find.ExecuteScalarAsync(cancellationToken) as string;

            var saved = Copy(connection);
            saved.IsDemo = false;
            saved.ProtectedPassword = string.IsNullOrWhiteSpace(password)
                ? existingPassword ?? ""
                : _protector.Protect(password);

            await using var command = database.CreateCommand();
            command.CommandText = """
                INSERT INTO clusters (id, name, bootstrap_servers, security_protocol, sasl_mechanism, username, protected_password, is_demo)
                VALUES ($id, $name, $bootstrap, $protocol, $mechanism, $username, $password, 0)
                ON CONFLICT(id) DO UPDATE SET
                    name = excluded.name,
                    bootstrap_servers = excluded.bootstrap_servers,
                    security_protocol = excluded.security_protocol,
                    sasl_mechanism = excluded.sasl_mechanism,
                    username = excluded.username,
                    protected_password = excluded.protected_password,
                    is_demo = 0
                """;
            AddConnectionParameters(command, saved);
            await command.ExecuteNonQueryAsync(cancellationToken);
            return Copy(saved);
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task DeleteAsync(string id, CancellationToken cancellationToken = default)
    {
        await EnsureInitializedAsync();
        await _gate.WaitAsync(cancellationToken);
        try
        {
            await using var connection = await OpenConnectionAsync(cancellationToken);
            await using var command = connection.CreateCommand();
            command.CommandText = "DELETE FROM clusters WHERE id = $id AND is_demo = 0";
            command.Parameters.AddWithValue("$id", id);
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        finally
        {
            _gate.Release();
        }
    }

    public string GetPassword(ClusterConnection connection)
    {
        return string.IsNullOrEmpty(connection.ProtectedPassword)
            ? ""
            : _protector.Unprotect(connection.ProtectedPassword);
    }

    private async Task InitializeDatabaseAsync()
    {
        await using var connection = await OpenConnectionAsync(CancellationToken.None);
        await using (var create = connection.CreateCommand())
        {
            create.CommandText = """
                CREATE TABLE IF NOT EXISTS clusters (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    bootstrap_servers TEXT NOT NULL,
                    security_protocol TEXT NOT NULL,
                    sasl_mechanism TEXT NOT NULL,
                    username TEXT NOT NULL,
                    protected_password TEXT NOT NULL,
                    is_demo INTEGER NOT NULL DEFAULT 0
                )
                """;
            await create.ExecuteNonQueryAsync();
        }

        await using (var count = connection.CreateCommand())
        {
            count.CommandText = "SELECT COUNT(*) FROM clusters";
            if (Convert.ToInt64(await count.ExecuteScalarAsync()) > 0)
            {
                return;
            }
        }

        var legacyClusters = File.Exists(_legacyJsonPath)
            ? JsonSerializer.Deserialize<List<ClusterConnection>>(await File.ReadAllTextAsync(_legacyJsonPath)) ?? []
            : [];

        if (legacyClusters.Count > 0)
        {
            foreach (var cluster in legacyClusters)
            {
                await using var insert = connection.CreateCommand();
                insert.CommandText = """
                    INSERT OR IGNORE INTO clusters (id, name, bootstrap_servers, security_protocol, sasl_mechanism, username, protected_password, is_demo)
                    VALUES ($id, $name, $bootstrap, $protocol, $mechanism, $username, $password, $demo)
                    """;
                AddConnectionParameters(insert, cluster);
                await insert.ExecuteNonQueryAsync();
            }
        }
        else
        {
            await using var seed = connection.CreateCommand();
            seed.CommandText = """
                INSERT INTO clusters (id, name, bootstrap_servers, security_protocol, sasl_mechanism, username, protected_password, is_demo)
                VALUES ('demo', 'Kafka 示範資料', '示範資料，不會連線至 Kafka', 'PLAINTEXT', 'SCRAM-SHA-512', '', '', 1)
                """;
            await seed.ExecuteNonQueryAsync();
        }
    }

    private Task EnsureInitializedAsync() => _initializeTask.Value;

    private async Task<SqliteConnection> OpenConnectionAsync(CancellationToken cancellationToken)
    {
        var connection = new SqliteConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);
        return connection;
    }

    private static ClusterConnection ReadConnection(SqliteDataReader reader) => new()
    {
        Id = reader.GetString(0),
        Name = reader.GetString(1),
        BootstrapServers = reader.GetString(2),
        SecurityProtocol = reader.GetString(3),
        SaslMechanism = reader.GetString(4),
        Username = reader.GetString(5),
        ProtectedPassword = reader.GetString(6),
        IsDemo = reader.GetInt64(7) != 0
    };

    private static void AddConnectionParameters(SqliteCommand command, ClusterConnection connection)
    {
        command.Parameters.AddWithValue("$id", connection.Id);
        command.Parameters.AddWithValue("$name", connection.Name);
        command.Parameters.AddWithValue("$bootstrap", connection.BootstrapServers);
        command.Parameters.AddWithValue("$protocol", connection.SecurityProtocol);
        command.Parameters.AddWithValue("$mechanism", connection.SaslMechanism);
        command.Parameters.AddWithValue("$username", connection.Username);
        command.Parameters.AddWithValue("$password", connection.ProtectedPassword);
        command.Parameters.AddWithValue("$demo", connection.IsDemo ? 1 : 0);
    }

    private static ClusterConnection Copy(ClusterConnection connection) => new()
    {
        Id = connection.Id,
        Name = connection.Name,
        BootstrapServers = connection.BootstrapServers,
        SecurityProtocol = connection.SecurityProtocol,
        SaslMechanism = connection.SaslMechanism,
        Username = connection.Username,
        ProtectedPassword = connection.ProtectedPassword,
        IsDemo = connection.IsDemo
    };
}
