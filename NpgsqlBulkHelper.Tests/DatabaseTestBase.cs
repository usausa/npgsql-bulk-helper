namespace NpgsqlBulkHelper;

using System.Data;

using Npgsql;

public abstract class DatabaseTestBase : IAsyncLifetime
{
    private const string VariableName = "NPGSQLBULKHELPER_TEST_DB";

    private readonly string schema = $"bulk_{Guid.NewGuid():N}";

    private string setupConnectionString = string.Empty;

    protected string ConnectionString { get; private set; } = string.Empty;

    public async ValueTask InitializeAsync()
    {
        var value = Environment.GetEnvironmentVariable(VariableName);
        Assert.SkipWhen(String.IsNullOrEmpty(value), $"Environment variable is not set. name=[{VariableName}]");

        var builder = new NpgsqlConnectionStringBuilder(value)
        {
            ApplicationName = $"{schema}_setup",
            Pooling = false,
            SearchPath = $"{schema},public",
            Timezone = "UTC"
        };
        setupConnectionString = builder.ConnectionString;
        builder.ApplicationName = schema;
        ConnectionString = builder.ConnectionString;

        await ExecuteAsync($"CREATE SCHEMA {schema}");
    }

    public async ValueTask DisposeAsync()
    {
        if (!String.IsNullOrEmpty(setupConnectionString))
        {
            await ExecuteAsync($"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = '{schema}'");
            await ExecuteAsync($"DROP SCHEMA {schema} CASCADE");
        }

        GC.SuppressFinalize(this);
    }

    //--------------------------------------------------------------------------------
    // Helper
    //--------------------------------------------------------------------------------

    protected Task ExecuteAsync(string sql) => ScalarAsync(sql);

    protected async Task<object?> ScalarAsync(string sql)
    {
        await using var con = new NpgsqlConnection(setupConnectionString);
        await con.OpenAsync(TestContext.Current.CancellationToken);
        return await ScalarAsync(con, sql);
    }

    protected static async Task<object?> ScalarAsync(NpgsqlConnection con, string sql)
    {
#pragma warning disable CA2100
        await using var cmd = new NpgsqlCommand(sql, con);
#pragma warning restore CA2100
        return await cmd.ExecuteScalarAsync(TestContext.Current.CancellationToken);
    }

    protected async Task<string[]> RowsAsync(string table) =>
        (string[])(await ScalarAsync($"SELECT COALESCE(array_agg(t::text), '{{}}') FROM {table} t"))!;

    protected async Task<long> WriteAsync(string table, IDataReader source, params NpgsqlBulkCopyColumnMapping[] mappings)
    {
        await using var con = new NpgsqlConnection(ConnectionString);
        var bulkCopy = new NpgsqlBulkCopy(con) { DestinationTableName = table };
        bulkCopy.ColumnMappings.AddRange(mappings);
        return await bulkCopy.WriteToServerAsync(source, TestContext.Current.CancellationToken);
    }

    protected async Task<string?> WriteValueAsync(string columnType, object value)
    {
        await ExecuteAsync($"CREATE TABLE data (v {columnType})");
        using var source = new RowDataReader([("v", value.GetType())], [[value]]);
        await WriteAsync("data", source);
        return (string?)await ScalarAsync("SELECT v::text FROM data");
    }
}
