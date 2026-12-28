namespace NpgsqlBulkHelper;

using Npgsql;

using NpgsqlTypes;

public sealed class CustomWriterTests : DatabaseTestBase
{
    [Fact]
    public async Task RegisterDelegateWriter()
    {
        NpgsqlBulkCopy.RegisterWriter<Mood>(NpgsqlDbType.Text, static x => $"<{x}>");
        try
        {
            Assert.Equal("<Happy>", await WriteValueAsync("text", Mood.Happy));
        }
        finally
        {
            Assert.True(NpgsqlBulkCopy.UnregisterWriter(typeof(Mood), NpgsqlDbType.Text));
        }
    }

    [Fact]
    public async Task CustomWriterReceivesCancellationToken()
    {
        await ExecuteAsync("CREATE TABLE data (v bigint)");
        using var cts = new CancellationTokenSource();
        using var source = new RowDataReader([("v", typeof(Mood))], [[Mood.Happy]]);
        var writer = new MoodWriter();
        NpgsqlBulkCopy.RegisterWriter(typeof(Mood), NpgsqlDbType.Bigint, writer);
        try
        {
            await using var con = new NpgsqlConnection(ConnectionString);
            await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(source, cts.Token);
        }
        finally
        {
            Assert.True(NpgsqlBulkCopy.UnregisterWriter(typeof(Mood), NpgsqlDbType.Bigint));
        }

        Assert.Equal(cts.Token, writer.CancellationToken);
        Assert.Equal(["(1)"], await RowsAsync("data"));
    }

    [Fact]
    public async Task ClearCustomWriters()
    {
        NpgsqlBulkCopy.RegisterWriter<Mood>(NpgsqlDbType.Point, static _ => new NpgsqlPoint(1, 2));
        NpgsqlBulkCopy.ClearCustomWriters();

        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => WriteValueAsync("point", Mood.Happy));
        Assert.Equal("Writer is not supported. fieldType=[NpgsqlBulkHelper.Mood], providerType=[Point]", e.Message);
    }

    private sealed class MoodWriter : IColumnWriter
    {
        public CancellationToken CancellationToken { get; private set; }

        public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken)
        {
            CancellationToken = cancellationToken;
            return writer.WriteAsync((long)(Mood)value, providerType, cancellationToken);
        }
    }
}
