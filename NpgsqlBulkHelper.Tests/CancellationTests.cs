namespace NpgsqlBulkHelper;

using System.Data;
using System.Diagnostics;

using Npgsql;

public sealed class CancellationTests : DatabaseTestBase
{
    [Theory]
    [InlineData("text", false)]
    [InlineData("text", true)]
    [InlineData("bytea", false)]
    [InlineData("jsonb", false)]
    public async Task CancelWhileServerIsBusy(string columnType, bool open)
    {
        await ExecuteAsync($"CREATE TABLE data (v {columnType})");
        await ExecuteAsync("CREATE FUNCTION wait() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_sleep(60); RETURN NEW; END'");
        await ExecuteAsync("CREATE TRIGGER wait BEFORE INSERT ON data FOR EACH ROW EXECUTE FUNCTION wait()");

        object value = columnType == "bytea" ? new byte[100000] : $"\"{new string('x', 100000)}\"";
        using var source = new RowDataReader([("v", value.GetType())], Enumerable.Repeat(new[] { value }, 1000));

        await using var con = new NpgsqlConnection(ConnectionString);
        if (open)
        {
            await con.OpenAsync(TestContext.Current.CancellationToken);
        }

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(1));
        var watch = Stopwatch.StartNew();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(source, cts.Token));
        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(30));

        await con.CloseAsync();
        await con.OpenAsync(TestContext.Current.CancellationToken);
        Assert.Equal(1, await ScalarAsync(con, "SELECT 1"));
    }

    [Fact]
    public async Task CancelBetweenRowsKeepsConnection()
    {
        await ExecuteAsync("CREATE TABLE data (id integer)");

        using var cts = new CancellationTokenSource();
        using var source = new RowDataReader([("id", typeof(int))], Rows(cts));

        await using var con = new NpgsqlConnection(ConnectionString);
        await con.OpenAsync(TestContext.Current.CancellationToken);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(source, cts.Token));

        Assert.Equal(ConnectionState.Open, con.State);
        Assert.Equal(0L, await ScalarAsync(con, "SELECT count(*) FROM data"));
    }

    [Theory]
    [InlineData(500, ConnectionState.Closed)]
    [InlineData(-1, ConnectionState.Closed)]
    [InlineData(0, ConnectionState.Open)]
    public async Task CancelBetweenRowsWhileServerIsBusy(int cancellationTimeout, ConnectionState expected)
    {
        await ExecuteAsync("CREATE TABLE data (v text)");
        await ExecuteAsync("CREATE FUNCTION wait() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_sleep(3); RETURN NEW; END'");
        await ExecuteAsync("CREATE TRIGGER wait BEFORE INSERT ON data FOR EACH ROW EXECUTE FUNCTION wait()");

        using var cts = new CancellationTokenSource();
        using var source = new RowDataReader([("v", typeof(string))], LargeRows(cts.Cancel));

        await using var con = new NpgsqlConnection($"{ConnectionString};Cancellation Timeout={cancellationTimeout}");
        await con.OpenAsync(TestContext.Current.CancellationToken);
        var exception = await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await new NpgsqlBulkCopy(con) { DestinationTableName = "data", BulkCopyTimeout = 0 }.WriteToServerAsync(source, cts.Token));

        Assert.Equal(cts.Token, exception.CancellationToken);
        Assert.Equal(expected, con.State);
    }

    [Fact]
    public async Task SourceErrorWhileServerIsBusyKeepsConnection()
    {
        await ExecuteAsync("CREATE TABLE data (v text)");
        await ExecuteAsync("CREATE FUNCTION wait() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_sleep(3); RETURN NEW; END'");
        await ExecuteAsync("CREATE TRIGGER wait BEFORE INSERT ON data FOR EACH ROW EXECUTE FUNCTION wait()");
        using var source = new RowDataReader([("v", typeof(string))], LargeRows(static () => throw new IOException()));

        await using var con = new NpgsqlConnection($"{ConnectionString};Cancellation Timeout=500");
        await con.OpenAsync(TestContext.Current.CancellationToken);
        await Assert.ThrowsAsync<IOException>(async () => await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(source, TestContext.Current.CancellationToken));

        Assert.Equal(ConnectionState.Open, con.State);
    }

    [Theory]
    [InlineData(500, ConnectionState.Closed)]
    [InlineData(-1, ConnectionState.Closed)]
    [InlineData(0, ConnectionState.Open)]
    public async Task CancelAfterSourceErrorWhileServerIsBusy(int cancellationTimeout, ConnectionState expected)
    {
        await ExecuteAsync("CREATE TABLE data (v text)");
        await ExecuteAsync("CREATE FUNCTION wait() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_sleep(3); RETURN NEW; END'");
        await ExecuteAsync("CREATE TRIGGER wait BEFORE INSERT ON data FOR EACH ROW EXECUTE FUNCTION wait()");

        using var cts = new CancellationTokenSource();
        using var source = new RowDataReader([("v", typeof(string))], FailedRows(cts));

        await using var con = new NpgsqlConnection($"{ConnectionString};Cancellation Timeout={cancellationTimeout}");
        await con.OpenAsync(TestContext.Current.CancellationToken);
        await Assert.ThrowsAsync<IOException>(async () => await new NpgsqlBulkCopy(con) { DestinationTableName = "data", BulkCopyTimeout = 0 }.WriteToServerAsync(source, cts.Token));

        Assert.True(cts.IsCancellationRequested);
        Assert.Equal(expected, con.State);
    }

    [Fact]
    public async Task CancelBetweenRowsWhileServerIsBusyKeepsHostAvailable()
    {
        await ExecuteAsync("CREATE TABLE data (v text)");
        await ExecuteAsync("CREATE FUNCTION wait() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_sleep(3); RETURN NEW; END'");
        await ExecuteAsync("CREATE TRIGGER wait BEFORE INSERT ON data FOR EACH ROW EXECUTE FUNCTION wait()");

        using var cts = new CancellationTokenSource();
        using var source = new RowDataReader([("v", typeof(string))], LargeRows(cts.Cancel));

        var builder = new NpgsqlDataSourceBuilder(ConnectionString);
        builder.ConnectionStringBuilder.Host = $"{builder.ConnectionStringBuilder.Host}:{builder.ConnectionStringBuilder.Port},127.0.0.1:1";
        builder.ConnectionStringBuilder.Pooling = true;
        builder.ConnectionStringBuilder.Timeout = 3;
        builder.ConnectionStringBuilder.CancellationTimeout = 500;
        await using var dataSource = builder.BuildMultiHost();
        await using (var con = await dataSource.OpenConnectionAsync(TargetSessionAttributes.Primary, TestContext.Current.CancellationToken))
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(source, cts.Token));
        }

        await using var next = await dataSource.OpenConnectionAsync(TargetSessionAttributes.Primary, TestContext.Current.CancellationToken);
        Assert.Equal(1, await ScalarAsync(next, "SELECT 1"));
    }

    [Fact]
    public async Task CancelAfterServerErrorKeepsServerError()
    {
        await ExecuteAsync("CREATE TABLE data (id integer PRIMARY KEY)");
        await ExecuteAsync("INSERT INTO data VALUES (1)");

        using var cts = new CancellationTokenSource();
        using var source = new RowDataReader([("id", typeof(int))], [[1]]);
        using var loggerFactory = new CallbackLoggerFactory("BinaryCopyOperationCompleted", cts.Cancel);

        await using var dataSource = new NpgsqlDataSourceBuilder(ConnectionString).UseLoggerFactory(loggerFactory).Build();
        await using var con = await dataSource.OpenConnectionAsync(TestContext.Current.CancellationToken);
        var exception = await Assert.ThrowsAsync<PostgresException>(async () => await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(source, cts.Token));

        Assert.True(cts.IsCancellationRequested);
        Assert.Equal(PostgresErrorCodes.UniqueViolation, exception.SqlState);
        Assert.Equal(1L, await ScalarAsync(con, "SELECT count(*) FROM data"));
    }

    [Fact]
    public async Task SourceErrorAfterServerErrorKeepsConnection()
    {
        await ExecuteAsync("CREATE TABLE data (v text CHECK (length(v) < 10))");
        using var source = new RowDataReader([("v", typeof(string))], LargeRows(static () => throw new IOException()));

        await using var con = new NpgsqlConnection(ConnectionString);
        await con.OpenAsync(TestContext.Current.CancellationToken);
        await Assert.ThrowsAsync<IOException>(async () => await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(source, TestContext.Current.CancellationToken));

        Assert.Equal(ConnectionState.Open, con.State);
        Assert.Equal(0L, await ScalarAsync(con, "SELECT count(*) FROM data"));
    }

    private static IEnumerable<object[]> LargeRows(Action action)
    {
        yield return [new string('x', 10000)];
        yield return [new string('x', 10000)];
        action();
        yield return [new string('x', 10000)];
    }

    private static IEnumerable<object[]> FailedRows(CancellationTokenSource cts)
    {
        yield return [new string('x', 10000)];
        yield return [new string('x', 10000)];
        cts.CancelAfter(500);
        throw new IOException();
    }

    private static IEnumerable<object[]> Rows(CancellationTokenSource cts)
    {
        for (var i = 0; i < 10; i++)
        {
            if (i == 5)
            {
                cts.Cancel();
            }

            yield return [i];
        }
    }
}
