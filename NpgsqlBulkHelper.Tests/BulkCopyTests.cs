namespace NpgsqlBulkHelper;

using System.Data;

using Npgsql;

public sealed class BulkCopyTests : DatabaseTestBase
{
    //--------------------------------------------------------------------------------
    // Source
    //--------------------------------------------------------------------------------

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(1000)]
    public async Task WriteReturnsRowCount(int count)
    {
        await ExecuteAsync("CREATE TABLE data (id integer)");
        using var source = new RowDataReader([("id", typeof(int))], Enumerable.Range(0, count).Select(static x => new object[] { x }));

        Assert.Equal(count, await WriteAsync("data", source));
        Assert.Equal((long)count, await ScalarAsync("SELECT count(*) FROM data"));
    }

    [Fact]
    public async Task WriteFromDataTable()
    {
        await ExecuteAsync("CREATE TABLE data (id integer, name text)");
        using var table = CreateTable();

        await using var con = new NpgsqlConnection(ConnectionString);
        Assert.Equal(2, await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(table, TestContext.Current.CancellationToken));

        Assert.Equal(["(1,a)", "(2,)"], await RowsAsync("data"));
    }

    [Fact]
    public async Task WriteFromDataTableSkipsDeletedRows()
    {
        await ExecuteAsync("CREATE TABLE data (id integer, name text)");
        using var table = CreateTable();
        table.Rows.Add(3, "c");
        table.Rows.Add(4, "d");
        table.AcceptChanges();
        table.Rows[0].Delete();
        table.Rows[1]["Name"] = "b";
        table.Rows[3].Delete();
        table.Rows.Add(5, "e");

        await using var con = new NpgsqlConnection(ConnectionString);
        Assert.Equal(3, await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(table, TestContext.Current.CancellationToken));

        Assert.Equal(["(2,b)", "(3,c)", "(5,e)"], await RowsAsync("data"));
    }

    [Fact]
    public async Task WriteFromDbDataReader()
    {
        await ExecuteAsync("CREATE TABLE data (id integer, name text)");
        using var table = CreateTable();
        await using var source = table.CreateDataReader();

        Assert.Equal(2, await WriteAsync("data", source));

        Assert.Equal(["(1,a)", "(2,)"], await RowsAsync("data"));
    }

    [Fact]
    public async Task WriteFromNpgsqlDataReader()
    {
        const string columns = "a bit(1), b bit(3), c bit varying, d date, e time, f timetz, g timestamptz, h interval, i inet, j cidr, k macaddr, l uuid, m \"char\", n oid, o integer[], p text[], q date[], r integer[][], s int4multirange, t tsvector, u tsquery, v tid, w pg_lsn, x hstore";
        await ExecuteAsync("CREATE EXTENSION IF NOT EXISTS hstore");
        await ExecuteAsync($"CREATE TABLE source ({columns}); CREATE TABLE data ({columns})");
        await ExecuteAsync("INSERT INTO source VALUES (B'1', B'101', B'10', '2026-01-02', '03:04:05', '03:04:05+09', '2026-01-02 03:04:05+00', '1 day 02:03:04', '10.1.2.3', '10.0.0.0/8', '08:00:2b:01:02:03', '0f8fad5b-d9cb-469f-a165-70867728950e', 'x', 5, '{1,2}', '{a}', '{2026-01-02}', '{{1,2},{3,4}}', '{[1,5)}', 'a', 'a & b', '(1,2)', '0/5', 'a=>1')");
        await ExecuteAsync("INSERT INTO source (d, g) VALUES ('infinity', '-infinity')");

        await using var con = new NpgsqlConnection(ConnectionString);
        await con.OpenAsync(TestContext.Current.CancellationToken);
        await using var cmd = new NpgsqlCommand("SELECT * FROM source", con);
        await using var source = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);

        Assert.Equal(2, await WriteAsync("data", source));

        Assert.Equal(await RowsAsync("source"), await RowsAsync("data"));
    }

    //--------------------------------------------------------------------------------
    // Connection
    //--------------------------------------------------------------------------------

    [Theory]
    [InlineData(false, ConnectionState.Closed)]
    [InlineData(true, ConnectionState.Open)]
    public async Task WriteKeepsConnectionState(bool open, ConnectionState expected)
    {
        await ExecuteAsync("CREATE TABLE data (id integer, name text)");
        using var table = CreateTable();

        await using var con = new NpgsqlConnection(ConnectionString);
        if (open)
        {
            await con.OpenAsync(TestContext.Current.CancellationToken);
        }

        await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(table, TestContext.Current.CancellationToken);

        Assert.Equal(expected, con.State);
    }

    [Theory]
    [InlineData(false, ConnectionState.Closed)]
    [InlineData(true, ConnectionState.Open)]
    public async Task WriteKeepsConnectionStateWhenServerRejects(bool open, ConnectionState expected)
    {
        await ExecuteAsync("CREATE TABLE data (id integer PRIMARY KEY, name text)");
        using var table = CreateTable();
        table.Rows.Add(1, "duplicate");

        await using var con = new NpgsqlConnection(ConnectionString);
        if (open)
        {
            await con.OpenAsync(TestContext.Current.CancellationToken);
        }

        var bulkCopy = new NpgsqlBulkCopy(con) { DestinationTableName = "data" };
        var e = await Assert.ThrowsAsync<PostgresException>(async () => await bulkCopy.WriteToServerAsync(table, TestContext.Current.CancellationToken));

        Assert.Equal(PostgresErrorCodes.UniqueViolation, e.SqlState);
        Assert.Equal(expected, con.State);
        Assert.Empty(await RowsAsync("data"));

        table.Rows.RemoveAt(2);
        Assert.Equal(2, await bulkCopy.WriteToServerAsync(table, TestContext.Current.CancellationToken));
    }

    [Theory]
    [InlineData(1, null, true)]
    [InlineData(30, 1, true)]
    [InlineData(1, 0, false)]
    [InlineData(1, 30, false)]
    public async Task WriteWithTimeout(int commandTimeout, int? timeout, bool expired)
    {
        await ExecuteAsync("CREATE TABLE data (id integer)");
        await ExecuteAsync("CREATE FUNCTION wait() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_sleep(3); RETURN NEW; END'");
        await ExecuteAsync("CREATE TRIGGER wait BEFORE INSERT ON data FOR EACH ROW EXECUTE FUNCTION wait()");
        using var source = new RowDataReader([("id", typeof(int))], [[1]]);

        await using var con = new NpgsqlConnection($"{ConnectionString};Command Timeout={commandTimeout}");
        var bulkCopy = new NpgsqlBulkCopy(con) { DestinationTableName = "data", BulkCopyTimeout = timeout };
        if (expired)
        {
            var e = await Assert.ThrowsAsync<NpgsqlException>(async () => await bulkCopy.WriteToServerAsync(source, TestContext.Current.CancellationToken));
            Assert.IsType<TimeoutException>(e.InnerException);
        }
        else
        {
            Assert.Equal(1, await bulkCopy.WriteToServerAsync(source, TestContext.Current.CancellationToken));
        }
    }

    [Fact]
    public async Task WriteToQuotedName()
    {
        await ExecuteAsync("CREATE TABLE \"Data \"\"1\"\"\" (\"Id\" integer, \"select\" text)");
        using var table = CreateTable();
        await using var source = table.CreateDataReader();

        await WriteAsync("Data \"1\"", source);

        Assert.Equal(["(1,a)", "(2,)"], await RowsAsync("\"Data \"\"1\"\"\""));
    }

    [Fact]
    public async Task WriteWithSinglePooledConnection()
    {
        await ExecuteAsync("CREATE TABLE data (id integer, name text)");
        using var table = CreateTable();

        var builder = new NpgsqlConnectionStringBuilder(ConnectionString) { Pooling = true, MaxPoolSize = 1, Timeout = 3 };
        await using var dataSource = NpgsqlDataSource.Create(builder);
        await using var con = await dataSource.OpenConnectionAsync(TestContext.Current.CancellationToken);

        Assert.Equal(2, await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(table, TestContext.Current.CancellationToken));
    }

    [Theory]
    [InlineData("integer", "bigint", "1")]
    [InlineData("bigint", "double precision", "1")]
    public async Task WriteAfterAlterTypeWithAutoPrepare(string before, string after, string expected)
    {
        await ExecuteAsync($"CREATE TABLE data (v {before})");

        await using var con = new NpgsqlConnection($"{ConnectionString};Max Auto Prepare=10");
        await con.OpenAsync(TestContext.Current.CancellationToken);
        for (var i = 0; i < 10; i++)
        {
            await WriteOneAsync(con);
        }

        await ExecuteAsync($"TRUNCATE data; ALTER TABLE data ALTER v TYPE {after}");
        await WriteOneAsync(con);

        Assert.Equal(expected, await ScalarAsync("SELECT v::text FROM data"));
    }

    private static async Task WriteOneAsync(NpgsqlConnection con)
    {
        using var source = new RowDataReader([("v", typeof(int))], [[1]]);
        await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(source, TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData(1, null, true)]
    [InlineData(1, 0, false)]
    [InlineData(1, 30, false)]
    [InlineData(1, Int32.MaxValue, false)]
    [InlineData(30, 1, true)]
    public async Task WriteToLockedTableWithTimeout(int commandTimeout, int? timeout, bool expired)
    {
        await ExecuteAsync("CREATE TABLE data (id integer, name text)");
        using var table = CreateTable();

        await using var other = new NpgsqlConnection(ConnectionString);
        await other.OpenAsync(TestContext.Current.CancellationToken);
        await using var transaction = await other.BeginTransactionAsync(TestContext.Current.CancellationToken);
        await ScalarAsync(other, "LOCK TABLE data IN ACCESS EXCLUSIVE MODE");

        await using var con = new NpgsqlConnection($"{ConnectionString};Command Timeout={commandTimeout}");
        await con.OpenAsync(TestContext.Current.CancellationToken);
        var task = new NpgsqlBulkCopy(con) { DestinationTableName = "data", BulkCopyTimeout = timeout }.WriteToServerAsync(table, TestContext.Current.CancellationToken).AsTask();
        await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken));
        await transaction.RollbackAsync(TestContext.Current.CancellationToken);

        if (expired)
        {
            var exception = await Assert.ThrowsAsync<NpgsqlException>(() => task);
            Assert.IsType<TimeoutException>(exception.InnerException);
        }
        else
        {
            Assert.Equal(2, await task);
        }

        Assert.Equal(expired ? 0L : 2L, await ScalarAsync(con, "SELECT count(*) FROM data"));
    }

    [Fact]
    public async Task NegativeTimeoutIsRejected()
    {
        await using var con = new NpgsqlConnection(ConnectionString);
        var bulkCopy = new NpgsqlBulkCopy(con) { BulkCopyTimeout = 1 };

        Assert.Throws<ArgumentOutOfRangeException>(() => bulkCopy.BulkCopyTimeout = -1);
        Assert.Equal(1, bulkCopy.BulkCopyTimeout);
    }

    [Fact]
    public async Task WriteWithMaxTimeout()
    {
        await ExecuteAsync("CREATE TABLE data (id integer, name text)");
        using var table = CreateTable();

        await using var con = new NpgsqlConnection(ConnectionString);
        await con.OpenAsync(TestContext.Current.CancellationToken);
        await new NpgsqlBulkCopy(con) { DestinationTableName = "data", BulkCopyTimeout = Int32.MaxValue }.WriteToServerAsync(table, TestContext.Current.CancellationToken);

        Assert.Equal(2L, await ScalarAsync(con, "SELECT count(*) FROM data"));
    }

    [Fact]
    public async Task ConnectionIsUsableWhenConversionFails()
    {
        await ExecuteAsync("CREATE TABLE data (id integer)");
        using var source = new RowDataReader([("id", typeof(string))], [["1"], ["x"]]);

        await using var con = new NpgsqlConnection(ConnectionString);
        await con.OpenAsync(TestContext.Current.CancellationToken);
        await Assert.ThrowsAsync<FormatException>(async () => await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(source, TestContext.Current.CancellationToken));

        Assert.Equal(0L, await ScalarAsync(con, "SELECT count(*) FROM data"));
    }

    //--------------------------------------------------------------------------------
    // Transaction
    //--------------------------------------------------------------------------------

    [Theory]
    [InlineData(true, 2)]
    [InlineData(false, 1)]
    public async Task WriteAfterTruncateInTransaction(bool commit, long expected)
    {
        await ExecuteAsync("CREATE TABLE data (key serial, id integer, name text DEFAULT 'x'); INSERT INTO data (id) VALUES (0)");
        using var table = CreateTable();

        await using var con = new NpgsqlConnection($"{ConnectionString};Command Timeout=5");
        await con.OpenAsync(TestContext.Current.CancellationToken);
        await using (var transaction = await con.BeginTransactionAsync(TestContext.Current.CancellationToken))
        {
            await ScalarAsync(con, "TRUNCATE data");
            var bulkCopy = new NpgsqlBulkCopy(con) { DestinationTableName = "data" };
            bulkCopy.AddMapping("Id", "id");
            Assert.Equal(2, await bulkCopy.WriteToServerAsync(table, TestContext.Current.CancellationToken));

            if (commit)
            {
                await transaction.CommitAsync(TestContext.Current.CancellationToken);
            }
        }

        Assert.Equal(expected, await ScalarAsync("SELECT count(*) FROM data"));
    }

    [Fact]
    public async Task WriteAfterConnectionBrokenInTransaction()
    {
        await ExecuteAsync("CREATE TABLE data (id integer, name text)");
        using var table = CreateTable();

        await using var con = new NpgsqlConnection(ConnectionString);
        await con.OpenAsync(TestContext.Current.CancellationToken);
        await using var transaction = await con.BeginTransactionAsync(TestContext.Current.CancellationToken);
        await Assert.ThrowsAnyAsync<NpgsqlException>(() => ScalarAsync(con, "SELECT pg_terminate_backend(pg_backend_pid())"));

        var bulkCopy = new NpgsqlBulkCopy(con) { DestinationTableName = "data" };
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await bulkCopy.WriteToServerAsync(table, TestContext.Current.CancellationToken));
        Assert.Equal(0L, await ScalarAsync("SELECT count(*) FROM data"));

        await con.CloseAsync();
        Assert.Equal(2, await bulkCopy.WriteToServerAsync(table, TestContext.Current.CancellationToken));
        Assert.Equal(2L, await ScalarAsync("SELECT count(*) FROM data"));
    }

    [Fact]
    public async Task WriteAfterAlterTypeInTransaction()
    {
        await ExecuteAsync("CREATE TABLE data (v bigint)");
        using var source = new RowDataReader([("v", typeof(long))], [[1L]]);

        await using var con = new NpgsqlConnection(ConnectionString);
        await con.OpenAsync(TestContext.Current.CancellationToken);
        await using var transaction = await con.BeginTransactionAsync(TestContext.Current.CancellationToken);
        await ScalarAsync(con, "ALTER TABLE data ALTER v TYPE double precision");
        await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(source, TestContext.Current.CancellationToken);

        Assert.Equal(1d, await ScalarAsync(con, "SELECT v FROM data"));
    }

    [Fact]
    public async Task WriteToTemporaryTable()
    {
        using var table = CreateTable();

        await using var con = new NpgsqlConnection(ConnectionString);
        await con.OpenAsync(TestContext.Current.CancellationToken);
        await ScalarAsync(con, "CREATE TEMP TABLE data (id serial, name text)");
        await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(table, TestContext.Current.CancellationToken);

        Assert.Equal(2L, await ScalarAsync(con, "SELECT count(*) FROM data"));
    }

    //--------------------------------------------------------------------------------
    // Mapping
    //--------------------------------------------------------------------------------

    [Fact]
    public async Task WriteWithMappingUsesDefaultForOtherColumns()
    {
        await ExecuteAsync("CREATE TYPE composite AS (x integer); CREATE TABLE data (id serial, x integer DEFAULT 99, c composite, name text, g integer GENERATED ALWAYS AS (x + 1) STORED)");
        using var table = CreateTable();
        await using var source = table.CreateDataReader();

        await WriteAsync("data", source, new NpgsqlBulkCopyColumnMapping("Name", "name"));

        Assert.Equal(["(1,99,,a,100)", "(2,99,,,100)"], await RowsAsync("data"));
    }

    [Fact]
    public async Task WriteWithNameMapping()
    {
        await ExecuteAsync("CREATE TABLE data (name text, id integer)");
        using var table = CreateTable();
        await using var source = table.CreateDataReader();

        await WriteAsync("data", source, new NpgsqlBulkCopyColumnMapping("Id", "id"), new NpgsqlBulkCopyColumnMapping("Name", "name"));

        Assert.Equal(["(a,1)", "(,2)"], await RowsAsync("data"));
    }

    [Fact]
    public async Task WriteWithOrdinalMapping()
    {
        await ExecuteAsync("CREATE TABLE data (x integer, name text, id integer)");
        using var table = CreateTable();
        await using var source = table.CreateDataReader();

        await WriteAsync("data", source, new NpgsqlBulkCopyColumnMapping(1, 1), new NpgsqlBulkCopyColumnMapping(0, 2));

        Assert.Equal(["(,a,1)", "(,,2)"], await RowsAsync("data"));
    }

    [Fact]
    public async Task WriteWithAddMapping()
    {
        await ExecuteAsync("CREATE TABLE data (x integer, a integer, b integer, c text, d text)");
        using var table = CreateTable();

        await using var con = new NpgsqlConnection(ConnectionString);
        var bulkCopy = new NpgsqlBulkCopy(con) { DestinationTableName = "data" };
        bulkCopy.AddMapping(0, 1);
        bulkCopy.AddMapping(0, "b");
        bulkCopy.AddMapping("Name", 3);
        bulkCopy.AddMapping("Name", "d");
        await bulkCopy.WriteToServerAsync(table, TestContext.Current.CancellationToken);

        Assert.Equal(["(,1,1,a,a)", "(,2,2,,)"], await RowsAsync("data"));
    }

    [Theory]
    [InlineData("Nmae", "name", "Source column is not found. name=[Nmae]")]
    [InlineData("Name", "nmae", "Destination column is not found. name=[nmae]")]
    public async Task WriteWithUnknownColumn(string source, string destination, string expected)
    {
        await ExecuteAsync("CREATE TABLE data (id integer, name text)");
        using var table = CreateTable();

        await using var con = new NpgsqlConnection(ConnectionString);
        var bulkCopy = new NpgsqlBulkCopy(con) { DestinationTableName = "data" };
        bulkCopy.ColumnMappings.Add(new NpgsqlBulkCopyColumnMapping(source, destination));

        var e = await Assert.ThrowsAsync<InvalidOperationException>(async () => await bulkCopy.WriteToServerAsync(table, TestContext.Current.CancellationToken));
        Assert.Equal(expected, e.Message);
        Assert.Empty(await RowsAsync("data"));
    }

    //--------------------------------------------------------------------------------
    // Helper
    //--------------------------------------------------------------------------------

    private static DataTable CreateTable()
    {
        var table = new DataTable();
        table.Columns.Add("Id", typeof(int));
        table.Columns.Add("Name", typeof(string));
        table.Rows.Add(1, "a");
        table.Rows.Add(2, DBNull.Value);
        return table;
    }
}
