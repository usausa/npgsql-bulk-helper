namespace NpgsqlBulkHelper;

using System.Collections;
using System.Globalization;
using System.Net;
using System.Net.NetworkInformation;
using System.Text.Json;

using Npgsql;

using NpgsqlTypes;

public sealed class WriterTests : DatabaseTestBase
{
    private static readonly Guid GuidValue = new("0f8fad5b-d9cb-469f-a165-70867728950e");

    private static readonly DateTime DateTimeValue = new(2026, 1, 2, 3, 4, 5, DateTimeKind.Unspecified);

    private static readonly DateTimeOffset DateTimeOffsetValue = new(2026, 1, 2, 3, 4, 5, TimeSpan.FromHours(9));

    //--------------------------------------------------------------------------------
    // Convert
    //--------------------------------------------------------------------------------

    public static TheoryData<string, object, string> ConvertValues { get; } = new()
    {
        { "boolean", true, "true" },
        { "smallint", (byte)1, "1" },
        { "smallint", (sbyte)-1, "-1" },
        { "smallint", (short)-1, "-1" },
        { "integer", (ushort)65535, "65535" },
        { "integer", 5, "5" },
        { "integer", "5", "5" },
        { "bigint", 5, "5" },
        { "bigint", UInt32.MaxValue, "4294967295" },
        { "bigint", Int64.MinValue, "-9223372036854775808" },
        { "numeric", UInt64.MaxValue, "18446744073709551615" },
        { "numeric", 1.25m, "1.25" },
        { "numeric", "1.25", "1.25" },
        { "real", 1.5f, "1.5" },
        { "double precision", 1.25d, "1.25" },
        { "double precision", 1.25m, "1.25" },
        { "text", "a", "a" },
        { "text", 'a', "a" },
        { "text", 5, "5" },
        { "varchar(2)", "ab", "ab" },
        { "bytea", new byte[] { 1, 2 }, @"\x0102" },
        { "bit(1)", true, "1" },
        { "bit(3)", new BitArray([true, false, true]), "101" },
        { "bit(3)", "101", "101" },
        { "bit varying", new BitArray([true, false]), "10" },
        { "bit varying", "10", "10" }
    };

    [Theory]
    [MemberData(nameof(ConvertValues), DisableDiscoveryEnumeration = true)]
    public async Task WriteConvertValue(string columnType, object value, string expected) =>
        Assert.Equal(expected, await WriteValueAsync(columnType, value));

    //--------------------------------------------------------------------------------
    // Guid
    //--------------------------------------------------------------------------------

    public static TheoryData<string, object> GuidValues { get; } = new()
    {
        { "uuid", GuidValue },
        { "uuid", GuidValue.ToString() },
        { "text", GuidValue },
        { "varchar(36)", GuidValue },
        { "char(36)", GuidValue }
    };

    [Theory]
    [MemberData(nameof(GuidValues), DisableDiscoveryEnumeration = true)]
    public async Task WriteGuidValue(string columnType, object value) =>
        Assert.Equal(GuidValue.ToString(), await WriteValueAsync(columnType, value));

    //--------------------------------------------------------------------------------
    // Date and time
    //--------------------------------------------------------------------------------

    public static TheoryData<string, object, string> DateTimeValues { get; } = new()
    {
        { "date", DateTimeValue, "2026-01-02" },
        { "date", DateTime.SpecifyKind(DateTimeValue, DateTimeKind.Utc), "2026-01-02" },
        { "date", DateTime.SpecifyKind(DateTimeValue, DateTimeKind.Local), "2026-01-02" },
        { "date", DateTimeOffsetValue, "2026-01-02" },
        { "date", new DateOnly(2026, 1, 2), "2026-01-02" },
        { "date", DateOnly.MaxValue, "infinity" },
        { "date", DateOnly.MinValue, "-infinity" },
        { "time", DateTimeValue, "03:04:05" },
        { "time", DateTimeOffsetValue, "03:04:05" },
        { "time", new TimeOnly(3, 4, 5), "03:04:05" },
        { "time", new TimeSpan(3, 4, 5), "03:04:05" },
        { "timetz", DateTimeValue, "03:04:05+00" },
        { "timetz", DateTimeOffsetValue, "03:04:05+09" },
        { "timetz", new TimeOnly(3, 4, 5), "03:04:05+00" },
        { "timestamp", DateTimeValue, "2026-01-02 03:04:05" },
        { "timestamp", DateTime.SpecifyKind(DateTimeValue, DateTimeKind.Utc), "2026-01-02 03:04:05" },
        { "timestamp", DateTime.SpecifyKind(DateTimeValue, DateTimeKind.Local), "2026-01-02 03:04:05" },
        { "timestamp", DateTimeOffsetValue, "2026-01-02 03:04:05" },
        { "timestamp", new DateOnly(2026, 1, 2), "2026-01-02 00:00:00" },
        { "timestamptz", DateTimeValue, "2026-01-02 03:04:05+00" },
        { "timestamptz", DateTime.SpecifyKind(DateTimeValue, DateTimeKind.Utc), "2026-01-02 03:04:05+00" },
        { "timestamptz", DateTimeOffsetValue.LocalDateTime, "2026-01-01 18:04:05+00" },
        { "timestamptz", DateTimeOffsetValue, "2026-01-01 18:04:05+00" },
        { "timestamptz", new DateOnly(2026, 1, 2), "2026-01-02 00:00:00+00" },
        { "interval", new TimeSpan(1, 2, 3), "01:02:03" },
        { "interval", new NpgsqlInterval(1, 2, 3_000_000), "1 mon 2 days 00:00:03" },
        { "text", DateTimeValue.AddTicks(1234567), "2026-01-02T03:04:05.1234567" },
        { "text", DateTime.SpecifyKind(DateTimeValue, DateTimeKind.Utc), "2026-01-02T03:04:05.0000000Z" },
        { "text", DateTime.SpecifyKind(DateTimeValue, DateTimeKind.Local), new DateTimeOffset(DateTimeValue).ToString("O", CultureInfo.InvariantCulture) },
        { "varchar(27)", DateTimeValue, "2026-01-02T03:04:05.0000000" },
        { "char(27)", DateTimeValue, "2026-01-02T03:04:05.0000000" },
        { "text", DateTimeOffsetValue, "2026-01-02T03:04:05.0000000+09:00" },
        { "text", new DateOnly(2026, 1, 2), "2026-01-02" },
        { "text", new TimeOnly(3, 4, 5), "03:04:05.0000000" },
        { "text", new TimeSpan(1, 2, 3), "01:02:03" }
    };

    [Theory]
    [MemberData(nameof(DateTimeValues), DisableDiscoveryEnumeration = true)]
    public async Task WriteDateTimeValue(string columnType, object value, string expected) =>
        Assert.Equal(expected, await WriteValueAsync(columnType, value));

    [Theory]
    [InlineData("2026-01-01T00:30:00")]
    [InlineData("2026-01-01T00:30:00Z")]
    [InlineData("2026-01-01T00:30:00+09:00")]
    [InlineData("2026-01-01T00:30:00.123456+09:00")]
    [InlineData("2026-01-01 00:30:00 +09:00")]
    [InlineData("2025-12-31T23:30:00-05:00")]
    [InlineData("2026-01-01 23:59:59.999999")]
    [InlineData("2026-01-01")]
    [InlineData("0001-01-02")]
    [InlineData("1969-12-31T23:59:59+14:00")]
    [InlineData("9999-12-31T23:59:59.999999")]
    public async Task WriteDateTimeStringSameAsPostgres(string value)
    {
        await ExecuteAsync("CREATE TABLE data (d date, t time, ts timestamp, tz timestamptz)");
        using var source = new RowDataReader(
            [("d", typeof(string)), ("t", typeof(string)), ("ts", typeof(string)), ("tz", typeof(string))],
            [[value, value, value, value]]);
        await WriteAsync("data", source);

        await ExecuteAsync($"CREATE TABLE expected AS SELECT '{value}'::timestamp::date AS d, '{value}'::timestamp::time AS t, '{value}'::timestamp AS ts, '{value}'::timestamptz AS tz");
        Assert.Equal(await RowsAsync("expected"), await RowsAsync("data"));
    }

    [Theory]
    [InlineData("time", "12:34:56+09:00", "12:34:56")]
    [InlineData("timetz", "2026-01-01T00:30:00+09:00", "00:30:00+09")]
    public async Task WriteTimeString(string columnType, string value, string expected) =>
        Assert.Equal(expected, await WriteValueAsync(columnType, value));

    //--------------------------------------------------------------------------------
    // Nullable
    //--------------------------------------------------------------------------------

    [Fact]
    public async Task WriteNullableSource()
    {
        await ExecuteAsync("CREATE TABLE data (a integer, b bigint, c text, d timestamp, e date, f time, g uuid, h interval)");
        using var source = new RowDataReader(
            [("a", typeof(int?)), ("b", typeof(int?)), ("c", typeof(DateTimeOffset?)), ("d", typeof(DateTime?)), ("e", typeof(DateOnly?)), ("f", typeof(TimeOnly?)), ("g", typeof(Guid?)), ("h", typeof(TimeSpan?))],
            [
                [1, 2, DateTimeOffsetValue, DateTimeValue, new DateOnly(2026, 1, 2), new TimeOnly(3, 4, 5), GuidValue, new TimeSpan(1, 2, 3)],
                [DBNull.Value, null!, DBNull.Value, null!, DBNull.Value, null!, DBNull.Value, null!]
            ]);

        await WriteAsync("data", source);

        Assert.Equal(
            [$"(1,2,2026-01-02T03:04:05.0000000+09:00,\"2026-01-02 03:04:05\",2026-01-02,03:04:05,{GuidValue},01:02:03)", "(,,,,,,,)"],
            await RowsAsync("data"));
    }

    //--------------------------------------------------------------------------------
    // Json
    //--------------------------------------------------------------------------------

    [Theory]
    [InlineData("json")]
    [InlineData("jsonb")]
    public async Task WriteJson(string columnType)
    {
        const string json = """{"a": 1}""";
        using var document = JsonDocument.Parse(json);

        await ExecuteAsync($"CREATE TABLE data (a {columnType}, b {columnType}, c {columnType})");
        using var source = new RowDataReader(
            [("a", typeof(string)), ("b", typeof(JsonDocument)), ("c", typeof(JsonElement))],
            [[json, document, document.RootElement]]);
        await WriteAsync("data", source);

        Assert.Equal([json, json, json], (string[])(await ScalarAsync("SELECT ARRAY[a::text, b::text, c::text] FROM data"))!);
    }

    //--------------------------------------------------------------------------------
    // Network
    //--------------------------------------------------------------------------------

    public static TheoryData<string, object, string> NetworkValues { get; } = new()
    {
        { "inet", IPAddress.Parse("10.1.2.3"), "10.1.2.3/32" },
        { "inet", new NpgsqlInet("10.1.2.3/24"), "10.1.2.3/24" },
        { "inet", "10.1.2.3", "10.1.2.3/32" },
        { "inet", "10.1.2.3/24", "10.1.2.3/24" },
        { "inet", "::1", "::1/128" },
        { "cidr", IPAddress.Parse("10.1.2.3"), "10.1.2.3/32" },
        { "cidr", IPAddress.Parse("2001:db8::1"), "2001:db8::1/128" },
        { "cidr", IPNetwork.Parse("10.0.0.0/8"), "10.0.0.0/8" },
        { "cidr", new NpgsqlInet("10.0.0.0/8"), "10.0.0.0/8" },
        { "cidr", "10.0.0.0/8", "10.0.0.0/8" },
        { "cidr", "10.1.2.3", "10.1.2.3/32" },
        { "cidr", "2001:db8::/32", "2001:db8::/32" },
        { "macaddr", PhysicalAddress.Parse("08002B010203"), "08:00:2b:01:02:03" },
        { "macaddr", "08-00-2B-01-02-03", "08:00:2b:01:02:03" },
        { "macaddr8", PhysicalAddress.Parse("08002B0102030405"), "08:00:2b:01:02:03:04:05" }
    };

    [Theory]
    [MemberData(nameof(NetworkValues), DisableDiscoveryEnumeration = true)]
    public async Task WriteNetworkValue(string columnType, object value, string expected) =>
        Assert.Equal(expected, await WriteValueAsync(columnType, value));

    [Fact]
    public async Task WriteCidrWithHostBitsIsRejectedByPostgres()
    {
        var e = await Assert.ThrowsAsync<PostgresException>(() => WriteValueAsync("cidr", "10.1.2.3/8"));
        Assert.Equal(PostgresErrorCodes.InvalidBinaryRepresentation, e.SqlState);
    }

    //--------------------------------------------------------------------------------
    // Array, geometry and range
    //--------------------------------------------------------------------------------

    public static TheoryData<string, object, string> StructuredValues { get; } = new()
    {
        { "integer[]", new[] { 1, 2 }, "{1,2}" },
        { "bigint[]", new[] { 1L, 2L }, "{1,2}" },
        { "smallint[]", new short[] { 1, 2 }, "{1,2}" },
        { "real[]", new[] { 1.5f }, "{1.5}" },
        { "double precision[]", new[] { 1.5d }, "{1.5}" },
        { "numeric[]", new[] { 1.5m }, "{1.5}" },
        { "text[]", new[] { "a", "b" }, "{a,b}" },
        { "boolean[]", new[] { true, false }, "{t,f}" },
        { "uuid[]", new[] { GuidValue }, $"{{{GuidValue}}}" },
        { "timestamp[]", new[] { DateTimeValue }, "{\"2026-01-02 03:04:05\"}" },
        { "bytea[]", new byte[][] { [1, 2] }, "{\"\\\\x0102\"}" },
        { "integer[]", new int?[] { 1, null }, "{1,NULL}" },
        { "date[]", new[] { new DateOnly(2026, 1, 2), DateOnly.MaxValue }, "{2026-01-02,infinity}" },
        { "time[]", new[] { new TimeOnly(3, 4, 5) }, "{03:04:05}" },
        { "interval[]", new[] { new TimeSpan(1, 2, 3) }, "{01:02:03}" },
        { "timestamptz[]", new[] { DateTimeOffsetValue.ToUniversalTime() }, "{\"2026-01-01 18:04:05+00\"}" },
        { "pg_lsn", new NpgsqlLogSequenceNumber(5), "0/5" },
        { "tid", new NpgsqlTid(1, 2), "(1,2)" },
        { "point", new NpgsqlPoint(1, 2), "(1,2)" },
        { "line", new NpgsqlLine(1, 2, 3), "{1,2,3}" },
        { "lseg", new NpgsqlLSeg(1, 2, 3, 4), "[(1,2),(3,4)]" },
        { "box", new NpgsqlBox(4, 3, 2, 1), "(3,4),(1,2)" },
        { "path", new NpgsqlPath([new NpgsqlPoint(1, 2), new NpgsqlPoint(3, 4)], true), "[(1,2),(3,4)]" },
        { "polygon", new NpgsqlPolygon(new NpgsqlPoint(1, 2), new NpgsqlPoint(3, 4)), "((1,2),(3,4))" },
        { "circle", new NpgsqlCircle(1, 2, 3), "<(1,2),3>" },
        { "int4range", new NpgsqlRange<int>(1, true, 5, false), "[1,5)" },
        { "int8range", new NpgsqlRange<long>(1, true, 5, false), "[1,5)" },
        { "numrange", new NpgsqlRange<decimal>(1.5m, true, 2.5m, true), "[1.5,2.5]" },
        { "tsrange", new NpgsqlRange<DateTime>(DateTimeValue, DateTimeValue.AddDays(1)), "[\"2026-01-02 03:04:05\",\"2026-01-03 03:04:05\"]" },
        { "daterange", new NpgsqlRange<DateOnly>(new DateOnly(2026, 1, 2), true, new DateOnly(2026, 1, 5), false), "[2026-01-02,2026-01-05)" }
    };

    [Theory]
    [MemberData(nameof(StructuredValues), DisableDiscoveryEnumeration = true)]
    public async Task WriteStructuredValue(string columnType, object value, string expected) =>
        Assert.Equal(expected, await WriteValueAsync(columnType, value));

    //--------------------------------------------------------------------------------
    // User defined type
    //--------------------------------------------------------------------------------

    [Fact]
    public async Task WriteEnumFromString()
    {
        await ExecuteAsync("CREATE TYPE mood AS ENUM ('sad', 'happy')");
        Assert.Equal("happy", await WriteValueAsync("mood", "happy"));
    }

    [Fact]
    public async Task WriteEnumArrayFromString()
    {
        string[] value = ["sad", "happy"];
        await ExecuteAsync("CREATE TYPE mood AS ENUM ('sad', 'happy')");
        Assert.Equal("{sad,happy}", await WriteValueAsync("mood[]", value));
    }

    [Fact]
    public async Task WriteDomainOfEnum()
    {
        await ExecuteAsync("CREATE TYPE mood AS ENUM ('sad', 'happy'); CREATE DOMAIN custom AS mood");
        Assert.Equal("happy", await WriteValueAsync("custom", "happy"));
    }

    [Fact]
    public async Task WriteDomainOfArray()
    {
        int[] value = [1, 2];
        await ExecuteAsync("CREATE DOMAIN custom AS integer[]");
        Assert.Equal("{1,2}", await WriteValueAsync("custom", value));
    }

    [Theory]
    [InlineData(Mood.Happy)]
    [InlineData("happy")]
    public async Task WriteEnumToMappedClrEnum(object value)
    {
        await ExecuteAsync("CREATE TYPE mood AS ENUM ('sad', 'happy'); CREATE TABLE data (v mood)");

        var builder = new NpgsqlDataSourceBuilder(ConnectionString);
        builder.MapEnum<Mood>("mood");
        await using var dataSource = builder.Build();
        await using var con = await dataSource.OpenConnectionAsync(TestContext.Current.CancellationToken);
        using var source = new RowDataReader([("v", value.GetType())], [[value]]);
        await new NpgsqlBulkCopy(con) { DestinationTableName = "data" }.WriteToServerAsync(source, TestContext.Current.CancellationToken);

        Assert.Equal(["(happy)"], await RowsAsync("data"));
    }

    [Theory]
    [InlineData("integer", 5, "5")]
    [InlineData("integer", "5", "5")]
    [InlineData("text", "a", "a")]
    [InlineData("timestamptz", "2026-01-02T03:04:05+09:00", "2026-01-01 18:04:05+00")]
    public async Task WriteDomain(string baseType, object value, string expected)
    {
        await ExecuteAsync($"CREATE DOMAIN custom AS {baseType}");
        Assert.Equal(expected, await WriteValueAsync("custom", value));
    }

    public static TheoryData<object, string> CitextValues { get; } = new()
    {
        { "Ab", "Ab" },
        { GuidValue, GuidValue.ToString() },
        { DateTimeValue, "2026-01-02T03:04:05.0000000" },
        { DateTimeOffsetValue, "2026-01-02T03:04:05.0000000+09:00" },
        { new DateOnly(2026, 1, 2), "2026-01-02" },
        { new TimeOnly(3, 4, 5), "03:04:05.0000000" },
        { new TimeSpan(1, 2, 3), "01:02:03" }
    };

    [Theory]
    [MemberData(nameof(CitextValues), DisableDiscoveryEnumeration = true)]
    public async Task WriteCitext(object value, string expected)
    {
        await ExecuteAsync("CREATE EXTENSION IF NOT EXISTS citext");
        Assert.Equal(expected, await WriteValueAsync("citext", value));
    }

    //--------------------------------------------------------------------------------
    // Not supported
    //--------------------------------------------------------------------------------

    public static TheoryData<string, object, string> NotSupportedValues { get; } = new()
    {
        { "time", new DateOnly(2026, 1, 1), "Writer is not supported. fieldType=[System.DateOnly], providerType=[Time]" },
        { "timetz", new DateOnly(2026, 1, 1), "Writer is not supported. fieldType=[System.DateOnly], providerType=[TimeTz]" },
        { "interval", "01:02:03", "Writer is not supported. fieldType=[System.String], providerType=[Interval]" },
        { "composite", 5, "Writer is not supported. fieldType=[System.Int32], providerType=[Unknown]" }
    };

    [Theory]
    [MemberData(nameof(NotSupportedValues), DisableDiscoveryEnumeration = true)]
    public async Task WriteNotSupportedValue(string columnType, object value, string expected)
    {
        await ExecuteAsync("CREATE TYPE composite AS (x integer)");
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => WriteValueAsync(columnType, value));
        Assert.Equal(expected, e.Message);
    }
}
