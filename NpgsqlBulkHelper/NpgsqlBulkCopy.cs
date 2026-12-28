namespace NpgsqlBulkHelper;

using System.Collections;
using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Net;
using System.Net.NetworkInformation;
using System.Text.Json;

using Npgsql;

using NpgsqlTypes;

#pragma warning disable CA1002
public sealed class NpgsqlBulkCopy
{
    private static readonly Dictionary<Type, IColumnWriter> ConvertWriters = [];

    private static readonly Dictionary<Type, IColumnWriter> SameTypeWriters = [];

    private static readonly Dictionary<Type, IColumnWriter> ArrayWriters = [];

    private static readonly Dictionary<Type, IColumnWriter> RangeWriters = [];

    private static readonly ConcurrentDictionary<(Type FieldType, NpgsqlDbType ProviderType), IColumnWriter> CustomWriters = new();

    private static int sequence;

    private readonly NpgsqlConnection con;

    public string? DestinationTableName { get; set; }

    public int? BulkCopyTimeout
    {
        get;
        set
        {
            ArgumentOutOfRangeException.ThrowIfNegative(value ?? 0, nameof(value));
            field = value;
        }
    }

    public List<NpgsqlBulkCopyColumnMapping> ColumnMappings { get; } = [];

    static NpgsqlBulkCopy()
    {
        // Same writers
        SameTypeWriters[typeof(byte[])] = SameTypeWriter<byte[]>.Instance;
        SameTypeWriters[typeof(DateTimeOffset)] = SameTypeWriter<DateTimeOffset>.Instance;

        // Convert writers
        ConvertWriters[typeof(bool)] = new ConvertWriter<bool>();
        ConvertWriters[typeof(char)] = new ConvertWriter<char>();
        ConvertWriters[typeof(short)] = new ConvertWriter<short>();
        ConvertWriters[typeof(int)] = new ConvertWriter<int>();
        ConvertWriters[typeof(uint)] = new ConvertWriter<uint>();
        ConvertWriters[typeof(long)] = new ConvertWriter<long>();
        ConvertWriters[typeof(ulong)] = new ConvertWriter<ulong>();
        ConvertWriters[typeof(float)] = new ConvertWriter<float>();
        ConvertWriters[typeof(double)] = new ConvertWriter<double>();
        ConvertWriters[typeof(decimal)] = new ConvertWriter<decimal>();
        ConvertWriters[typeof(DateTime)] = new ConvertWriter<DateTime>();
        ConvertWriters[typeof(Guid)] = new ConvertWriter<Guid>();
        ConvertWriters[typeof(string)] = new ConvertWriter<string>();

        // Array writers
        ArrayWriters[typeof(int[])] = ArrayWriter<int>.Instance;
        ArrayWriters[typeof(long[])] = ArrayWriter<long>.Instance;
        ArrayWriters[typeof(short[])] = ArrayWriter<short>.Instance;
        ArrayWriters[typeof(float[])] = ArrayWriter<float>.Instance;
        ArrayWriters[typeof(double[])] = ArrayWriter<double>.Instance;
        ArrayWriters[typeof(decimal[])] = ArrayWriter<decimal>.Instance;
        ArrayWriters[typeof(string[])] = ArrayWriter<string>.Instance;
        ArrayWriters[typeof(bool[])] = ArrayWriter<bool>.Instance;
        ArrayWriters[typeof(Guid[])] = ArrayWriter<Guid>.Instance;
        ArrayWriters[typeof(DateTime[])] = ArrayWriter<DateTime>.Instance;
        ArrayWriters[typeof(byte[][])] = ArrayWriter<byte[]>.Instance;

        // Range writers
        RangeWriters[typeof(NpgsqlRange<int>)] = RangeWriter<int>.Instance;
        RangeWriters[typeof(NpgsqlRange<long>)] = RangeWriter<long>.Instance;
        RangeWriters[typeof(NpgsqlRange<decimal>)] = RangeWriter<decimal>.Instance;
        RangeWriters[typeof(NpgsqlRange<DateTime>)] = RangeWriter<DateTime>.Instance;
        RangeWriters[typeof(NpgsqlRange<DateOnly>)] = RangeWriter<DateOnly>.Instance;
    }

    public NpgsqlBulkCopy(NpgsqlConnection con)
    {
        this.con = con;
    }

    public static void RegisterWriter(Type fieldType, NpgsqlDbType providerType, IColumnWriter writer)
    {
        CustomWriters[(fieldType, providerType)] = writer;
    }

    public static void RegisterWriter<T>(NpgsqlDbType providerType, Func<T, object> converter)
    {
        CustomWriters[(typeof(T), providerType)] = new DelegateWriter<T>(converter);
    }

    public static bool UnregisterWriter(Type fieldType, NpgsqlDbType providerType) =>
        CustomWriters.TryRemove((fieldType, providerType), out _);

    public static void ClearCustomWriters() => CustomWriters.Clear();

    public async ValueTask<long> WriteToServerAsync(DataTable table, CancellationToken cancellationToken = default)
    {
        using var valuesEnumerator = new DataTableValuesEnumerator(table);
        return await WriteToServerAsync(valuesEnumerator, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<long> WriteToServerAsync(IDataReader reader, CancellationToken cancellationToken = default)
    {
        using var valuesEnumerator = reader is DbDataReader dbDataReader ? (IValuesEnumerator)new DbDataReaderEnumerator(dbDataReader) : new DataReaderEnumerator(reader);
        return await WriteToServerAsync(valuesEnumerator, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<long> WriteToServerAsync(IValuesEnumerator valuesEnumerator, CancellationToken cancellationToken = default)
    {
        var closeConnection = false;
        try
        {
            if (con.FullState == ConnectionState.Closed)
            {
                await con.OpenAsync(cancellationToken).ConfigureAwait(false);
                closeConnection = true;
            }

            // Prepare schema
            var tableName = PostgresIdentifier.Quote(DestinationTableName!);
#pragma warning disable CA2007
            await using var cmd = con.CreateCommand();
#pragma warning restore CA2007
            cmd.CommandType = CommandType.Text;
            if (BulkCopyTimeout is not null)
            {
                cmd.CommandTimeout = Math.Min(BulkCopyTimeout.Value, Int32.MaxValue / 1000);
            }

#pragma warning disable CA2100
            cmd.CommandText = $"SELECT * FROM {tableName} WHERE false /* {Interlocked.Increment(ref sequence)} */";
#pragma warning restore CA2100
#pragma warning disable CA2007
            await using var reader = await cmd.ExecuteReaderAsync(CommandBehavior.SchemaOnly, cancellationToken).ConfigureAwait(false);
#pragma warning restore CA2007
            var columnSchema = await reader.GetColumnSchemaAsync(cancellationToken).ConfigureAwait(false);

            var columns = new ColumnInfo[columnSchema.Count];
            for (var i = 0; i < columns.Length; i++)
            {
                var col = (Npgsql.Schema.NpgsqlDbColumn)columnSchema[i];
                ref var column = ref columns[i];
                column.ColumnName = col.ColumnName;
                column.ProviderType = col.NpgsqlDbType ?? NpgsqlDbType.Unknown;
                column.DataType = col.DataType ?? (col.NpgsqlDbType is null ? typeof(object) : reader.GetFieldType(i));
                column.DataTypeName = col.DataTypeName;
                column.SourceOrdinal = i;
            }

            await reader.CloseAsync().ConfigureAwait(false);

            // Update mapping
            if (ColumnMappings.Count > 0)
            {
                var mappedColumns = new ColumnInfo[ColumnMappings.Count];
                for (var i = 0; i < mappedColumns.Length; i++)
                {
                    var mapping = ColumnMappings[i];

                    int columnIndex;
                    if (String.IsNullOrEmpty(mapping.DestinationColumn))
                    {
                        columnIndex = mapping.DestinationOrdinal;
                    }
                    else
                    {
                        columnIndex = Array.FindIndex(columns, x => x.ColumnName == mapping.DestinationColumn);
                        if (columnIndex < 0)
                        {
                            throw new InvalidOperationException($"Destination column is not found. name=[{mapping.DestinationColumn}]");
                        }
                    }

                    ref var column = ref mappedColumns[i];
                    column = columns[columnIndex];
                    if (String.IsNullOrEmpty(mapping.SourceColumn))
                    {
                        column.SourceOrdinal = mapping.SourceOrdinal;
                    }
                    else
                    {
                        column.SourceOrdinal = valuesEnumerator.GetOrdinal(mapping.SourceColumn);
                        if (column.SourceOrdinal < 0)
                        {
                            throw new InvalidOperationException($"Source column is not found. name=[{mapping.SourceColumn}]");
                        }
                    }
                }

                columns = mappedColumns;
            }

            // Resolve writer
            for (var i = 0; i < columns.Length; i++)
            {
                ref var column = ref columns[i];
                var fieldType = valuesEnumerator.GetFieldType(column.SourceOrdinal);
                var w = FindWriter(column.ProviderType, column.DataType, column.DataTypeName, fieldType);
                if (w is null)
                {
                    throw new InvalidOperationException($"Writer is not supported. fieldType=[{fieldType}], providerType=[{column.ProviderType}]");
                }

                column.Writer = w;
            }

            // Write data
            var columnList = String.Join(", ", columns.Select(static x => PostgresIdentifier.QuotePart(x.ColumnName)));
#pragma warning disable CA2007
            await using var writer = await con.BeginBinaryImportAsync($"COPY {tableName} ({columnList}) FROM STDIN (FORMAT BINARY)", cancellationToken).ConfigureAwait(false);
#pragma warning restore CA2007
            if (BulkCopyTimeout is not null)
            {
                writer.Timeout = TimeSpan.FromMilliseconds(Math.Min(BulkCopyTimeout.Value * 1000L, Int32.MaxValue));
            }

            try
            {
                while (await valuesEnumerator.MoveNextAsync(cancellationToken).ConfigureAwait(false))
                {
                    await writer.StartRowAsync(cancellationToken).ConfigureAwait(false);
                    for (var i = 0; i < columns.Length; i++)
                    {
                        ref var column = ref columns[i];
                        var value = valuesEnumerator.GetValue(column.SourceOrdinal);
                        if (value is DBNull or null)
                        {
                            await writer.WriteNullAsync(cancellationToken).ConfigureAwait(false);
                        }
                        else
                        {
                            await column.Writer.WriteAsync(writer, value, column.ProviderType, cancellationToken).ConfigureAwait(false);
                        }
                    }
                }

                return (long)await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                await AbortAsync(writer, cancellationToken).ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            if (closeConnection)
            {
                await con.CloseAsync().ConfigureAwait(false);
            }
        }
    }

    private async ValueTask AbortAsync(NpgsqlBinaryImporter writer, CancellationToken cancellationToken)
    {
        using var source = new CancellationTokenSource();
        try
        {
            var task = writer.CloseAsync(source.Token).AsTask();
            var timeout = new NpgsqlConnectionStringBuilder(con.ConnectionString).CancellationTimeout;
            var delay = timeout == 0 ? Timeout.Infinite : Math.Max(timeout, 1);
#pragma warning disable CA2007
            await using var registration = cancellationToken.Register(
                static x =>
                {
                    var (cts, millisecondsDelay) = ((CancellationTokenSource, int))x!;
                    cts.CancelAfter(millisecondsDelay);
                },
                (source, delay));
#pragma warning restore CA2007
            await task.ConfigureAwait(false);
        }
        catch (NpgsqlException)
        {
        }
        catch (OperationCanceledException)
        {
        }
    }

    private static IColumnWriter? FindWriter(NpgsqlDbType providerType, Type dbType, string dataTypeName, Type fieldType)
    {
        if (CustomWriters.TryGetValue((fieldType, providerType), out var customWriter))
        {
            return customWriter;
        }

        var underlyingType = Nullable.GetUnderlyingType(fieldType);
        if (underlyingType is not null)
        {
            var innerWriter = FindWriter(providerType, dbType, dataTypeName, underlyingType);
            if (innerWriter is not null)
            {
                return innerWriter;
            }
        }

        // ReSharper disable CommentTypo
        switch (providerType)
        {
            case NpgsqlDbType.Unknown when fieldType.IsEnum || ((fieldType == typeof(string)) && dbType.IsEnum):
                return new DataTypeNameWriter(dataTypeName);
            case NpgsqlDbType.Uuid when fieldType == typeof(string):
                return StringToGuidWriter.Instance;
            case NpgsqlDbType.Text or NpgsqlDbType.Varchar or NpgsqlDbType.Char or NpgsqlDbType.Citext when fieldType == typeof(Guid):
                return GuidToStringWriter.Instance;
            case NpgsqlDbType.Text or NpgsqlDbType.Varchar or NpgsqlDbType.Char or NpgsqlDbType.Citext when fieldType == typeof(DateTime):
                return DateTimeToStringWriter.Instance;
            case NpgsqlDbType.Text or NpgsqlDbType.Varchar or NpgsqlDbType.Char or NpgsqlDbType.Citext when fieldType == typeof(DateTimeOffset):
                return DateTimeOffsetToStringWriter.Instance;
            case NpgsqlDbType.Text or NpgsqlDbType.Varchar or NpgsqlDbType.Char or NpgsqlDbType.Citext when fieldType == typeof(DateOnly):
                return DateOnlyToStringWriter.Instance;
            case NpgsqlDbType.Text or NpgsqlDbType.Varchar or NpgsqlDbType.Char or NpgsqlDbType.Citext when fieldType == typeof(TimeOnly):
                return TimeOnlyToStringWriter.Instance;
            case NpgsqlDbType.Text or NpgsqlDbType.Varchar or NpgsqlDbType.Char or NpgsqlDbType.Citext when fieldType == typeof(TimeSpan):
                return TimeSpanToStringWriter.Instance;
            // date
            case NpgsqlDbType.Date when fieldType == typeof(DateTime):
                return DateTimeToDateWriter.Instance;
            case NpgsqlDbType.Date when fieldType == typeof(DateTimeOffset):
                return DateTimeOffsetToDateWriter.Instance;
            case NpgsqlDbType.Date when fieldType == typeof(DateOnly):
                return DateOnlyToDateWriter.Instance;
            case NpgsqlDbType.Date when fieldType == typeof(string):
                return StringToDateWriter.Instance;
            // time
            case NpgsqlDbType.Time when fieldType == typeof(DateTime):
                return DateTimeToTimeWriter.Instance;
            case NpgsqlDbType.Time when fieldType == typeof(DateTimeOffset):
                return DateTimeOffsetToTimeWriter.Instance;
            case NpgsqlDbType.Time when fieldType == typeof(TimeOnly):
                return TimeOnlyToTimeWriter.Instance;
            case NpgsqlDbType.Time when fieldType == typeof(TimeSpan):
                return TimeSpanToTimeWriter.Instance;
            case NpgsqlDbType.Time when fieldType == typeof(string):
                return StringToTimeWriter.Instance;
            // time with time zone
            case NpgsqlDbType.TimeTz when fieldType == typeof(DateTime):
                return DateTimeToTimeTzWriter.Instance;
            case NpgsqlDbType.TimeTz when fieldType == typeof(TimeOnly):
                return TimeOnlyToTimeTzWriter.Instance;
            case NpgsqlDbType.TimeTz when fieldType == typeof(string):
                return StringToTimeTzWriter.Instance;
            // timestamp
            case NpgsqlDbType.Timestamp when fieldType == typeof(DateTime):
                return DateTimeToTimestampWriter.Instance;
            case NpgsqlDbType.Timestamp when fieldType == typeof(DateTimeOffset):
                return DateTimeOffsetToTimestampWriter.Instance;
            case NpgsqlDbType.Timestamp when fieldType == typeof(DateOnly):
                return DateOnlyToTimestampWriter.Instance;
            case NpgsqlDbType.Timestamp when fieldType == typeof(string):
                return StringToTimestampWriter.Instance;
            // timestamp with time zone
            case NpgsqlDbType.TimestampTz when fieldType == typeof(DateTime):
                return DateTimeToTimestampTzWriter.Instance;
            case NpgsqlDbType.TimestampTz when fieldType == typeof(DateTimeOffset):
                return DateTimeOffsetToTimestampTzWriter.Instance;
            case NpgsqlDbType.TimestampTz when fieldType == typeof(DateOnly):
                return DateOnlyToTimestampTzWriter.Instance;
            case NpgsqlDbType.TimestampTz when fieldType == typeof(string):
                return StringToTimestampTzWriter.Instance;
            // interval
            case NpgsqlDbType.Interval when fieldType == typeof(NpgsqlInterval):
                return IntervalWriter.Instance;
            case NpgsqlDbType.Interval when fieldType == typeof(TimeSpan):
                return TimeSpanToIntervalWriter.Instance;
            // bit / bit varying
            case NpgsqlDbType.Bit or NpgsqlDbType.Varbit when fieldType == typeof(BitArray):
                return SameTypeWriter<BitArray>.Instance;
            case NpgsqlDbType.Bit or NpgsqlDbType.Varbit when fieldType == typeof(bool):
                return SameTypeWriter<bool>.Instance;
            case NpgsqlDbType.Bit or NpgsqlDbType.Varbit when fieldType == typeof(string):
                return SameTypeWriter<string>.Instance;
            // json / jsonb
            case NpgsqlDbType.Json or NpgsqlDbType.Jsonb when fieldType == typeof(string):
                return StringToJsonWriter.Instance;
            case NpgsqlDbType.Json or NpgsqlDbType.Jsonb when fieldType == typeof(JsonDocument):
                return JsonDocumentToJsonWriter.Instance;
            case NpgsqlDbType.Json or NpgsqlDbType.Jsonb when fieldType == typeof(JsonElement):
                return JsonElementToJsonWriter.Instance;
            // inet / cidr
            case NpgsqlDbType.Inet or NpgsqlDbType.Cidr when fieldType == typeof(IPAddress):
                return IpAddressWriter.Instance;
            case NpgsqlDbType.Inet or NpgsqlDbType.Cidr when fieldType == typeof(NpgsqlInet):
                return InetWriter.Instance;
            case NpgsqlDbType.Inet or NpgsqlDbType.Cidr when fieldType == typeof(string):
                return StringToInetWriter.Instance;
            case NpgsqlDbType.Cidr when fieldType == typeof(IPNetwork):
                return IpNetworkWriter.Instance;
            // macaddr / macaddr8
            case NpgsqlDbType.MacAddr or NpgsqlDbType.MacAddr8 when fieldType == typeof(PhysicalAddress):
                return PhysicalAddressWriter.Instance;
            case NpgsqlDbType.MacAddr or NpgsqlDbType.MacAddr8 when fieldType == typeof(string):
                return StringToPhysicalAddressWriter.Instance;
            // geometry types
            case NpgsqlDbType.Point when fieldType == typeof(NpgsqlPoint):
                return PointWriter.Instance;
            case NpgsqlDbType.Line when fieldType == typeof(NpgsqlLine):
                return LineWriter.Instance;
            case NpgsqlDbType.LSeg when fieldType == typeof(NpgsqlLSeg):
                return LSegWriter.Instance;
            case NpgsqlDbType.Box when fieldType == typeof(NpgsqlBox):
                return BoxWriter.Instance;
            case NpgsqlDbType.Path when fieldType == typeof(NpgsqlPath):
                return PathWriter.Instance;
            case NpgsqlDbType.Polygon when fieldType == typeof(NpgsqlPolygon):
                return PolygonWriter.Instance;
            case NpgsqlDbType.Circle when fieldType == typeof(NpgsqlCircle):
                return CircleWriter.Instance;
        }
        // ReSharper restore CommentTypo

        // Array types
        if (fieldType.IsArray && (providerType != NpgsqlDbType.Unknown) && ArrayWriters.TryGetValue(fieldType, out var arrayWriter))
        {
            return arrayWriter;
        }

        // Range types
        if (fieldType.IsGenericType && (fieldType.GetGenericTypeDefinition() == typeof(NpgsqlRange<>)))
        {
            if (RangeWriters.TryGetValue(fieldType, out var rangeWriter))
            {
                return rangeWriter;
            }
        }

        // Same type only
        if ((dbType == fieldType) && SameTypeWriters.TryGetValue(dbType, out var writer))
        {
            return writer;
        }

        // Can convert
        if (ConvertWriters.TryGetValue(dbType, out var convertWriter))
        {
            return convertWriter;
        }

        // Same type or array
        if ((dbType == fieldType) || (fieldType.IsArray && (dbType == typeof(Array))))
        {
            return new DataTypeNameWriter(dataTypeName);
        }

        return null;
    }

    private struct ColumnInfo
    {
        public string ColumnName;

        public NpgsqlDbType ProviderType;

        public Type DataType;

        public string DataTypeName;

        public int SourceOrdinal;

        public IColumnWriter Writer;
    }
}
#pragma warning restore CA1002
