namespace NpgsqlBulkHelper;

using System.Globalization;
using System.Net;
using System.Net.NetworkInformation;
using System.Text.Json;

using Npgsql;

using NpgsqlTypes;

public interface IColumnWriter
{
    Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken);
}

//--------------------------------------------------------------------------------
// Generic
//--------------------------------------------------------------------------------

internal sealed class ConvertWriter<T> : IColumnWriter
{
    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken)
    {
        if (value is T t)
        {
            return writer.WriteAsync(t, providerType, cancellationToken);
        }
        return writer.WriteAsync((T)Convert.ChangeType(value, typeof(T), CultureInfo.InvariantCulture), providerType, cancellationToken);
    }
}

internal sealed class SameTypeWriter<T> : IColumnWriter
{
    public static SameTypeWriter<T> Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((T)value, providerType, cancellationToken);
}

internal sealed class DataTypeNameWriter : IColumnWriter
{
    private readonly string dataTypeName;

    public DataTypeNameWriter(string dataTypeName)
    {
        this.dataTypeName = dataTypeName;
    }

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(value, dataTypeName, cancellationToken);
}

internal sealed class GuidToStringWriter : IColumnWriter
{
    public static GuidToStringWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(((Guid)value).ToString(), providerType, cancellationToken);
}

//--------------------------------------------------------------------------------
// Helper
//--------------------------------------------------------------------------------

internal static class DateTimeHelper
{
    public static DateTime AsUtc(DateTime value) => value.Kind switch
    {
        DateTimeKind.Utc => value,
        DateTimeKind.Local => value.ToUniversalTime(),
        _ => DateTime.SpecifyKind(value, DateTimeKind.Utc)
    };
}

//--------------------------------------------------------------------------------
// DateTime
//--------------------------------------------------------------------------------

internal sealed class DateTimeToDateWriter : IColumnWriter
{
    public static DateTimeToDateWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((DateTime)value, providerType, cancellationToken);
}

internal sealed class DateTimeToTimeWriter : IColumnWriter
{
    public static DateTimeToTimeWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(((DateTime)value).TimeOfDay, providerType, cancellationToken);
}

internal sealed class DateTimeToTimeTzWriter : IColumnWriter
{
    public static DateTimeToTimeTzWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(new DateTimeOffset(DateTimeHelper.AsUtc((DateTime)value)), providerType, cancellationToken);
}

internal sealed class DateTimeToTimestampWriter : IColumnWriter
{
    public static DateTimeToTimestampWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(DateTime.SpecifyKind((DateTime)value, DateTimeKind.Unspecified), providerType, cancellationToken);
}

internal sealed class DateTimeToTimestampTzWriter : IColumnWriter
{
    public static DateTimeToTimestampTzWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(DateTimeHelper.AsUtc((DateTime)value), providerType, cancellationToken);
}

internal sealed class DateTimeToStringWriter : IColumnWriter
{
    public static DateTimeToStringWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(((DateTime)value).ToString("O", CultureInfo.InvariantCulture), providerType, cancellationToken);
}

//--------------------------------------------------------------------------------
// DateTimeOffset
//--------------------------------------------------------------------------------

internal sealed class DateTimeOffsetToDateWriter : IColumnWriter
{
    public static DateTimeOffsetToDateWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(((DateTimeOffset)value).DateTime, providerType, cancellationToken);
}

internal sealed class DateTimeOffsetToTimeWriter : IColumnWriter
{
    public static DateTimeOffsetToTimeWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(((DateTimeOffset)value).TimeOfDay, providerType, cancellationToken);
}

internal sealed class DateTimeOffsetToTimestampWriter : IColumnWriter
{
    public static DateTimeOffsetToTimestampWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(new DateTime(((DateTimeOffset)value).Ticks, DateTimeKind.Unspecified), providerType, cancellationToken);
}

internal sealed class DateTimeOffsetToTimestampTzWriter : IColumnWriter
{
    public static DateTimeOffsetToTimestampTzWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(new DateTime(((DateTimeOffset)value).UtcTicks, DateTimeKind.Utc), providerType, cancellationToken);
}

internal sealed class DateTimeOffsetToStringWriter : IColumnWriter
{
    public static DateTimeOffsetToStringWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(((DateTimeOffset)value).ToString("O", CultureInfo.InvariantCulture), providerType, cancellationToken);
}

//--------------------------------------------------------------------------------
// DateOnly
//--------------------------------------------------------------------------------

internal sealed class DateOnlyToDateWriter : IColumnWriter
{
    public static DateOnlyToDateWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((DateOnly)value, providerType, cancellationToken);
}

internal sealed class DateOnlyToTimestampWriter : IColumnWriter
{
    public static DateOnlyToTimestampWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(DateTime.SpecifyKind(((DateOnly)value).ToDateTime(TimeOnly.MinValue), DateTimeKind.Unspecified), providerType, cancellationToken);
}

internal sealed class DateOnlyToTimestampTzWriter : IColumnWriter
{
    public static DateOnlyToTimestampTzWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(DateTime.SpecifyKind(((DateOnly)value).ToDateTime(TimeOnly.MinValue), DateTimeKind.Utc), providerType, cancellationToken);
}

internal sealed class DateOnlyToStringWriter : IColumnWriter
{
    public static DateOnlyToStringWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(((DateOnly)value).ToString("O", CultureInfo.InvariantCulture), providerType, cancellationToken);
}

//--------------------------------------------------------------------------------
// TimeOnly
//--------------------------------------------------------------------------------

internal sealed class TimeOnlyToTimeWriter : IColumnWriter
{
    public static TimeOnlyToTimeWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(((TimeOnly)value).ToTimeSpan(), providerType, cancellationToken);
}

internal sealed class TimeOnlyToTimeTzWriter : IColumnWriter
{
    public static TimeOnlyToTimeTzWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(new DateTimeOffset(DateOnly.MinValue.ToDateTime((TimeOnly)value), TimeSpan.Zero), providerType, cancellationToken);
}

internal sealed class TimeOnlyToStringWriter : IColumnWriter
{
    public static TimeOnlyToStringWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(((TimeOnly)value).ToString("O", CultureInfo.InvariantCulture), providerType, cancellationToken);
}

//--------------------------------------------------------------------------------
// String
//--------------------------------------------------------------------------------

internal sealed class StringToDateWriter : IColumnWriter
{
    public static StringToDateWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(DateTimeOffset.Parse((string)value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal).DateTime, providerType, cancellationToken);
}

internal sealed class StringToTimeWriter : IColumnWriter
{
    public static StringToTimeWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(DateTimeOffset.Parse((string)value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal).TimeOfDay, providerType, cancellationToken);
}

internal sealed class StringToTimeTzWriter : IColumnWriter
{
    public static StringToTimeTzWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(DateTimeOffset.Parse((string)value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal), providerType, cancellationToken);
}

internal sealed class StringToTimestampWriter : IColumnWriter
{
    public static StringToTimestampWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(DateTimeOffset.Parse((string)value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal).DateTime, providerType, cancellationToken);
}

internal sealed class StringToTimestampTzWriter : IColumnWriter
{
    public static StringToTimestampTzWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(DateTime.Parse((string)value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal), providerType, cancellationToken);
}

internal sealed class StringToGuidWriter : IColumnWriter
{
    public static StringToGuidWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(Guid.Parse((string)value), providerType, cancellationToken);
}

//--------------------------------------------------------------------------------
// JSON
//--------------------------------------------------------------------------------

internal sealed class StringToJsonWriter : IColumnWriter
{
    public static StringToJsonWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((string)value, providerType, cancellationToken);
}

internal sealed class JsonDocumentToJsonWriter : IColumnWriter
{
    public static JsonDocumentToJsonWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(((JsonDocument)value).RootElement.GetRawText(), providerType, cancellationToken);
}

internal sealed class JsonElementToJsonWriter : IColumnWriter
{
    public static JsonElementToJsonWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(((JsonElement)value).GetRawText(), providerType, cancellationToken);
}

//--------------------------------------------------------------------------------
// Network
//--------------------------------------------------------------------------------

internal sealed class IpAddressWriter : IColumnWriter
{
    public static IpAddressWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((IPAddress)value, NpgsqlDbType.Inet, cancellationToken);
}

internal sealed class InetWriter : IColumnWriter
{
    public static InetWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((NpgsqlInet)value, NpgsqlDbType.Inet, cancellationToken);
}

internal sealed class StringToInetWriter : IColumnWriter
{
    public static StringToInetWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(new NpgsqlInet((string)value), NpgsqlDbType.Inet, cancellationToken);
}

internal sealed class IpNetworkWriter : IColumnWriter
{
    public static IpNetworkWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((IPNetwork)value, providerType, cancellationToken);
}

internal sealed class PhysicalAddressWriter : IColumnWriter
{
    public static PhysicalAddressWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((PhysicalAddress)value, providerType, cancellationToken);
}

internal sealed class StringToPhysicalAddressWriter : IColumnWriter
{
    public static StringToPhysicalAddressWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(PhysicalAddress.Parse((string)value), providerType, cancellationToken);
}

//--------------------------------------------------------------------------------
// Array
//--------------------------------------------------------------------------------

internal sealed class ArrayWriter<T> : IColumnWriter
{
    public static ArrayWriter<T> Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((T[])value, providerType, cancellationToken);
}

//--------------------------------------------------------------------------------
// Geometry
//--------------------------------------------------------------------------------

internal sealed class PointWriter : IColumnWriter
{
    public static PointWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((NpgsqlPoint)value, providerType, cancellationToken);
}

internal sealed class LineWriter : IColumnWriter
{
    public static LineWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((NpgsqlLine)value, providerType, cancellationToken);
}

internal sealed class LSegWriter : IColumnWriter
{
    public static LSegWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((NpgsqlLSeg)value, providerType, cancellationToken);
}

internal sealed class BoxWriter : IColumnWriter
{
    public static BoxWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((NpgsqlBox)value, providerType, cancellationToken);
}

internal sealed class PathWriter : IColumnWriter
{
    public static PathWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((NpgsqlPath)value, providerType, cancellationToken);
}

internal sealed class PolygonWriter : IColumnWriter
{
    public static PolygonWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((NpgsqlPolygon)value, providerType, cancellationToken);
}

internal sealed class CircleWriter : IColumnWriter
{
    public static CircleWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((NpgsqlCircle)value, providerType, cancellationToken);
}

//--------------------------------------------------------------------------------
// Interval
//--------------------------------------------------------------------------------

internal sealed class IntervalWriter : IColumnWriter
{
    public static IntervalWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((NpgsqlInterval)value, providerType, cancellationToken);
}

internal sealed class TimeSpanToIntervalWriter : IColumnWriter
{
    public static TimeSpanToIntervalWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((TimeSpan)value, providerType, cancellationToken);
}

internal sealed class TimeSpanToTimeWriter : IColumnWriter
{
    public static TimeSpanToTimeWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((TimeSpan)value, providerType, cancellationToken);
}

internal sealed class TimeSpanToStringWriter : IColumnWriter
{
    public static TimeSpanToStringWriter Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync(((TimeSpan)value).ToString("c", CultureInfo.InvariantCulture), providerType, cancellationToken);
}

//--------------------------------------------------------------------------------
// Range
//--------------------------------------------------------------------------------

internal sealed class RangeWriter<T> : IColumnWriter
{
    public static RangeWriter<T> Instance { get; } = new();

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken) =>
        writer.WriteAsync((NpgsqlRange<T>)value, providerType, cancellationToken);
}

//--------------------------------------------------------------------------------
// Custom Writer Wrapper
//--------------------------------------------------------------------------------

internal sealed class DelegateWriter<T> : IColumnWriter
{
    private readonly Func<T, object> converter;

    public DelegateWriter(Func<T, object> converter)
    {
        this.converter = converter;
    }

    public Task WriteAsync(NpgsqlBinaryImporter writer, object value, NpgsqlDbType providerType, CancellationToken cancellationToken)
    {
        var converted = value is T t ? converter(t) : converter((T)Convert.ChangeType(value, typeof(T), CultureInfo.InvariantCulture));
        return writer.WriteAsync(converted, providerType, cancellationToken);
    }
}
