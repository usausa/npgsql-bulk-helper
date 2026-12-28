namespace NpgsqlBulkHelper;

using System.Data;

internal sealed class RowDataReader : IDataReader
{
    private readonly (string Name, Type Type)[] columns;

    private readonly IEnumerator<object[]> rows;

    public RowDataReader((string Name, Type Type)[] columns, IEnumerable<object[]> rows)
    {
        this.columns = columns;
        this.rows = rows.GetEnumerator();
    }

    public int Depth => 0;

    public bool IsClosed => false;

    public int RecordsAffected => -1;

    public int FieldCount => columns.Length;

    public object this[int i] => GetValue(i);

    public object this[string name] => GetValue(GetOrdinal(name));

    public void Dispose() => rows.Dispose();

    public void Close() => Dispose();

    public bool Read() => rows.MoveNext();

    public bool NextResult() => false;

    public int GetOrdinal(string name) => Array.FindIndex(columns, x => x.Name == name);

    public string GetName(int i) => columns[i].Name;

    public Type GetFieldType(int i) => columns[i].Type;

    public object GetValue(int i) => rows.Current[i];

    public bool IsDBNull(int i) => GetValue(i) is DBNull;

    public DataTable GetSchemaTable() => throw new NotSupportedException();

    public IDataReader GetData(int i) => throw new NotSupportedException();

    public string GetDataTypeName(int i) => throw new NotSupportedException();

    public int GetValues(object[] values) => throw new NotSupportedException();

    public bool GetBoolean(int i) => throw new NotSupportedException();

    public byte GetByte(int i) => throw new NotSupportedException();

    public long GetBytes(int i, long fieldOffset, byte[]? buffer, int bufferoffset, int length) => throw new NotSupportedException();

    public char GetChar(int i) => throw new NotSupportedException();

    public long GetChars(int i, long fieldoffset, char[]? buffer, int bufferoffset, int length) => throw new NotSupportedException();

    public DateTime GetDateTime(int i) => throw new NotSupportedException();

    public decimal GetDecimal(int i) => throw new NotSupportedException();

    public double GetDouble(int i) => throw new NotSupportedException();

    public float GetFloat(int i) => throw new NotSupportedException();

    public Guid GetGuid(int i) => throw new NotSupportedException();

    public short GetInt16(int i) => throw new NotSupportedException();

    public int GetInt32(int i) => throw new NotSupportedException();

    public long GetInt64(int i) => throw new NotSupportedException();

    public string GetString(int i) => throw new NotSupportedException();
}
