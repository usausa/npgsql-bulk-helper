namespace NpgsqlBulkHelper;

using System.Data;
using System.Data.Common;

internal interface IValuesEnumerator : IDisposable
{
    int GetOrdinal(string name);

    Type GetFieldType(int index);

    ValueTask<bool> MoveNextAsync(CancellationToken cancellationToken);

    object GetValue(int index);
}

internal sealed class DbDataReaderEnumerator : IValuesEnumerator
{
    private readonly DbDataReader dataReader;

    public DbDataReaderEnumerator(DbDataReader dataReader)
    {
        this.dataReader = dataReader;
    }

    public void Dispose()
    {
    }

    public int GetOrdinal(string name) => dataReader.GetOrdinal(name);

    public Type GetFieldType(int index) => dataReader.GetFieldType(index);

    public ValueTask<bool> MoveNextAsync(CancellationToken cancellationToken) => new(dataReader.ReadAsync(cancellationToken));

    public object GetValue(int index) => dataReader.GetValue(index);
}

internal sealed class DataReaderEnumerator : IValuesEnumerator
{
    private readonly IDataReader dataReader;

    public DataReaderEnumerator(IDataReader dataReader)
    {
        this.dataReader = dataReader;
    }

    public void Dispose()
    {
        // Ownership of the reader remains with the caller
    }

    public int GetOrdinal(string name) => dataReader.GetOrdinal(name);

    public Type GetFieldType(int index) => dataReader.GetFieldType(index);

    public ValueTask<bool> MoveNextAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return new(dataReader.Read());
    }

    public object GetValue(int index) => dataReader.GetValue(index);
}

internal sealed class DataTableValuesEnumerator : IValuesEnumerator
{
    private readonly DataTable table;

    private readonly IEnumerator<DataRow> dataRows;

    public DataTableValuesEnumerator(DataTable table)
    {
        this.table = table;
        dataRows = table.Rows.Cast<DataRow>().GetEnumerator();
    }

    public void Dispose()
    {
        dataRows.Dispose();
    }

    public int GetOrdinal(string name) => table.Columns.IndexOf(name);

    public Type GetFieldType(int index) => table.Columns[index].DataType;

    public ValueTask<bool> MoveNextAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        while (dataRows.MoveNext())
        {
            if (dataRows.Current.RowState != DataRowState.Deleted)
            {
                return new(true);
            }
        }

        return new(false);
    }

    public object GetValue(int index) => dataRows.Current[index];
}
