# NpgsqlBulkHelper

[![NuGet](https://img.shields.io/nuget/v/NpgsqlBulkHelper.svg)](https://www.nuget.org/packages/NpgsqlBulkHelper)

```csharp
await using var con = new NpgsqlConnection(ConnectionString);
await con.OpenAsync();
var bulkCopy = new NpgsqlBulkCopy(con)
{
    DestinationTableName = "data"
};

var inserted = await bulkCopy.WriteToServerAsync(source);
```

```csharp
var bulkCopy = new NpgsqlBulkCopy(con)
{
    // Case-sensitive
    DestinationTableName = "public.data"
};

// Unmapped columns use the default value
bulkCopy.AddMapping("Id", "id");
// DateTimeKind.Unspecified is written to timestamptz as UTC
bulkCopy.AddMapping("CreatedAt", "created_at");

var inserted = await bulkCopy.WriteToServerAsync(source);
```
