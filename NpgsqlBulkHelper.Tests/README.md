# NpgsqlBulkHelper.Tests

Set the connection string of an empty test database to `NPGSQLBULKHELPER_TEST_DB`. The tests are skipped if it is not set.

```powershell
podman run -d --rm --name npgsqlbulkhelper-test -e POSTGRES_USER=test -e POSTGRES_PASSWORD=test -e POSTGRES_DB=test -p 127.0.0.1:15432:5432 docker.io/library/postgres:18-alpine
```

```powershell
$env:NPGSQLBULKHELPER_TEST_DB = "Host=127.0.0.1;Port=15432;Database=test;Username=test;Password=test"
```

```powershell
dotnet run --project NpgsqlBulkHelper.Tests
```
