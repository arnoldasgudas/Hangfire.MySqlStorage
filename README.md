# Hangfire MySql Storage Implementation
[![NuGet version](https://badge.fury.io/nu/Hangfire.MySqlStorage.svg)](https://www.nuget.org/packages/Hangfire.MySqlStorage)

> [!IMPORTANT]
> **Maintenance status: maintained on a limited basis**
>
> See the [latest release](https://github.com/arnoldasgudas/Hangfire.MySqlStorage/releases/latest) for what's new and how to upgrade. Issues and pull requests are reviewed as time allows, so responses may be slow.
>
> **If you use it:** pin to a specific version and test before upgrading this package, Hangfire or MySQL. If you are upgrading from 2.1.0 or earlier, see [Existing databases](#existing-databases). You're welcome to fork the project under its LGPL-3.0 licence.
>
> **Looking for co-maintainers.** If you rely on this package and would like to help review pull requests and publish releases, please open an issue titled "Co-maintainer" with a short note about your experience with Hangfire and MySQL.
>
> Thank you to everyone who has used, tested and contributed to this project over 5.5 million downloads.

MySql storage implementation of [Hangfire](http://hangfire.io/) - fire-and-forget, delayed and recurring tasks runner for .NET. Scalable and reliable background job runner. Supports multiple servers, CPU and I/O intensive, long-running and short-running jobs.


## Installation
Install MySQL

Run the following command in the NuGet Package Manager console to install Hangfire.MySqlStorage:

```
Install-Package Hangfire.MySqlStorage
```

## Usage

Use one the following ways to initialize `MySqlStorage`: 
- Create new instance of `MySqlStorage` with connection string constructor parameter and pass it to `Configuration` with `UseStorage` method:
```
  GlobalConfiguration.Configuration.UseStorage(
    new MySqlStorage(connectionString));
```
- There must be `Allow User Variables` set to `true` in the connection string. For example: `server=127.0.0.1;uid=root;pwd=root;database={0};Allow User Variables=True`
- Alternatively one or more options can be passed as a parameter to `MySqlStorage`:
```
GlobalConfiguration.Configuration.UseStorage(
    new MySqlStorage(
        connectionString, 
        new MySqlStorageOptions
        {
            TransactionIsolationLevel = IsolationLevel.ReadCommitted,
            QueuePollInterval = TimeSpan.FromSeconds(15),
            JobExpirationCheckInterval = TimeSpan.FromHours(1),
            CountersAggregateInterval = TimeSpan.FromMinutes(5),
            PrepareSchemaIfNecessary = true,
            DashboardJobListLimit = 50000,
            TransactionTimeout = TimeSpan.FromMinutes(1),
            TablesPrefix = "Hangfire"
        }));
```
Description of optional parameters:
- `TransactionIsolationLevel` - transaction isolation level. Default is read committed.
- `QueuePollInterval` - job queue polling interval. Default is 15 seconds.
- `JobExpirationCheckInterval` - job expiration check interval (manages expired records). Default is 1 hour.
- `CountersAggregateInterval` - interval to aggregate counter. Default is 5 minutes.
- `PrepareSchemaIfNecessary` - if set to `true`, it creates database tables. Default is `true`.
- `DashboardJobListLimit` - dashboard job list limit. Default is 50000.
- `TransactionTimeout` - transaction timeout. Default is 1 minute.
- `TablesPrefix` - prefix for the tables in database. Default is none

### How to limit number of open connections

Number of opened connections depends on Hangfire worker count. You can limit worker count by setting `WorkerCount` property value in `BackgroundJobServerOptions`:
```
app.UseHangfireServer(
   new BackgroundJobServerOptions
   {
      WorkerCount = 1
   });
```
More info: http://hangfire.io/features.html#concurrency-level-control

## Dashboard
Hangfire provides a dashboard
![Dashboard](https://camo.githubusercontent.com/f263ab4060a09e4375cc4197fb5bfe2afcacfc20/687474703a2f2f68616e67666972652e696f2f696d672f75692f64617368626f6172642d736d2e706e67)
More info: [Hangfire Overview](http://hangfire.io/overview.html#integrated-monitoring-ui)

## Build
Please use Visual Studio or any other tool of your choice to build the solution, or from the command line (requires the [.NET SDK](https://dotnet.microsoft.com/download)):

```
dotnet build Hangfire.MySqlStorage.sln
```

## Test
The tests include integration tests, so a MySQL server must be running and reachable before you start. By default the tests connect to `127.0.0.1:3306` as `root` / `root`. The test database is created automatically if it does not exist and is dropped again afterwards, so use a throwaway server rather than one holding data you care about.

To use different settings, set the following variables in your system environment variables (restart of Visual Studio is required):

`Hangfire_SqlServer_ConnectionStringTemplate` (default: `server=127.0.0.1;uid=root;pwd=root;database={0};Allow User Variables=True`)

`Hangfire_SqlServer_DatabaseName` (default: `Hangfire.MySql.Tests`)

### Running the tests from the command line

```
dotnet test Hangfire.MySql.Tests
```

The test project targets `netcoreapp2.0`. If you only have a newer .NET runtime installed, let it roll forward:

```
DOTNET_ROLL_FORWARD=Major dotnet test Hangfire.MySql.Tests
```

On Apple Silicon Macs there is no arm64 build of the .NET Core 2.0 runtime, so also pass `--arch arm64`, otherwise the test host looks for an x64 `dotnet`:

```
DOTNET_ROLL_FORWARD=Major dotnet test Hangfire.MySql.Tests --arch arm64
```

## Existing databases

`PrepareSchemaIfNecessary` creates missing tables only. It does not change a database that already has the `Job` table.

New installs use `utf8mb4` / `utf8mb4_unicode_520_ci` and store `Set.Score` as `double` (64-bit). MySQL `utf8` is `utf8mb3` and cannot store emoji: a strict `sql_mode` rejects the insert, while a non-strict one silently stores `?` instead (migrating cannot recover data already replaced). `utf8mb4_general_ci` stores emoji but treats every non-BMP character as equal, so `AddToSet` (`ON DUPLICATE KEY UPDATE`) overwrites values that differ only by emoji. `utf8mb4_unicode_520_ci` keeps different emoji distinct and stays case- and accent-insensitive. It does ignore some invisible characters, so values that differ only by a zero-width joiner (U+200D) or a variation selector such as U+FE0F (for example `❤` and `❤️`) compare equal, as do `ß` and `ss`. Avoid keys, set values and ids that differ only that way. MySQL `FLOAT` is 32-bit, so delayed and recurring scores lose precision. String columns are `VARCHAR` so they inherit `utf8mb4`. MySQL `NVARCHAR` is fixed to `utf8mb3`. C# already reads and writes scores as `double`. `Set.Id`, `Hash.Id` and `JobParameter.Id` are `bigint` because every `AddToSet`, `SetRangeInHash` and `SetJobParameter` call uses up an id, even when it only updates a row.

Back up the database before migrating. These `ALTER TABLE` statements rebuild each table and block writes until the rebuild finishes, so run them during downtime. The statements are not transactional: if one fails (for example with `Duplicate entry` on `Set` or `Hash` when values that were distinct under `utf8_general_ci` become equal under the new collation, such as `Straße` and `Strasse`), the tables converted before it stay converted. Fix the data and run the whole block again; running it twice is safe.

To upgrade an older schema, run this once. If `TablesPrefix` is set, prefix each table name (for example `HangfireJob`). Widening `Score` keeps stored values but cannot restore precision already lost. The `Set` unique key is 1424 bytes, so the tables need the `DYNAMIC` row format, which is the default on MySQL 5.7 and later. The previous schema already needed it. On MySQL 5.6 that means `innodb_large_prefix=ON`, `innodb_file_format=Barracuda` and adding `ROW_FORMAT=DYNAMIC` to the tables yourself, because `Install.sql` does not set a row format.

```sql
SET FOREIGN_KEY_CHECKS = 0;
ALTER TABLE `Job` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci;
ALTER TABLE `Counter` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci;
ALTER TABLE `AggregatedCounter` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci;
ALTER TABLE `DistributedLock` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci;
ALTER TABLE `Hash` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci, MODIFY `Id` bigint NOT NULL AUTO_INCREMENT;
ALTER TABLE `JobParameter` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci, MODIFY `Id` bigint NOT NULL AUTO_INCREMENT;
ALTER TABLE `JobQueue` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci;
ALTER TABLE `JobState` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci;
ALTER TABLE `Server` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci;
ALTER TABLE `Set` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci, MODIFY `Id` bigint NOT NULL AUTO_INCREMENT, MODIFY `Score` double NOT NULL;
ALTER TABLE `State` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci;
ALTER TABLE `List` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci;
SET FOREIGN_KEY_CHECKS = 1;
```

If `Set.Id` had already reached 2147483647, jobs scheduled before the migration can be missing from `Set`. They stay in the `Scheduled` state and never run. This query lists them, and you can enqueue them from the Scheduled Jobs page of the dashboard:

```sql
SELECT j.`Id`, j.`CreatedAt` FROM `Job` j
LEFT JOIN `Set` s ON s.`Key` = 'schedule' AND s.`Value` = j.`Id`
WHERE j.`StateName` = 'Scheduled' AND s.`Id` IS NULL;
```


