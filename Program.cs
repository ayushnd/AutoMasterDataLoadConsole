using System.Globalization;
using System.Text.Json;
using AutoMasterDataLoadConsole.Models;
using Dapper;
using Microsoft.Extensions.Configuration;
using MySqlConnector;

const int MaxRecordsPerSource = -1;
const int InsertBatchSize = 100;

var configuration = new ConfigurationBuilder()
    .SetBasePath(Directory.GetCurrentDirectory())
    .AddJsonFile("appsettings.json", optional: false, reloadOnChange: true)
    .Build();

var connectionString = EnsurePoolingInConnectionString(
    configuration.GetConnectionString("Default")
    ?? throw new InvalidOperationException("Connection string 'Default' is missing."));

var apiSources = await LoadApiSourcesAsync(connectionString).ConfigureAwait(false);

if (apiSources.Count == 0)
{
    Console.WriteLine("No API sources configured.");
    return;
}

var runLoadDate = DateTime.UtcNow;

var jsonOptions = new JsonSerializerOptions { PropertyNameCaseInsensitive = true };

using var httpClient = new HttpClient();

var tasks = apiSources.Select(source => ProcessSourceAsync(
    source,
    connectionString,
    httpClient,
    jsonOptions,
    runLoadDate)).ToArray();

var results = await Task.WhenAll(tasks);

var skippedUrl = results.Count(r => r.SkippedEmptyUrl);
var httpOrParseFailed = results.Count(r => !r.SkippedEmptyUrl && !r.CompletedHttpAndParse);
var completedSources = results.Count(r => r.CompletedHttpAndParse);
var totalInserted = results.Sum(r => r.Inserted);
var totalFailedInserts = results.Sum(r => r.FailedInserts);
var totalFetched = results.Sum(r => r.Fetched);

Console.WriteLine();
Console.WriteLine("=== Import summary ===");
Console.WriteLine($"Sources configured: {results.Length}");
Console.WriteLine($"Skipped (empty URL): {skippedUrl}");
Console.WriteLine($"Sources with fetch/parse completed: {completedSources}");
Console.WriteLine($"Sources failed before DB (HTTP/JSON/etc.): {httpOrParseFailed}");

Console.WriteLine($"Rows inserted: {totalInserted}");
Console.WriteLine($"Insert failures (rows in failed batches): {totalFailedInserts}");

static string EnsurePoolingInConnectionString(string cs)
{
    if (cs.Contains("Pooling=", StringComparison.OrdinalIgnoreCase))
        return cs;

    var sep = cs.EndsWith(';') ? string.Empty : ";";
    return cs + sep + "Pooling=true;MinimumPoolSize=0;MaximumPoolSize=32;";
}

static async Task<List<ApiSourceConfig>> LoadApiSourcesAsync(string connectionString)
{
    const string sql = """
        SELECT Name, Url, ApiKey
        FROM `myrenter-data`.automaster_api_sources
        WHERE IsActive = 1
        ORDER BY Id;
        """;

    await using var connection = new MySqlConnection(connectionString);
    await connection.OpenAsync().ConfigureAwait(false);
    var rows = await connection.QueryAsync<ApiSourceConfig>(sql).ConfigureAwait(false);
    return rows.ToList();
}

static async Task<SourceProcessResult> ProcessSourceAsync(
    ApiSourceConfig source,
    string connectionString,
    HttpClient httpClient,
    JsonSerializerOptions jsonOptions,
    DateTime runLoadDate)
{
    var result = new SourceProcessResult(source.Name);

    if (string.IsNullOrWhiteSpace(source.Url))
    {
        result.SkippedEmptyUrl = true;
        Console.WriteLine($"Skipping source '{source.Name}': empty URL.");
        return result;
    }

    List<DealRecord> records;
    try
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, source.Url);
        request.Headers.TryAddWithoutValidation("X-API-KEY", source.ApiKey);

        using var response = await httpClient.SendAsync(request).ConfigureAwait(false);
        if (!response.IsSuccessStatusCode)
        {
            var errBody = await response.Content.ReadAsStringAsync().ConfigureAwait(false);
            Console.WriteLine(
                $"Source '{source.Name}' HTTP {(int)response.StatusCode} {response.ReasonPhrase}. Body (truncated): {Truncate(errBody, 500)}");
            return result;
        }

        var body = await response.Content.ReadAsStringAsync().ConfigureAwait(false);
        records = ParseDealRecords(body, jsonOptions).ToList();
        if (MaxRecordsPerSource >= 0 && records.Count > MaxRecordsPerSource)
            records = records.Take(MaxRecordsPerSource).ToList();

        foreach (var r in records)
        {
            r.SourceName = source.Name;
            r.LoadDate = runLoadDate;
        }

        result.Fetched = records.Count;
        result.CompletedHttpAndParse = true;
    }
    catch (Exception ex)
    {
        Console.WriteLine($"Source '{source.Name}' fetch/parse failed: {ex.Message}");
        return result;
    }

    try
    {
        await using var connection = new MySqlConnection(connectionString);
        await connection.OpenAsync().ConfigureAwait(false);

        foreach (var batch in records.Chunk(InsertBatchSize))
        {
            try
            {
                var affectedRows = await BulkInsertBatchAsync(connection, batch, runLoadDate).ConfigureAwait(false);
                result.Inserted += affectedRows;
            }
            catch (Exception ex)
            {
                result.FailedInserts += batch.Length;
                Console.WriteLine(
                    $"Source '{source.Name}' bulk insert failed (size={batch.Length}): {ex.Message}");
            }
        }

        Console.WriteLine(
            $"Source '{source.Name}': fetched {result.Fetched}, inserted {result.Inserted}, insert failures (rows in failed batches) {result.FailedInserts}.");
    }
    catch (Exception ex)
    {
        Console.WriteLine($"Source '{source.Name}' database connection failed: {ex.Message}");
    }

    return result;
}

static async Task<int> BulkInsertBatchAsync(MySqlConnection connection, DealRecord[] batch, DateTime loadDateUtc)
{
    if (batch.Length == 0)
        return 0;

    const string columns =
        "SourceName, DealId, DealerId, Customer, FirstName, LastName, MiddleName, " +
        "MobileNumber, Email, ZipCode, Vin, TransactionType, VerifyingNewVin, " +
        "StartDate, EndDate, SendEmail, TermType, Term, IsCdw, IsCpi, IsMonitoring, " +
        "AutoInsPolicyNumber, AutoInsCarrierName, MetaData, LoadDate";

    var valueRows = new List<string>(batch.Length);
    var parameters = new DynamicParameters();

    for (var i = 0; i < batch.Length; i++)
    {
        var item = batch[i];
        var s = "_" + i.ToString(CultureInfo.InvariantCulture);
        valueRows.Add(
            $"(@SourceName{s}, @DealId{s}, @DealerId{s}, @Customer{s}, @FirstName{s}, @LastName{s}, @MiddleName{s}, " +
            $"@MobileNumber{s}, @Email{s}, @ZipCode{s}, @Vin{s}, @TransactionType{s}, @VerifyingNewVin{s}, " +
            $"@StartDate{s}, @EndDate{s}, @SendEmail{s}, @TermType{s}, @Term{s}, @IsCdw{s}, @IsCpi{s}, @IsMonitoring{s}, " +
            $"@AutoInsPolicyNumber{s}, @AutoInsCarrierName{s}, @MetaData{s}, @LoadDate)");

        parameters.Add("SourceName" + s, item.SourceName);
        parameters.Add("DealId" + s, item.DealId);
        parameters.Add("DealerId" + s, item.DealerId);
        parameters.Add("Customer" + s, item.Customer);
        parameters.Add("FirstName" + s, item.FirstName);
        parameters.Add("LastName" + s, item.LastName);
        parameters.Add("MiddleName" + s, item.MiddleName);
        parameters.Add("MobileNumber" + s, item.MobileNumber);
        parameters.Add("Email" + s, item.Email);
        parameters.Add("ZipCode" + s, item.ZipCode);
        parameters.Add("Vin" + s, item.Vin);
        parameters.Add("TransactionType" + s, item.TransactionType);
        parameters.Add("VerifyingNewVin" + s, item.VerifyingNewVin);
        parameters.Add("StartDate" + s, item.StartDate);
        parameters.Add("EndDate" + s, item.EndDate);
        parameters.Add("SendEmail" + s, item.SendEmail);
        parameters.Add("TermType" + s, item.TermType);
        parameters.Add("Term" + s, item.Term);
        parameters.Add("IsCdw" + s, item.IsCdw);
        parameters.Add("IsCpi" + s, item.IsCpi);
        parameters.Add("IsMonitoring" + s, item.IsMonitoring);
        parameters.Add("AutoInsPolicyNumber" + s, item.AutoInsPolicyNumber);
        parameters.Add("AutoInsCarrierName" + s, item.AutoInsCarrierName);
        parameters.Add("MetaData" + s, item.MetaData);
    }

    parameters.Add("LoadDate", loadDateUtc);

    var sql =
        "INSERT INTO `myrenter-data`.automaster_deal_records (" + columns + ") VALUES " +
        string.Join(',', valueRows) +
        ";";

    return await connection.ExecuteAsync(sql, parameters).ConfigureAwait(false);
}

static string Truncate(string? s, int maxLen)
{
    if (string.IsNullOrEmpty(s))
        return string.Empty;
    return s.Length <= maxLen ? s : s[..maxLen] + "...";
}

static List<DealRecord> ParseDealRecords(string json, JsonSerializerOptions options)
{
    var list = new List<DealRecord>();
    using var doc = JsonDocument.Parse(json);
    var root = doc.RootElement;

    if (root.ValueKind != JsonValueKind.Array)
        return list;

    foreach (var el in root.EnumerateArray())
    {
        if (el.ValueKind == JsonValueKind.Array)
        {
            foreach (var inner in el.EnumerateArray())
            {
                if (inner.ValueKind != JsonValueKind.Object)
                    continue;
                var rec = inner.Deserialize<DealRecord>(options);
                if (rec is not null)
                    list.Add(rec);
            }
        }
        else if (el.ValueKind == JsonValueKind.Object)
        {
            var rec = el.Deserialize<DealRecord>(options);
            if (rec is not null)
                list.Add(rec);
        }
    }

    return list;
}

file sealed class SourceProcessResult
{
    public SourceProcessResult(string sourceName) => SourceName = sourceName;

    public string SourceName { get; }
    public bool SkippedEmptyUrl { get; set; }
    public bool CompletedHttpAndParse { get; set; }
    public int Fetched { get; set; }
    public int Inserted { get; set; }
    public int FailedInserts { get; set; }
}
