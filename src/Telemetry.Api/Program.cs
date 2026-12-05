using System.Text.Json;
using System.Text.RegularExpressions;
using Npgsql;
using Telemetry.Contracts;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls(builder.Configuration["urls"] ?? "http://localhost:5200");
builder.Services.ConfigureHttpJsonOptions(o =>
{
    o.SerializerOptions.PropertyNamingPolicy = Contract.Json.PropertyNamingPolicy;
    o.SerializerOptions.PropertyNameCaseInsensitive = true;
});

// стан поїздів читаємо з репліки PostgreSQL, історію з ClickHouse (Distributed-таблиця, FINAL)
var replica = NpgsqlDataSource.Create(builder.Configuration.GetConnectionString("Replica")
    ?? "Host=localhost;Port=5433;Username=telemetry;Password=telemetry;Database=telemetry");
var clickHouse = new HttpClient
{
    BaseAddress = new Uri(builder.Configuration["ClickHouse:Url"] ?? "http://localhost:8123"),
    Timeout = TimeSpan.FromSeconds(30),
};
clickHouse.DefaultRequestHeaders.Add("X-ClickHouse-User", builder.Configuration["ClickHouse:User"] ?? "telemetry");
clickHouse.DefaultRequestHeaders.Add("X-ClickHouse-Key", builder.Configuration["ClickHouse:Password"] ?? "telemetry");

var app = builder.Build();
var trainId = new Regex(@"^T-\d{4}$", RegexOptions.Compiled);

const string stateSql = """
    SELECT train_id, last_seq, last_ts, lat, lon, speed_kmh, motor_temp_c, brake_pressure_bar, line_voltage_v,
           received_at, updated_at, extract(epoch FROM now() - last_ts)::float8 AS age_s
    FROM train_state
    """;

app.MapGet("/health", () => Results.Ok("ok"));

app.MapGet("/api/trains", async (CancellationToken ct) =>
{
    await using var cmd = replica.CreateCommand(stateSql + " ORDER BY train_id");
    await using var reader = await cmd.ExecuteReaderAsync(ct);
    var trains = new List<TrainState>();
    while (await reader.ReadAsync(ct)) trains.Add(TrainState.From(reader));
    return Results.Ok(trains);
});

app.MapGet("/api/trains/{id}/state", async (string id, CancellationToken ct) =>
{
    if (!trainId.IsMatch(id)) return Results.BadRequest("train id must look like T-0001");
    await using var cmd = replica.CreateCommand(stateSql + " WHERE train_id = $1");
    cmd.Parameters.AddWithValue(id);
    await using var reader = await cmd.ExecuteReaderAsync(ct);
    return await reader.ReadAsync(ct) ? Results.Ok(TrainState.From(reader)) : Results.NotFound();
});

app.MapGet("/api/trains/{id}/history", async (string id, DateTimeOffset? from, DateTimeOffset? to, int? limit,
    CancellationToken ct) =>
{
    if (!trainId.IsMatch(id)) return Results.BadRequest("train id must look like T-0001");
    var toTs = to ?? DateTimeOffset.UtcNow;
    var fromTs = from ?? toTs.AddHours(-1);
    var rows = Math.Clamp(limit ?? 10_000, 1, 100_000);

    const string sql = """
        SELECT train_id, seq, ts, lat, lon, speed_kmh, motor_temp_c, brake_pressure_bar, line_voltage_v,
               received_at, written_at
        FROM telemetry.telemetry_raw FINAL
        WHERE train_id = {id:String} AND ts >= {from:DateTime64(3, 'UTC')} AND ts <= {to:DateTime64(3, 'UTC')}
        ORDER BY seq
        LIMIT {limit:UInt32}
        FORMAT JSONEachRow
        """;
    var query = new Dictionary<string, string>
    {
        ["param_id"] = id,
        ["param_from"] = fromTs.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss.fff"),
        ["param_to"] = toTs.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss.fff"),
        ["param_limit"] = rows.ToString(),
        ["date_time_output_format"] = "iso",
        ["output_format_json_quote_64bit_integers"] = "0",
    };
    var uri = "/?" + string.Join('&', query.Select(kv => $"{kv.Key}={Uri.EscapeDataString(kv.Value)}"));
    using var response = await clickHouse.PostAsync(uri, new StringContent(sql), ct);
    var body = await response.Content.ReadAsStringAsync(ct);
    if (!response.IsSuccessStatusCode) return Results.Problem(body, statusCode: StatusCodes.Status502BadGateway);

    var history = body.Split('\n', StringSplitOptions.RemoveEmptyEntries)
        .Select(line => JsonSerializer.Deserialize<HistoryPoint>(line, Contract.Json)!)
        .ToList();
    return Results.Ok(new { train_id = id, from = fromTs, to = toTs, count = history.Count, points = history });
});

app.Run();

public sealed record TrainState(
    string TrainId, long LastSeq, DateTime LastTs, double Lat, double Lon, double SpeedKmh, double MotorTempC,
    double BrakePressureBar, double LineVoltageV, DateTime? ReceivedAt, DateTime UpdatedAt, double AgeS)
{
    public static TrainState From(NpgsqlDataReader r) => new(
        r.GetString(0), r.GetInt64(1), r.GetDateTime(2), r.GetDouble(3), r.GetDouble(4), r.GetDouble(5),
        r.GetDouble(6), r.GetDouble(7), r.GetDouble(8), r.IsDBNull(9) ? null : r.GetDateTime(9), r.GetDateTime(10),
        Math.Round(r.GetDouble(11), 3));
}

public sealed record HistoryPoint(
    string TrainId, long Seq, DateTime Ts, double Lat, double Lon, double SpeedKmh, double MotorTempC,
    double BrakePressureBar, double LineVoltageV, DateTime? ReceivedAt, DateTime WrittenAt);
