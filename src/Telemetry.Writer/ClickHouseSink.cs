using System.Net.Http.Headers;
using System.Text.Json;
using Microsoft.Extensions.Options;
using Telemetry.Contracts;

namespace Telemetry.Writer;

// Одна пачка = один INSERT у Distributed-таблицю. distributed_foreground_insert=1: запит завершується,
// лише коли рядки записані на всі шарди, тому ack після нього означає, що дані справді в сховищі.
public sealed class ClickHouseSink
{
    private static readonly MediaTypeHeaderValue Ndjson = new("application/x-ndjson");
    private readonly HttpClient _http;
    private readonly string _insertUri;

    public ClickHouseSink(IOptions<ClickHouseOptions> options)
    {
        var o = options.Value;
        _http = new HttpClient { BaseAddress = new Uri(o.Url), Timeout = TimeSpan.FromSeconds(30) };
        _http.DefaultRequestHeaders.Add("X-ClickHouse-User", o.User);
        _http.DefaultRequestHeaders.Add("X-ClickHouse-Key", o.Password);
        _insertUri = "/?date_time_input_format=best_effort&distributed_foreground_insert=1&query=" +
                     Uri.EscapeDataString(
                         $"INSERT INTO {o.Table} (train_id, seq, ts, lat, lon, speed_kmh, motor_temp_c, " +
                         "brake_pressure_bar, line_voltage_v, received_at) FORMAT JSONEachRow");
    }

    public async Task InsertAsync(IReadOnlyList<TelemetryMessage> rows, CancellationToken ct)
    {
        using var body = new MemoryStream(rows.Count * 256);
        foreach (var row in rows)
        {
            JsonSerializer.Serialize(body, row, Contract.Json);
            body.WriteByte((byte)'\n');
        }

        body.Position = 0;
        using var content = new StreamContent(body);
        content.Headers.ContentType = Ndjson;
        using var response = await _http.PostAsync(_insertUri, content, ct);
        if (!response.IsSuccessStatusCode)
            throw new HttpRequestException(
                $"ClickHouse {(int)response.StatusCode}: {Trim(await response.Content.ReadAsStringAsync(ct))}");
    }

    private static string Trim(string s) => s.Length > 300 ? s[..300] : s.Trim();
}
