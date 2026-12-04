using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Options;
using Telemetry.Contracts;

namespace Telemetry.Ingest;

public sealed class NaiveWriter
{
    private readonly HttpClient _http;
    private readonly string _insertUri;

    public NaiveWriter(IOptions<ClickHouseOptions> options)
    {
        var o = options.Value;
        _http = new HttpClient { BaseAddress = new Uri(o.Url), Timeout = TimeSpan.FromSeconds(30) };
        _http.DefaultRequestHeaders.Add("X-ClickHouse-User", o.User);
        _http.DefaultRequestHeaders.Add("X-ClickHouse-Key", o.Password);
        _insertUri = "/?date_time_input_format=best_effort&query=" +
                     Uri.EscapeDataString($"INSERT INTO {o.Table} FORMAT JSONEachRow");
    }

    public async Task InsertAsync(TelemetryMessage message, CancellationToken ct)
    {
        var row = JsonSerializer.Serialize(message, Contract.Json);
        using var response = await _http.PostAsync(_insertUri, new StringContent(row, Encoding.UTF8), ct);
        if (!response.IsSuccessStatusCode)
            throw new HttpRequestException(
                $"ClickHouse {(int)response.StatusCode}: {await response.Content.ReadAsStringAsync(ct)}");
    }
}
