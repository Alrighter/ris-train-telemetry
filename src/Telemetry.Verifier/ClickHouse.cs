using System.Text;

namespace Telemetry.Verifier;

public sealed class ClickHouse
{
    private readonly HttpClient _http;

    public ClickHouse(string url)
    {
        _http = new HttpClient { BaseAddress = new Uri(url), Timeout = TimeSpan.FromMinutes(10) };
        _http.DefaultRequestHeaders.Add("X-ClickHouse-User", "telemetry");
        _http.DefaultRequestHeaders.Add("X-ClickHouse-Key", "telemetry");
    }

    public async Task<List<string[]>> QueryAsync(string sql)
    {
        using var response = await _http.PostAsync("/", new StringContent(sql + "\nFORMAT TabSeparated", Encoding.UTF8));
        var body = await response.Content.ReadAsStringAsync();
        if (!response.IsSuccessStatusCode)
            throw new HttpRequestException($"ClickHouse {(int)response.StatusCode}: {body.Trim()}");
        return body.Split('\n', StringSplitOptions.RemoveEmptyEntries).Select(l => l.Split('\t')).ToList();
    }

    public async Task ExecuteAsync(string sql)
    {
        using var response = await _http.PostAsync("/", new StringContent(sql, Encoding.UTF8));
        if (!response.IsSuccessStatusCode)
            throw new HttpRequestException(
                $"ClickHouse {(int)response.StatusCode}: {(await response.Content.ReadAsStringAsync()).Trim()}");
    }
}
