using System.Diagnostics;
using System.Globalization;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;

namespace Telemetry.Verifier;

public sealed record TrainResult(string TrainId, long LastSeq, long Rows, long Unique, long InRange, long Min, long Max)
{
    // seq 1..last_seq, яких немає в сховищі
    public long Lost => Math.Max(0, LastSeq - InRange);

    // зайві копії тих самих (train_id, seq), ще не склеєні merge-ем
    public long Duplicates => Rows - Unique;

    // seq > last_seq: ingest прийняв, але поїзд не встиг отримати 202 до кінця прогону (не помилка)
    public long Extra => Unique - InRange;
}

public static class Verify
{
    public static async Task<int> RunAsync(Args a)
    {
        var expectedPath = a.Str("--expected", "");
        if (expectedPath == "")
        {
            Console.Error.WriteLine("--expected is required");
            return 1;
        }

        var expected = ReadExpected(expectedPath);
        var ch = new ClickHouse(a.Str("--clickhouse", "http://localhost:8123"));
        var nodes = a.Str("--nodes", "http://localhost:8123,http://localhost:8124").Split(',');
        var all = a.Flag("--all");

        var wait = a.Int("--wait", 0);
        if (wait > 0)
            await WaitForDrainAsync(ch, a.Str("--rabbit-api", "http://localhost:15672"), TimeSpan.FromSeconds(wait));

        var phases = new List<(string Phase, List<TrainResult> Results)>();
        var before = await CheckAsync(ch, expected);
        phases.Add(("before_optimize", before));
        Print($"Перевірка {Path.GetFileName(expectedPath)}: усі рядки ClickHouse, без FINAL", before, all);

        if (a.Flag("--optimize"))
        {
            var sw = Stopwatch.StartNew();
            foreach (var node in nodes)
            {
                // фонові merge могли бути зупинені на час прогону (SYSTEM STOP MERGES), щоб побачити дублі
                var shard = new ClickHouse(node);
                await shard.ExecuteAsync("SYSTEM START MERGES telemetry.telemetry_local");
                await shard.ExecuteAsync("OPTIMIZE TABLE telemetry.telemetry_local FINAL");
            }
            Console.WriteLine($"OPTIMIZE TABLE telemetry.telemetry_local FINAL на {nodes.Length} шардах: {sw.Elapsed.TotalSeconds:F1} с");
            var after = await CheckAsync(ch, expected);
            phases.Add(("after_optimize", after));
            Print("Після OPTIMIZE ... FINAL", after, all);
        }

        var outPath = a.Str("--out", DefaultOut(expectedPath));
        WriteCsv(outPath, phases);
        Console.WriteLine($"результат -> {outPath}");
        return phases[^1].Results.Sum(r => r.Lost) > 0 ? 3 : 0;
    }

    private static Dictionary<string, long> ReadExpected(string path) =>
        File.ReadLines(path)
            .Skip(1)
            .Where(l => l.Length > 0)
            .Select(l => l.Split(','))
            .ToDictionary(p => p[0], p => long.Parse(p[1], CultureInfo.InvariantCulture));

    private static async Task<List<TrainResult>> CheckAsync(ClickHouse ch, Dictionary<string, long> expected)
    {
        var ids = string.Join(',', expected.Keys.Select(k => $"'{k}'"));
        var lasts = string.Join(',', expected.Values);
        var rows = await ch.QueryAsync($"""
            SELECT train_id, count(), uniqExact(seq),
                   uniqExactIf(seq, seq <= transform(train_id, [{ids}], [{lasts}]::Array(UInt64), toUInt64(0))),
                   min(seq), max(seq)
            FROM telemetry.telemetry_raw
            GROUP BY train_id
            """);

        var found = rows.ToDictionary(r => r[0], r => r);
        var trainIds = expected.Keys.Union(found.Keys).Order(StringComparer.Ordinal);
        return trainIds.Select(id =>
        {
            var last = expected.GetValueOrDefault(id);
            if (!found.TryGetValue(id, out var r)) return new TrainResult(id, last, 0, 0, 0, 0, 0);
            return new TrainResult(id, last, L(r[1]), L(r[2]), L(r[3]), L(r[4]), L(r[5]));
        }).ToList();

        static long L(string s) => long.Parse(s, CultureInfo.InvariantCulture);
    }

    private static void Print(string title, List<TrainResult> results, bool all)
    {
        Console.WriteLine();
        Console.WriteLine(title);
        Console.WriteLine($"{"train_id",-8} {"last_seq",9} {"rows",9} {"unique",9} {"min",6} {"max",9} {"lost",7} {"dup",7} {"extra",6}");
        var shown = all
            ? results
            : results.Where((r, i) => i < 10 || r.Lost > 0 || r.Duplicates > 0).ToList();
        foreach (var r in shown)
            Console.WriteLine($"{r.TrainId,-8} {r.LastSeq,9} {r.Rows,9} {r.Unique,9} {r.Min,6} {r.Max,9} {r.Lost,7} {r.Duplicates,7} {r.Extra,6}");
        if (shown.Count < results.Count)
            Console.WriteLine($"... ще {results.Count - shown.Count} поїздів без втрат і дублів (--all, щоб показати всі)");

        Console.WriteLine(
            $"поїздів: {results.Count}, очікувано показань: {results.Sum(r => r.LastSeq)}, рядків: {results.Sum(r => r.Rows)}, " +
            $"унікальних: {results.Sum(r => r.Unique)}");
        Console.WriteLine(
            $"втрачено: {results.Sum(r => r.Lost)}, дублів: {results.Sum(r => r.Duplicates)}, " +
            $"понад last_seq: {results.Sum(r => r.Extra)}");
    }

    private static void WriteCsv(string path, List<(string Phase, List<TrainResult> Results)> phases)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path))!);
        var sb = new StringBuilder("phase,train_id,last_seq,rows,unique,min_seq,max_seq,lost,duplicates,extra\n");
        foreach (var (phase, results) in phases)
        foreach (var r in results)
            sb.AppendLine($"{phase},{r.TrainId},{r.LastSeq},{r.Rows},{r.Unique},{r.Min},{r.Max},{r.Lost},{r.Duplicates},{r.Extra}");
        File.WriteAllText(path, sb.ToString());
    }

    private static string DefaultOut(string expectedPath)
    {
        var dir = Path.GetDirectoryName(expectedPath) ?? ".";
        var name = Path.GetFileName(expectedPath).Replace("_expected.csv", "");
        return Path.Combine(dir, $"{name}_verify.csv");
    }

    // Чекає, поки writer розбере обидві черги (ready + unacked = 0) і кількість рядків перестане рости.
    private static async Task WaitForDrainAsync(ClickHouse ch, string rabbitApi, TimeSpan timeout)
    {
        using var http = new HttpClient { BaseAddress = new Uri(rabbitApi), Timeout = TimeSpan.FromSeconds(10) };
        http.DefaultRequestHeaders.Authorization =
            new AuthenticationHeaderValue("Basic", Convert.ToBase64String("guest:guest"u8.ToArray()));

        var sw = Stopwatch.StartNew();
        var stable = 0;
        long lastCount = -1;
        while (sw.Elapsed < timeout)
        {
            var live = await QueueMessagesAsync(http, "telemetry.live");
            var backfill = await QueueMessagesAsync(http, "telemetry.backfill");
            var count = long.Parse((await ch.QueryAsync("SELECT count() FROM telemetry.telemetry_raw"))[0][0],
                CultureInfo.InvariantCulture);
            Console.WriteLine($"[{sw.Elapsed.TotalSeconds,4:F0}s] queue live={live} backfill={backfill} rows={count}");

            stable = live == 0 && backfill == 0 && count == lastCount ? stable + 1 : 0;
            if (stable >= 3) return;
            lastCount = count;
            await Task.Delay(2000);
        }

        Console.WriteLine($"увага: черги не спорожніли за {timeout.TotalSeconds} с, перевіряю як є");
    }

    private static async Task<long> QueueMessagesAsync(HttpClient http, string queue)
    {
        using var response = await http.GetAsync($"/api/queues/%2F/{queue}");
        if (!response.IsSuccessStatusCode) return 0;
        using var json = JsonDocument.Parse(await response.Content.ReadAsStreamAsync());
        return json.RootElement.TryGetProperty("messages", out var m) && m.ValueKind == JsonValueKind.Number
            ? m.GetInt64()
            : 0;
    }
}
