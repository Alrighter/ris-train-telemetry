using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using Telemetry.Contracts;
using Telemetry.Emulator;

var o = EmulatorOptions.Parse(args);
Directory.CreateDirectory(o.Out);

var http = new HttpClient(new SocketsHttpHandler { MaxConnectionsPerServer = o.MaxConnections })
{
    BaseAddress = new Uri(o.Ingest),
    Timeout = TimeSpan.FromSeconds(30),
};

var trains = Enumerable.Range(1, o.Trains)
    .Select(i => new Train($"T-{i:D4}", new Random(o.Seed + i)))
    .ToList();
var tunnel = trains.Take(o.TunnelTrains).ToList();
var startOffline = o.Backlog > 0;

if (startOffline)
{
    var now = DateTimeOffset.UtcNow;
    foreach (var t in tunnel)
    {
        t.Preload(o.Backlog, now);
        t.Online = false;
    }
}

var stats = new EmulatorStats();
var clock = Stopwatch.StartNew();
using var produceCts = new CancellationTokenSource();
using var sendCts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    produceCts.Cancel();
    sendCts.Cancel();
};

Console.WriteLine($"Emulator run={o.Run} trains={o.Trains} endpoint={o.Ingest}{o.Endpoint} batch={o.Batch} " +
                  $"tunnel={o.TunnelTrains} at={(startOffline ? 0 : o.TunnelAt)}s for={o.TunnelFor}s " +
                  $"backlog={o.Backlog}s upload-rate={o.UploadRate}/s duration={o.Duration}s");

var producers = trains.Select(t => Produce(t, produceCts.Token)).ToList();
var senders = trains.Select(t => Send(t, sendCts.Token)).ToList();
var background = new List<Task> { Scenario(sendCts.Token), Report(sendCts.Token) };

if (o.Duration > 0)
{
    await Ignore(Task.Delay(TimeSpan.FromSeconds(o.Duration), produceCts.Token));
    produceCts.Cancel();
    await Ignore(Task.WhenAll(producers));
    Log("production stopped, draining buffers");
    var deadline = Stopwatch.StartNew();
    while (!sendCts.IsCancellationRequested && trains.Any(t => !t.Buffer.IsEmpty) &&
           deadline.Elapsed < TimeSpan.FromSeconds(o.DrainTimeout))
        await Ignore(Task.Delay(500, sendCts.Token));
    sendCts.Cancel();
}

await Ignore(Task.WhenAll(producers.Concat(senders).Concat(background)));
WriteExpected();
Log($"done generated={trains.Sum(t => t.LastSeq)} sent={stats.Sent} buffered={trains.Sum(t => t.Buffer.Count)} " +
    $"rejected_429={stats.Rejected} failed={stats.Failed}");
return;

async Task Produce(Train train, CancellationToken ct)
{
    await Task.Delay(Random.Shared.Next(1000), ct);
    using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
    while (await timer.WaitForNextTickAsync(ct))
        train.Read(DateTimeOffset.UtcNow);
}

async Task Send(Train train, CancellationToken ct)
{
    while (!ct.IsCancellationRequested)
    {
        if (!train.Online || train.Buffer.IsEmpty)
        {
            await Ignore(Task.Delay(100, ct));
            continue;
        }

        var batch = train.Buffer.Take(o.Batch).ToList();
        var sw = Stopwatch.StartNew();
        HttpResponseMessage? response = null;
        try
        {
            response = await http.PostAsJsonAsync(o.Endpoint, new TelemetryBatch(batch), Contract.Json, ct);
        }
        catch (HttpRequestException) { }
        catch (TaskCanceledException) when (!ct.IsCancellationRequested) { }
        catch (OperationCanceledException) { return; }

        if (response is null)
        {
            stats.Failure();
            await Ignore(Task.Delay(1000, ct));
            continue;
        }

        using (response)
        {
            if (response.IsSuccessStatusCode)
            {
                train.Ack(batch);
                stats.Accepted(batch.Count, sw.Elapsed);
                if (o.UploadRate > 0)
                    await Ignore(Task.Delay(TimeSpan.FromSeconds((double)batch.Count / o.UploadRate), ct));
                continue;
            }

            if (response.StatusCode == HttpStatusCode.TooManyRequests)
            {
                stats.TooManyRequests(sw.Elapsed);
                var retryAfter = response.Headers.RetryAfter?.Delta ?? TimeSpan.FromSeconds(1);
                await Ignore(Task.Delay(retryAfter + TimeSpan.FromMilliseconds(Random.Shared.Next(500)), ct));
                continue;
            }

            stats.Failure();
            await Ignore(Task.Delay(1000, ct));
        }
    }
}

async Task Scenario(CancellationToken ct)
{
    if (tunnel.Count == 0) return;
    if (!startOffline)
    {
        await Task.Delay(TimeSpan.FromSeconds(o.TunnelAt), ct);
        foreach (var t in tunnel) t.Online = false;
        Log($"{tunnel.Count} trains entered the tunnel");
    }

    await Task.Delay(TimeSpan.FromSeconds(o.TunnelFor), ct);
    foreach (var t in tunnel) t.Online = true;
    Log($"{tunnel.Count} trains reconnected, backlog={tunnel.Sum(t => t.Buffer.Count)}");
}

async Task Report(CancellationToken ct)
{
    var path = Path.Combine(o.Out, $"{o.Run}_emulator.csv");
    await using var csv = new StreamWriter(path);
    await csv.WriteLineAsync("elapsed_s,online,generated,sent,buffered,requests,rejected_429,failed,avg_latency_ms");
    using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
    var tick = 0;
    try
    {
        while (await timer.WaitForNextTickAsync(ct))
        {
            var online = trains.Count(t => t.Online);
            var generated = trains.Sum(t => t.LastSeq);
            var buffered = trains.Sum(t => (long)t.Buffer.Count);
            var latency = stats.TakeAvgLatencyMs();
            await csv.WriteLineAsync(string.Join(',',
                (int)clock.Elapsed.TotalSeconds, online, generated, stats.Sent, buffered, stats.Requests,
                stats.Rejected, stats.Failed, latency.ToString("F1", CultureInfo.InvariantCulture)));
            await csv.FlushAsync(CancellationToken.None);
            if (++tick % 5 == 0)
                Log($"online={online}/{trains.Count} sent={stats.Sent} buffered={buffered} " +
                    $"rejected_429={stats.Rejected} failed={stats.Failed} latency={latency:F1}ms");
        }
    }
    catch (OperationCanceledException) { }
}

void WriteExpected()
{
    var path = Path.Combine(o.Out, $"{o.Run}_expected.csv");
    using var csv = new StreamWriter(path);
    csv.WriteLine("train_id,last_seq,generated");
    foreach (var t in trains)
        csv.WriteLine($"{t.Id},{t.AckedSeq},{t.LastSeq}");
    Log($"expected -> {path}");
}

void Log(string message) => Console.WriteLine($"{DateTime.Now:HH:mm:ss} [{clock.Elapsed.TotalSeconds,6:F0}s] {message}");

static async Task Ignore(Task task)
{
    try { await task; }
    catch (OperationCanceledException) { }
}
