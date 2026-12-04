using Microsoft.Extensions.Options;
using Telemetry.Contracts;
using Telemetry.Ingest;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls(builder.Configuration["urls"] ?? "http://localhost:5100");
builder.Logging.AddFilter("Microsoft.AspNetCore", LogLevel.Warning);
builder.Services.ConfigureHttpJsonOptions(o =>
{
    o.SerializerOptions.PropertyNamingPolicy = Contract.Json.PropertyNamingPolicy;
    o.SerializerOptions.PropertyNameCaseInsensitive = true;
});
builder.Services.Configure<IngestOptions>(builder.Configuration.GetSection("Ingest"));
builder.Services.Configure<ClickHouseOptions>(builder.Configuration.GetSection("ClickHouse"));

var ingestOptions = builder.Configuration.GetSection("Ingest").Get<IngestOptions>() ?? new IngestOptions();
var publisher = await QueuePublisher.CreateAsync(ingestOptions.Rabbit, ingestOptions.PublishChannels);

builder.Services.AddSingleton(publisher);
builder.Services.AddSingleton<IngestStats>();
builder.Services.AddSingleton<Deduplicator>();
builder.Services.AddSingleton<NaiveWriter>();
builder.Services.AddSingleton<QueueMonitor>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<QueueMonitor>());
builder.Services.AddHostedService<StatsWriter>();
builder.Services.AddSingleton(new SemaphoreSlim(ingestOptions.MaxInFlight, ingestOptions.MaxInFlight));

var app = builder.Build();

app.MapGet("/health", () => Results.Ok("ok"));

app.MapGet("/metrics", (IngestStats stats, QueueMonitor monitor) =>
    Results.Text(stats.ToPrometheus(monitor), "text/plain; version=0.0.4"));

app.MapPost("/api/admin/reset", (Deduplicator dedup, IngestStats stats) =>
{
    dedup.Reset();
    stats.Reset();
    return Results.Ok("reset");
});

app.MapPost("/api/telemetry", async (
    TelemetryBatch batch,
    QueuePublisher queue,
    QueueMonitor monitor,
    Deduplicator dedup,
    IngestStats stats,
    SemaphoreSlim inFlight,
    IOptions<IngestOptions> options,
    HttpContext http,
    CancellationToken ct) =>
{
    var o = options.Value;
    if (batch.Messages is not { Count: > 0 }) return Results.BadRequest("empty batch");

    if (!inFlight.Wait(0))
        return TooMany(http, stats, "in_flight", 1);

    stats.Enter();
    try
    {
        stats.Batch();
        var now = DateTimeOffset.UtcNow;
        var valid = batch.Messages.Where(m => Validator.IsValid(m, now, o)).ToList();
        var invalid = batch.Messages.Count - valid.Count;
        stats.InvalidMessages(invalid);

        var hasBackfill = valid.Any(m => Validator.IsBackfill(m, now, o));
        if (hasBackfill && monitor.BackfillDepth >= o.MaxBackfillDepth)
            return TooMany(http, stats, "backfill_full", o.RetryAfterSeconds);
        if (monitor.LiveDepth >= o.MaxLiveDepth)
            return TooMany(http, stats, "live_full", o.RetryAfterSeconds);

        var accepted = 0;
        var duplicates = 0;
        foreach (var group in valid.GroupBy(m => m.TrainId))
        {
            var slot = await dedup.AcquireAsync(group.Key, ct);
            try
            {
                var fresh = group.Where(m => m.Seq > slot.MaxSeq).OrderBy(m => m.Seq).DistinctBy(m => m.Seq).ToList();
                duplicates += group.Count() - fresh.Count;
                if (fresh.Count == 0) continue;

                var items = fresh
                    .Select(m => (Validator.IsBackfill(m, now, o) ? Contract.BackfillQueue : Contract.LiveQueue,
                                  m with { ReceivedAt = now }))
                    .ToList();

                await queue.PublishAsync(items, (q, m) =>
                {
                    slot.MaxSeq = m.Seq;
                    stats.Accepted(q == Contract.BackfillQueue);
                    accepted++;
                });
            }
            finally
            {
                slot.Release();
            }
        }

        stats.Duplicate(duplicates);
        return Results.Accepted(value: new { accepted, duplicates, invalid });
    }
    catch (Exception e) when (e is not OperationCanceledException)
    {
        stats.PublishError();
        app.Logger.LogWarning("publish failed: {Message}", e.Message);
        return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
    }
    finally
    {
        stats.Leave();
        inFlight.Release();
    }
});

app.MapPost("/api/telemetry/naive", async (
    TelemetryBatch batch,
    NaiveWriter writer,
    IngestStats stats,
    IOptions<IngestOptions> options,
    CancellationToken ct) =>
{
    if (batch.Messages is not { Count: > 0 }) return Results.BadRequest("empty batch");

    stats.Enter();
    try
    {
        stats.Batch();
        var now = DateTimeOffset.UtcNow;
        foreach (var m in batch.Messages)
        {
            if (!Validator.IsValid(m, now, options.Value))
            {
                stats.InvalidMessages(1);
                continue;
            }

            await writer.InsertAsync(m with { ReceivedAt = now }, ct);
            stats.NaiveInsert();
        }

        return Results.Accepted();
    }
    catch (Exception e) when (e is not OperationCanceledException)
    {
        stats.NaiveFailure();
        app.Logger.LogWarning("naive insert failed: {Message}", e.Message);
        return Results.StatusCode(StatusCodes.Status500InternalServerError);
    }
    finally
    {
        stats.Leave();
    }
});

app.Lifetime.ApplicationStopping.Register(() => publisher.DisposeAsync().AsTask().GetAwaiter().GetResult());
app.Logger.LogInformation(
    "Ingest started: rabbit={Rabbit} channels={Channels} max_in_flight={MaxInFlight} " +
    "max_depth live={MaxLive} backfill={MaxBackfill} backfill_threshold={Threshold}s",
    ingestOptions.Rabbit, ingestOptions.PublishChannels, ingestOptions.MaxInFlight,
    ingestOptions.MaxLiveDepth, ingestOptions.MaxBackfillDepth, ingestOptions.BackfillThresholdSeconds);
app.Run();

static IResult TooMany(HttpContext http, IngestStats stats, string reason, int retryAfterSeconds)
{
    stats.Reject(reason);
    http.Response.Headers.RetryAfter = retryAfterSeconds.ToString();
    return Results.StatusCode(StatusCodes.Status429TooManyRequests);
}
