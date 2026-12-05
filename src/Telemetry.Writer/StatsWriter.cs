using Microsoft.Extensions.Options;

namespace Telemetry.Writer;

// Щосекундна статистика в CSV (Writer:StatsFile) і зведення в лог кожні 5 с.
public sealed class StatsWriter(WriterStats stats, IOptions<WriterOptions> options, ILogger<StatsWriter> logger)
    : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var path = options.Value.StatsFile;
        StreamWriter? csv = null;
        if (!string.IsNullOrWhiteSpace(path))
        {
            Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path))!);
            csv = new StreamWriter(path);
            await csv.WriteLineAsync("elapsed_s,written_live,written_backfill,batches,failed_batches,redelivered," +
                                     "invalid,state_updates,backfill_paused_ms,last_batch_ms,live_ready,backfill_ready,epoch_ms");
            logger.LogInformation("stats -> {Path}", Path.GetFullPath(path));
        }

        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        var tick = 0;
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                if (csv is not null)
                {
                    await csv.WriteLineAsync(string.Join(',',
                        (int)stats.Clock.Elapsed.TotalSeconds, stats.WrittenLive, stats.WrittenBackfill,
                        stats.Batches, stats.FailedBatches, stats.Redelivered, stats.Invalid, stats.StateUpdates,
                        stats.BackfillPausedMs, stats.LastBatchMs, stats.LiveReady, stats.BackfillReady,
                        DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()));
                    await csv.FlushAsync(CancellationToken.None);
                }

                if (++tick % 5 == 0)
                    logger.LogInformation(
                        "written live={Live} backfill={Backfill} batches={Batches} failed={Failed} " +
                        "redelivered={Redelivered} paused={Paused}ms last_batch={LastBatch}ms " +
                        "ready live={LiveReady} backfill={BackfillReady}",
                        stats.WrittenLive, stats.WrittenBackfill, stats.Batches, stats.FailedBatches,
                        stats.Redelivered, stats.BackfillPausedMs, stats.LastBatchMs, stats.LiveReady,
                        stats.BackfillReady);
            }
        }
        catch (OperationCanceledException) { }
        finally
        {
            if (csv is not null) await csv.DisposeAsync();
        }
    }
}
