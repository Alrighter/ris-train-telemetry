using Microsoft.Extensions.Options;

namespace Telemetry.Ingest;

public sealed class StatsWriter(IngestStats stats, QueueMonitor monitor, IOptions<IngestOptions> options, ILogger<StatsWriter> logger)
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
            await csv.WriteLineAsync("elapsed_s,accepted_live,accepted_backfill,duplicates,invalid,rejected_429," +
                                     "publish_errors,naive_inserted,naive_failed,in_flight,live_depth,backfill_depth");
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
                        (int)stats.Clock.Elapsed.TotalSeconds, stats.AcceptedLive, stats.AcceptedBackfill,
                        stats.Duplicates, stats.Invalid, stats.Rejected, stats.PublishErrors,
                        stats.NaiveInserted, stats.NaiveFailed, stats.InFlight,
                        monitor.LiveDepth, monitor.BackfillDepth));
                    await csv.FlushAsync(CancellationToken.None);
                }

                if (++tick % 5 == 0)
                    logger.LogInformation(
                        "live={Live} backfill={Backfill} dup={Dup} rejected={Rejected} naive={Naive}/{NaiveFailed} " +
                        "depth live={LiveDepth} backfill={BackfillDepth} in_flight={InFlight}",
                        stats.AcceptedLive, stats.AcceptedBackfill, stats.Duplicates, stats.Rejected,
                        stats.NaiveInserted, stats.NaiveFailed, monitor.LiveDepth, monitor.BackfillDepth, stats.InFlight);
            }
        }
        catch (OperationCanceledException) { }
        finally
        {
            if (csv is not null) await csv.DisposeAsync();
        }
    }
}
