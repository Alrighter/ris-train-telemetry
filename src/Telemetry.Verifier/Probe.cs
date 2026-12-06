using System.Diagnostics;
using System.Globalization;
using Npgsql;

namespace Telemetry.Verifier;

// Щосекунди читає train_state з репліки, як це робить дашборд, і пише «вік» стану (now() - last_ts):
// окремо для поїздів, що не були в тунелі (живий потік), і для тунельних.
public static class Probe
{
    private const string Sql = """
        SELECT count(*),
               count(*) FILTER (WHERE train_id > @boundary),
               coalesce(max(extract(epoch FROM clock_timestamp() - last_ts)) FILTER (WHERE train_id > @boundary), 0)::float8,
               coalesce(avg(extract(epoch FROM clock_timestamp() - last_ts)) FILTER (WHERE train_id > @boundary), 0)::float8,
               coalesce(max(extract(epoch FROM clock_timestamp() - last_ts)) FILTER (WHERE train_id <= @boundary), 0)::float8,
               CASE WHEN pg_last_wal_receive_lsn() IS NULL OR pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() THEN 0
                    ELSE extract(epoch FROM clock_timestamp() - pg_last_xact_replay_timestamp()) END::float8
        FROM train_state
        """;

    public static async Task<int> RunAsync(Args a)
    {
        var run = a.Str("--run", DateTime.Now.ToString("yyyyMMdd_HHmmss", CultureInfo.InvariantCulture));
        var skip = a.Int("--skip", 0);
        var duration = a.Int("--duration", 0);
        var connection = a.Str("--postgres",
            "Host=localhost;Port=5433;Username=telemetry;Password=telemetry;Database=telemetry");
        var outDir = a.Str("--out", "results");
        var boundary = $"T-{skip:D4}";

        Directory.CreateDirectory(outDir);
        var path = Path.Combine(outDir, $"{run}_state_age.csv");
        await using var csv = new StreamWriter(path);
        await csv.WriteLineAsync("elapsed_s,trains,live_trains,live_max_age_s,live_avg_age_s,tunnel_max_age_s,replica_lag_s,epoch_ms");
        Console.WriteLine($"probe run={run} live trains > {boundary} -> {path}");

        await using var db = NpgsqlDataSource.Create(connection);
        using var cts = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;
            cts.Cancel();
        };
        if (duration > 0) cts.CancelAfter(TimeSpan.FromSeconds(duration));

        var clock = Stopwatch.StartNew();
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        var tick = 0;
        try
        {
            while (await timer.WaitForNextTickAsync(cts.Token))
            {
                string line;
                try
                {
                    await using var cmd = db.CreateCommand(Sql);
                    cmd.Parameters.AddWithValue("boundary", boundary);
                    await using var r = await cmd.ExecuteReaderAsync(cts.Token);
                    await r.ReadAsync(cts.Token);
                    line = string.Join(',', (int)clock.Elapsed.TotalSeconds, r.GetInt64(0), r.GetInt64(1),
                        F(r.GetDouble(2)), F(r.GetDouble(3)), F(r.GetDouble(4)), F(r.GetDouble(5)),
                        DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                }
                catch (NpgsqlException e)
                {
                    Console.WriteLine($"query failed: {e.Message}");
                    continue;
                }

                await csv.WriteLineAsync(line);
                await csv.FlushAsync(CancellationToken.None);
                if (++tick % 5 == 0) Console.WriteLine(line);
            }
        }
        catch (OperationCanceledException) { }

        return 0;
    }

    private static string F(double v) => v.ToString("F3", CultureInfo.InvariantCulture);
}
