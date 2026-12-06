using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;
using Telemetry.Contracts;

namespace Telemetry.Writer;

// Поточний стан поїздів у PostgreSQL (primary). З пачки для кожного поїзда береться показання
// з найбільшим ts, і рядок оновлюється тільки якщо воно новіше за збережене: старі показання
// з backfill не перетирають свіжий стан.
public sealed class StateSink(IOptions<PostgresOptions> options) : IAsyncDisposable
{
    private const string UpsertSql = """
        INSERT INTO train_state AS s (train_id, last_seq, last_ts, lat, lon, speed_kmh, motor_temp_c,
                                      brake_pressure_bar, line_voltage_v, received_at, updated_at)
        SELECT t.*, now()
        FROM unnest(@train_id, @seq, @ts, @lat, @lon, @speed, @temp, @brake, @voltage, @received)
             AS t(train_id, last_seq, last_ts, lat, lon, speed_kmh, motor_temp_c,
                  brake_pressure_bar, line_voltage_v, received_at)
        ORDER BY t.train_id
        ON CONFLICT (train_id) DO UPDATE SET
            last_seq = EXCLUDED.last_seq,
            last_ts = EXCLUDED.last_ts,
            lat = EXCLUDED.lat,
            lon = EXCLUDED.lon,
            speed_kmh = EXCLUDED.speed_kmh,
            motor_temp_c = EXCLUDED.motor_temp_c,
            brake_pressure_bar = EXCLUDED.brake_pressure_bar,
            line_voltage_v = EXCLUDED.line_voltage_v,
            received_at = EXCLUDED.received_at,
            updated_at = now()
        WHERE s.last_ts < EXCLUDED.last_ts
        """;

    private readonly NpgsqlDataSource _db = NpgsqlDataSource.Create(options.Value.ConnectionString);

    // ORDER BY train_id у запиті: кілька конвеєрів чи екземплярів writer-а блокують рядки
    // в однаковому порядку, тож взаємних блокувань між ними немає.
    public async Task<int> UpsertAsync(IReadOnlyList<TelemetryMessage> rows, CancellationToken ct)
    {
        var latest = rows
            .GroupBy(m => m.TrainId)
            .Select(g => g.MaxBy(m => m.Ts)!)
            .ToList();

        await using var cmd = _db.CreateCommand(UpsertSql);
        cmd.Parameters.AddWithValue("train_id", latest.Select(m => m.TrainId).ToArray());
        cmd.Parameters.AddWithValue("seq", latest.Select(m => m.Seq).ToArray());
        cmd.Parameters.AddWithValue("ts", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz,
            latest.Select(m => m.Ts.UtcDateTime).ToArray());
        cmd.Parameters.AddWithValue("lat", latest.Select(m => m.Lat).ToArray());
        cmd.Parameters.AddWithValue("lon", latest.Select(m => m.Lon).ToArray());
        cmd.Parameters.AddWithValue("speed", latest.Select(m => m.SpeedKmh).ToArray());
        cmd.Parameters.AddWithValue("temp", latest.Select(m => m.MotorTempC).ToArray());
        cmd.Parameters.AddWithValue("brake", latest.Select(m => m.BrakePressureBar).ToArray());
        cmd.Parameters.AddWithValue("voltage", latest.Select(m => m.LineVoltageV).ToArray());
        cmd.Parameters.AddWithValue("received", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz,
            latest.Select(m => m.ReceivedAt?.UtcDateTime).ToArray());
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    public ValueTask DisposeAsync() => _db.DisposeAsync();
}
