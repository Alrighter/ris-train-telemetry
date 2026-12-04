using System.Globalization;

namespace Telemetry.Emulator;

public sealed record EmulatorOptions
{
    public int Trains { get; init; } = 10;
    public string Ingest { get; init; } = "http://localhost:5100";
    public string Endpoint { get; init; } = "/api/telemetry";
    public int Batch { get; init; } = 500;
    public int Seed { get; init; } = 42;
    public int Duration { get; init; }
    public int DrainTimeout { get; init; } = 600;
    public int TunnelTrains { get; init; }
    public int TunnelAt { get; init; } = 60;
    public int TunnelFor { get; init; } = 120;
    public int Backlog { get; init; }
    public int UploadRate { get; init; }
    public int MaxConnections { get; init; } = 256;
    public string Out { get; init; } = "results";
    public string Run { get; init; } = DateTime.Now.ToString("yyyyMMdd_HHmmss", CultureInfo.InvariantCulture);

    public static EmulatorOptions Parse(string[] args)
    {
        var o = new EmulatorOptions();
        return o with
        {
            Trains = Int(args, "--trains", o.Trains),
            Ingest = Str(args, "--ingest", o.Ingest),
            Endpoint = Str(args, "--endpoint", "queue") switch
            {
                "naive" => "/api/telemetry/naive",
                "queue" => "/api/telemetry",
                var custom => custom,
            },
            Batch = Int(args, "--batch", o.Batch),
            Seed = Int(args, "--seed", o.Seed),
            Duration = Int(args, "--duration", o.Duration),
            DrainTimeout = Int(args, "--drain-timeout", o.DrainTimeout),
            TunnelTrains = Int(args, "--tunnel-trains", o.TunnelTrains),
            TunnelAt = Int(args, "--tunnel-at", o.TunnelAt),
            TunnelFor = Int(args, "--tunnel-for", o.TunnelFor),
            Backlog = Int(args, "--backlog", o.Backlog),
            UploadRate = Int(args, "--upload-rate", o.UploadRate),
            MaxConnections = Int(args, "--max-connections", o.MaxConnections),
            Out = Str(args, "--out", o.Out),
            Run = Str(args, "--run", o.Run),
        };
    }

    private static string Str(string[] args, string name, string def)
    {
        var i = Array.IndexOf(args, name);
        return i >= 0 && i + 1 < args.Length ? args[i + 1] : def;
    }

    private static int Int(string[] args, string name, int def) =>
        int.Parse(Str(args, name, def.ToString(CultureInfo.InvariantCulture)), CultureInfo.InvariantCulture);
}
