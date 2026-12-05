using System.Globalization;

namespace Telemetry.Verifier;

public sealed class Args(string[] args)
{
    public string Str(string name, string def)
    {
        var i = Array.IndexOf(args, name);
        return i >= 0 && i + 1 < args.Length ? args[i + 1] : def;
    }

    public int Int(string name, int def) =>
        int.Parse(Str(name, def.ToString(CultureInfo.InvariantCulture)), CultureInfo.InvariantCulture);

    public bool Flag(string name) => args.Contains(name);
}
