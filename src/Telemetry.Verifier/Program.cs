using Telemetry.Verifier;

// verify: порівнює results/<run>_expected.csv з тим, що лежить у ClickHouse (втрати, дублі).
// probe:  щосекунди міряє «вік» стану поїздів у PostgreSQL-репліці (для E3).
var command = args.FirstOrDefault(a => !a.StartsWith("--")) ?? "help";
var a = new Args(args);
try
{
    return command switch
    {
        "verify" => await Verify.RunAsync(a),
        "probe" => await Probe.RunAsync(a),
        _ => Help(),
    };
}
catch (Exception e) when (e is HttpRequestException or IOException or Npgsql.NpgsqlException)
{
    Console.Error.WriteLine($"error: {e.Message}");
    return 2;
}

static int Help()
{
    Console.WriteLine("""
        Usage:
          dotnet run --project src/Telemetry.Verifier -- verify --expected results/e4_expected.csv [--wait 600] [--optimize]
          dotnet run --project src/Telemetry.Verifier -- probe --run e3_priority --skip 100 [--duration 0]

        verify:
          --expected   CSV емулятора (train_id,last_seq,generated)
          --wait N     спершу дочекатися, поки черги спорожніють і кількість рядків перестане рости (до N с)
          --optimize   після перевірки зробити OPTIMIZE ... FINAL на кожному шарді і перевірити ще раз
          --all        друкувати всі поїзди (за замовчуванням лише ті, де є втрати чи дублі, і перші 10)
          --out        CSV з результатом (за замовчуванням поруч з expected: <run>_verify.csv)
          --clickhouse http://localhost:8123   --nodes http://localhost:8123,http://localhost:8124
          --rabbit-api http://localhost:15672

        probe:
          --run        ім'я прогону, CSV пишеться в results/<run>_state_age.csv
          --skip N     перші N поїздів (T-0001..T-000N) тунельні, решта рахуються як «живі»
          --duration   скільки секунд міряти, 0 = до Ctrl+C
          --postgres   рядок підключення до репліки (за замовчуванням localhost:5433)
        """);
    return 1;
}
