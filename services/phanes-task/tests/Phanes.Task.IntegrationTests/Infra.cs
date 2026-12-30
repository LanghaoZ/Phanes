using System.Net.Sockets;

// Not under Phanes.Task.* on purpose: inside that namespace `Task` binds to
// the namespace instead of System.Threading.Tasks.Task.
namespace IntegrationTests;

/// <summary>
/// Where the dev infra lives and whether it answers. Defaults match
/// deploy/infra.dev.yml; override with PHANES_ITEST_REDIS / PHANES_ITEST_KAFKA.
/// </summary>
internal static class Infra
{
    public static string Redis { get; } = Env("PHANES_ITEST_REDIS", "localhost:6379");
    public static string Kafka { get; } = Env("PHANES_ITEST_KAFKA", "localhost:9092");

    /// <summary>
    /// Set by `task.sh itest`: an unreachable dependency then fails the test
    /// instead of skipping it, so an explicit integration run cannot pass by
    /// running nothing.
    /// </summary>
    public static bool Required { get; } = Env("PHANES_ITEST_REQUIRE_INFRA", "") is "1" or "true";

    private static readonly Lazy<bool> RedisUp = new(() => CanConnect(Redis));
    private static readonly Lazy<bool> KafkaUp = new(() => CanConnect(Kafka));

    public static string? SkipReasonForRedis => SkipReason("Redis", Redis, RedisUp);
    public static string? SkipReasonForKafka => SkipReason("Kafka", Kafka, KafkaUp);

    private static string? SkipReason(string name, string endpoint, Lazy<bool> up)
        => Required || up.Value
            ? null
            : $"{name} is not reachable at {endpoint} — start it with scripts/dev/task.sh infra";

    private static string Env(string name, string fallback)
        => Environment.GetEnvironmentVariable(name) is { Length: > 0 } value ? value : fallback;

    private static bool CanConnect(string endpoint)
    {
        var first = endpoint.Split(',')[0];
        var parts = first.Split(':');
        try
        {
            using var client = new TcpClient();
            return client.ConnectAsync(parts[0], int.Parse(parts[1])).Wait(TimeSpan.FromSeconds(2))
                   && client.Connected;
        }
        catch
        {
            return false;
        }
    }
}

/// <summary>A Fact that runs the real host against the dev Kafka and Redis; skipped when either is down.</summary>
public sealed class HostFactAttribute : FactAttribute
{
    public HostFactAttribute() => Skip = Infra.SkipReasonForKafka ?? Infra.SkipReasonForRedis;
}

/// <summary>The Theory form of <see cref="HostFactAttribute"/>.</summary>
public sealed class HostTheoryAttribute : TheoryAttribute
{
    public HostTheoryAttribute() => Skip = Infra.SkipReasonForKafka ?? Infra.SkipReasonForRedis;
}

/// <summary>A Fact that needs the dev Redis; skipped when it is not running.</summary>
public sealed class RedisFactAttribute : FactAttribute
{
    public RedisFactAttribute() => Skip = Infra.SkipReasonForRedis;
}

/// <summary>A Fact that needs the dev Kafka broker; skipped when it is not running.</summary>
public sealed class KafkaFactAttribute : FactAttribute
{
    public KafkaFactAttribute() => Skip = Infra.SkipReasonForKafka;
}
