namespace Phanes.Task.Core.Options;

using System.Threading.Tasks;

/// <summary>
/// Execution-status store. Redis is REQUIRED: the replay guard, the duplicate
/// check and kill all read it, so the service refuses to start without it and
/// stops when it stays unavailable at runtime.
/// </summary>
public sealed class RedisOptions
{
    /// <summary>
    /// StackExchange.Redis connection string. Empty → startup fails. Left empty
    /// in committed appsettings; injected through the environment
    /// (PhanesTask__Redis__ConnectionString).
    /// </summary>
    public string ConnectionString { get; set; } = string.Empty;

    public string KeyPrefix { get; set; } = "phanes:task";

    /// <summary>
    /// How long status records (and kill markers) live after their last write.
    ///
    /// CONSTRAINT: this must clearly exceed the longest time a message can stay
    /// readable in the Kafka topic. The replay guard only works while the
    /// status record exists: if the record expires first, a redelivered event
    /// (a restart from an old or expired committed offset) is executed again.
    ///
    /// A message's worst-case lifetime is segment roll time + retention, not
    /// retention alone: a segment is only deleted once its NEWEST message is
    /// past retention, and a quiet topic keeps a segment open for the whole
    /// roll time. With the broker defaults (log.roll.hours=168,
    /// log.retention.hours=168 — verified on the dev broker, no topic
    /// override) that is 14 days. The default here is 30 days, about twice
    /// that. Raise it together with the topic's retention.ms / segment.ms; a
    /// topic with infinite retention cannot be covered by any TTL.
    /// </summary>
    public int StatusTtlSeconds { get; set; } = 30 * 24 * 3600;

    /// <summary>
    /// Runtime failures: attempts per status-store call on the processing path
    /// before the service gives up and stops (see StatusStoreGuard).
    /// </summary>
    public int RetryAttempts { get; set; } = 3;

    /// <summary>Wait between those attempts, multiplied by the attempt number.</summary>
    public int RetryBackoffMs { get; set; } = 200;

    /// <summary>
    /// UNIT TESTS ONLY. Replaces Redis with a process-local store that loses
    /// everything on exit and is invisible to other instances. Never falls
    /// back to it implicitly; nothing but this switch enables it.
    /// </summary>
    public bool UseInMemoryStoreForTests { get; set; }
}
