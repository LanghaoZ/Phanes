namespace Phanes.Task.Core.Options;

using System.Threading.Tasks;

/// <summary>Actor and loop configuration. Maps to "PhanesTask:Worker".</summary>
public sealed class WorkerOptions
{
    public double ActorIdleTimeoutSeconds  { get; set; } = 300;
    public double ActorScanIntervalSeconds { get; set; } = 30;
    public int    ActorMailboxCapacity     { get; set; } = 64;

    /// <summary>Cross-task follow-up hops allowed before the actor refuses to emit.</summary>
    public int MaxChainDepth { get; set; } = 64;

    /// <summary>
    /// Lease on an event while it executes. The owner renews it every third of
    /// this; if the owner dies, another instance may execute the event once the
    /// lease has run out. So this is (a) how long a redelivered event waits
    /// after a hard kill, and (b) how long a process may freeze before a second
    /// instance takes its events and both run. A third of it is also the most
    /// a kill takes to reach an execution whose partition has moved to another
    /// instance (the renewal brings the news). Keep it at or below
    /// Kafka:SessionTimeoutMs: then the lease of a dead instance has already
    /// expired by the time its partitions reach another one.
    /// </summary>
    public double ClaimLeaseSeconds { get; set; } = 30;

    /// <summary>
    /// How often an actor asks again for an event that another instance is
    /// executing (partition moved mid-execution).
    /// </summary>
    public double ClaimRetrySeconds { get; set; } = 2;

    /// <summary>How often the loop evaluates the watermark and stores advanced offsets.</summary>
    public double WatermarkCommitIntervalSeconds { get; set; } = 2;

    /// <summary>
    /// A partition whose watermark has not advanced for this long while
    /// completions are pending (and no live actor owns the gap) is reported
    /// as stuck. Phase 1 only reports; it never force-advances.
    /// </summary>
    public double WatermarkStuckSeconds { get; set; } = 300;
}
