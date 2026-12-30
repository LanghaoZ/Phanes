namespace Phanes.Task.Core.Status;

using System.Threading.Tasks;

public enum StatusWriteResult
{
    Applied,
    /// <summary>A same-or-higher non-terminal rank is already recorded (duplicate delivery).</summary>
    Stale,
    /// <summary>The event already has a terminal status.</summary>
    AlreadyTerminal,
}

/// <param name="Executions">
/// How many times the task code ran to an outcome (returned or threw) for this
/// event, across all instances. 1 is the normal case; more means the event was
/// executed again — the visible cost of at-least-once delivery.
/// </param>
public sealed record EventStatusRecord(
    string EventId,
    ExecutionStatus Status,
    string? Error,
    string? CompletionReason,
    DateTimeOffset UpdatedAt,
    long Executions = 0);

/// <summary>
/// Durable per-event execution status plus a per-task kill marker. Keyed by
/// (task_type, task_id, event_id). This is load-bearing for idempotency —
/// the loop and actor consult it to skip replays and duplicate deliveries —
/// not just a query surface.
/// </summary>
public interface IExecutionStatusStore
{
    /// <summary>Monotonic CAS write; see ExecutionStatus ranks.</summary>
    Task<StatusWriteResult> TrySetAsync(
        string taskType, string taskId, string eventId, ExecutionStatus status,
        string? error = null, string? completionReason = null, CancellationToken ct = default);

    Task<bool> IsCompletedAsync(string taskType, string taskId, string eventId, CancellationToken ct = default);

    /// <summary>
    /// Count one finished run of the task code for this event and return the
    /// new total. Independent of the status CAS: a run whose terminal write
    /// then loses the race is still counted. Interrupted runs (shutdown, kill)
    /// are not counted by the caller.
    /// </summary>
    Task<long> RecordExecutionAsync(string taskType, string taskId, string eventId, CancellationToken ct = default);

    Task MarkKilledAsync(string taskType, string taskId, CancellationToken ct = default);
    Task<bool> IsKilledAsync(string taskType, string taskId, CancellationToken ct = default);

    Task<IReadOnlyList<EventStatusRecord>> GetEventsAsync(string taskType, string taskId, CancellationToken ct = default);
}
