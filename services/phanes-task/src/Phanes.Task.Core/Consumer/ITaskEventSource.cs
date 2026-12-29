namespace Phanes.Task.Core.Consumer;

using System.Threading.Tasks;

/// <summary>One raw message pulled from the event stream.</summary>
public sealed record ConsumedMessage(byte[]? Value, int Partition, long Offset);

/// <summary>
/// The Task Loop's view of the event stream. Thin seam over the Kafka consumer
/// so the loop can be tested without a broker.
///
/// THREADING: used only from the Task Loop thread. Rebalance callbacks are
/// invoked on that same thread, from inside Poll (or Close).
///
/// Rebalances are INCREMENTAL (cooperative): each callback names only the
/// partitions that change hands. Partitions that are not named stay owned and
/// keep being consumed across the rebalance.
/// </summary>
public interface ITaskEventSource
{
    /// <summary>Partitions gained, in addition to those already owned.</summary>
    Action<IReadOnlyList<int>>? OnPartitionsAssigned { get; set; }

    /// <summary>
    /// Partitions about to be given up, while this instance still owns them:
    /// positions stored during the callback are still committed.
    /// </summary>
    Action<IReadOnlyList<int>>? OnPartitionsRevoked  { get; set; }

    /// <summary>
    /// Partitions this instance has already lost (it fell out of the group).
    /// They may have a new owner by now: nothing may be committed for them.
    /// </summary>
    Action<IReadOnlyList<int>>? OnPartitionsLost { get; set; }

    /// <summary>Connect and subscribe. Called once before the first Poll.</summary>
    void Open();

    /// <summary>Next message, or null if none arrived within the timeout.</summary>
    ConsumedMessage? Poll(TimeSpan timeout);

    /// <summary>
    /// Record the next offset to read for a partition (everything below it is
    /// done). The client's auto-commit flushes stored positions to the broker.
    /// </summary>
    void StorePosition(int partition, long nextOffset);

    /// <summary>Commit stored offsets and leave the group.</summary>
    void Close();
}
