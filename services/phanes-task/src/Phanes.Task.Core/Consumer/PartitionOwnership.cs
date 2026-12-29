using System.Collections.Concurrent;
using Phanes.Task.Core.Model;

namespace Phanes.Task.Core.Consumer;

using System.Threading.Tasks;

/// <summary>
/// Tells actors whether an event they hold was read under the partition
/// assignment that is still in force.
///
/// The loop bumps a partition's epoch every time ownership of it changes
/// (assigned, revoked, lost) and stamps each envelope with the epoch at
/// dispatch. An envelope whose epoch is no longer current belongs to a
/// partition this instance has given up since — possibly regained, but then
/// Kafka redelivers the event under the new epoch. For such an envelope the
/// actor must not start work, must not write status and must not report to
/// the watermark: the partition's current owner does all of that.
///
/// THREADING: written by the Task Loop thread (rebalance callbacks), read by
/// actors on the thread pool.
/// </summary>
public sealed class PartitionOwnership
{
    private readonly ConcurrentDictionary<int, long> _epochs = new();

    public long Epoch(int partition) => _epochs.GetValueOrDefault(partition);

    /// <summary>Ownership of the partition changed hands (either direction).</summary>
    public void Changed(int partition) => _epochs.AddOrUpdate(partition, 1, static (_, epoch) => epoch + 1);

    public bool IsCurrent(TaskEventEnvelope envelope) => Epoch(envelope.Partition) == envelope.Epoch;
}
