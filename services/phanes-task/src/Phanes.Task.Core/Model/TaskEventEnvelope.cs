namespace Phanes.Task.Core.Model;

using System.Threading.Tasks;

/// <summary>
/// A TaskEvent plus the Kafka coordinates it was consumed from. Transport
/// metadata stays out of the proto contract; the envelope carries it from the
/// Task Loop to the actor so completion can later be reported per offset
/// (WatermarkManager).
///
/// <paramref name="Epoch"/> is the partition's ownership epoch at dispatch
/// (see PartitionOwnership): it tells the actor whether this instance still
/// owns the partition under the assignment the event was read in.
/// </summary>
public sealed record TaskEventEnvelope(TaskEvent Event, int Partition, long Offset, long Epoch = 0);
