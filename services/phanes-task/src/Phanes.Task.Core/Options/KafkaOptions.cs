namespace Phanes.Task.Core.Options;

using System.Threading.Tasks;

/// <summary>
/// Kafka client configuration. Maps to "PhanesTask:Kafka" in appsettings.
/// </summary>
public sealed class KafkaOptions
{
    public string BootstrapServers { get; set; } = string.Empty;
    public string Topic { get; set; } = string.Empty;
    public string ConsumerGroup { get; set; } = string.Empty;
    public int PollTimeoutMs { get; set; } = 500;

    /// <summary>
    /// How long the group coordinator waits without a heartbeat before it
    /// declares this instance dead and gives its partitions to another. This
    /// is the failover delay after a crash (a graceful stop leaves the group
    /// at once). 45 s is the client default; lower means faster failover and
    /// less tolerance for pauses. Must stay above the 3 s heartbeat interval
    /// and inside the broker's group.min/max.session.timeout.ms.
    /// </summary>
    public int SessionTimeoutMs { get; set; } = 45000;
}
