using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Google.Protobuf;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Phanes.Task.Contracts;
using Phanes.Task.Core.Consumer;
using Phanes.Task.Core.Dispatch;
using Phanes.Task.Core.Options;
using Xunit.Abstractions;

namespace IntegrationTests;

/// <summary>
/// KafkaTaskEventPublisher and KafkaTaskEventSource against the real dev
/// broker. Every test gets its own 3-partition topic and consumer group, both
/// deleted afterwards.
///
/// Tests are synchronous on purpose: the source is single-threaded by
/// contract and reports rebalances on the polling thread.
/// </summary>
[Trait("Category", "Integration")]
public sealed class KafkaAdapterTests : IDisposable
{
    private const int Partitions = 3;
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(45);

    private readonly ITestOutputHelper _output;
    private readonly string _topic = $"phanes.itest.{Guid.NewGuid():N}";
    private readonly string _group = $"phanes-itest-{Guid.NewGuid():N}";
    private readonly IAdminClient _admin;
    private readonly List<KafkaTaskEventSource> _sources = [];
    private readonly KafkaTaskEventPublisher _publisher;

    public KafkaAdapterTests(ITestOutputHelper output)
    {
        _output = output;
        _admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Infra.Kafka }).Build();
        _admin.CreateTopicsAsync([new TopicSpecification { Name = _topic, NumPartitions = Partitions, ReplicationFactor = 1 }])
            .GetAwaiter().GetResult();
        _publisher = new KafkaTaskEventPublisher(KafkaOptions(), NullLogger<KafkaTaskEventPublisher>.Instance);
    }

    public void Dispose()
    {
        foreach (var source in _sources)
        {
            source.Close(); // idempotent
        }
        _publisher.Dispose();
        try
        {
            _admin.DeleteGroupsAsync([_group]).GetAwaiter().GetResult();
        }
        catch (Exception ex)
        {
            _output.WriteLine($"cleanup: group not deleted ({ex.Message})");
        }
        try
        {
            _admin.DeleteTopicsAsync([_topic]).GetAwaiter().GetResult();
        }
        catch (Exception ex)
        {
            _output.WriteLine($"cleanup: topic not deleted ({ex.Message})");
        }
        _admin.Dispose();
    }

    // ------------------------------------------------------------- publisher

    [KafkaFact]
    public void Published_events_round_trip_and_each_task_stays_on_one_partition_in_order()
    {
        var sent = new List<TaskEvent>();
        for (var i = 0; i < 30; i++)
        {
            sent.Add(Event($"task-{i % 6}", $"ev-{i:D2}", content: $"payload-{i}"));
        }
        Publish(sent);

        var source = OpenSource(out _);
        var received = PollEvents(source, sent.Count);

        Assert.Equal(
            sent.OrderBy(e => e.EventId, StringComparer.Ordinal),
            received.Select(r => r.Event).OrderBy(e => e.EventId, StringComparer.Ordinal));

        foreach (var task in received.GroupBy(r => r.Event.TaskId))
        {
            // Keyed by task_id: one partition per task, offsets in publish order.
            Assert.Single(task.Select(r => r.Partition).Distinct());
            var inOffsetOrder = task.OrderBy(r => r.Offset).Select(r => r.Event.EventId).ToList();
            Assert.Equal(inOffsetOrder.OrderBy(id => id, StringComparer.Ordinal), inOffsetOrder);
        }
        _output.WriteLine("partitions used: " + string.Join(",", received.Select(r => r.Partition).Distinct().Order()));
    }

    // ---------------------------------------------------------------- source

    [KafkaFact]
    public void Assignment_is_reported_on_the_polling_thread()
    {
        var source = OpenSource(out var membership);

        PollUntil(() => membership.Owned.Count == Partitions, source);

        Assert.Equal([0, 1, 2], membership.Owned.Order());
        Assert.All(membership.CallbackThreads, id => Assert.Equal(Environment.CurrentManagedThreadId, id));
    }

    [KafkaFact]
    public void Only_stored_positions_are_committed_and_the_next_consumer_resumes_there()
    {
        Publish(Enumerable.Range(0, 5).Select(i => Event("task-solo", $"ev-{i}")));

        var first = OpenSource(out _);
        var seen = PollEvents(first, 5);
        var partition = seen[0].Partition;
        Assert.Equal(new[] { "ev-0", "ev-1", "ev-2", "ev-3", "ev-4" }, seen.Select(r => r.Event.EventId));

        // All five were handed out, but only the first three are declared done.
        var resumeAt = seen[2].Offset + 1;
        first.StorePosition(partition, resumeAt);
        first.Close();

        Assert.Equal(resumeAt, CommittedOffset(partition));
        foreach (var other in Enumerable.Range(0, Partitions).Where(p => p != partition))
        {
            Assert.Null(CommittedOffset(other));
        }

        var second = OpenSource(out _);
        var redelivered = PollEvents(second, 2);
        Assert.Equal(new[] { "ev-3", "ev-4" }, redelivered.Select(r => r.Event.EventId));
        Assert.Equal(resumeAt, redelivered[0].Offset);
        Assert.Empty(PollFor(second, TimeSpan.FromSeconds(2)));
    }

    [KafkaFact]
    public void Nothing_stored_means_nothing_committed_and_everything_is_redelivered()
    {
        Publish(Enumerable.Range(0, 4).Select(i => Event("task-solo", $"ev-{i}")));

        var first = OpenSource(out _);
        var seen = PollEvents(first, 4);
        first.Close();

        Assert.Null(CommittedOffset(seen[0].Partition));

        var second = OpenSource(out _);
        Assert.Equal(seen.Select(r => (r.Event.EventId, r.Offset)), PollEvents(second, 4).Select(r => (r.Event.EventId, r.Offset)));
    }

    [KafkaFact]
    public void A_second_member_takes_over_part_of_the_partitions()
    {
        var a = OpenSource(out var membershipA);
        PollUntil(() => membershipA.Owned.Count == Partitions, a);

        var b = OpenSource(out var membershipB);
        PollUntil(
            () => membershipA.Owned.Count > 0 && membershipB.Owned.Count > 0
                  && membershipA.Owned.Count + membershipB.Owned.Count == Partitions,
            a, b);

        Assert.Empty(membershipA.Owned.Intersect(membershipB.Owned));
        Assert.Equal([0, 1, 2], membershipA.Owned.Concat(membershipB.Owned).Order());

        // Cooperative assignment: A gives up exactly the partitions that moved
        // to B, once. A partition A retains is never revoked (an eager
        // strategy would take all three back and hand some out again), and
        // nothing was reported as lost.
        Assert.Equal(membershipB.Owned.Order(), membershipA.Revocations.SelectMany(r => r).Order());
        Assert.Empty(membershipA.Revocations.SelectMany(r => r).Intersect(membershipA.Owned));
        Assert.Empty(membershipB.Revocations);
        Assert.Empty(membershipA.Losses);
        Assert.Empty(membershipB.Losses);
        _output.WriteLine($"A owns [{string.Join(",", membershipA.Owned.Order())}], B owns [{string.Join(",", membershipB.Owned.Order())}]");
        _output.WriteLine("A was revoked: " + string.Join(" then ", membershipA.Revocations.Select(r => $"[{string.Join(",", r)}]")));

        // Each side only receives what it owns.
        Publish(Enumerable.Range(0, 30).Select(i => Event($"task-{i}", $"ev-{i:D2}")));
        var received = new List<(char Member, int Partition)>();
        var deadline = Stopwatch.StartNew();
        while (received.Count < 30 && deadline.Elapsed < Patience)
        {
            if (a.Poll(TimeSpan.FromMilliseconds(100)) is { } fromA) received.Add(('A', fromA.Partition));
            if (b.Poll(TimeSpan.FromMilliseconds(100)) is { } fromB) received.Add(('B', fromB.Partition));
        }
        Assert.Equal(30, received.Count);
        Assert.All(received, r => Assert.Contains(r.Partition, r.Member == 'A' ? membershipA.Owned : membershipB.Owned));
    }

    // ---------------------------------------------------------------- helpers

    private sealed class Membership
    {
        public HashSet<int> Owned { get; } = [];
        public List<IReadOnlyList<int>> Revocations { get; } = [];
        public List<IReadOnlyList<int>> Losses { get; } = [];
        public List<int> CallbackThreads { get; } = [];
    }

    private IOptions<TaskOptions> KafkaOptions() => Options.Create(new TaskOptions
    {
        Kafka = new KafkaOptions { BootstrapServers = Infra.Kafka, Topic = _topic, ConsumerGroup = _group },
    });

    /// <summary>
    /// Membership is tracked as add-on-assign / remove-on-revoke, which is
    /// correct for both eager and cooperative assignment.
    /// </summary>
    private KafkaTaskEventSource OpenSource(out Membership membership)
    {
        var state = membership = new Membership();
        var source = new KafkaTaskEventSource(KafkaOptions(), NullLogger<KafkaTaskEventSource>.Instance)
        {
            OnPartitionsAssigned = partitions =>
            {
                state.CallbackThreads.Add(Environment.CurrentManagedThreadId);
                state.Owned.UnionWith(partitions);
            },
            OnPartitionsRevoked = partitions =>
            {
                state.CallbackThreads.Add(Environment.CurrentManagedThreadId);
                state.Revocations.Add(partitions);
                state.Owned.ExceptWith(partitions);
            },
            OnPartitionsLost = partitions =>
            {
                state.CallbackThreads.Add(Environment.CurrentManagedThreadId);
                state.Losses.Add(partitions);
                state.Owned.ExceptWith(partitions);
            },
        };
        _sources.Add(source);
        source.Open();
        return source;
    }

    private static TaskEvent Event(string taskId, string eventId, string content = "")
        => new() { TaskType = "phanes.itest", TaskId = taskId, EventId = eventId, Content = content, Kind = TaskEventKind.Work };

    private void Publish(IEnumerable<TaskEvent> events)
    {
        foreach (var evt in events)
        {
            _publisher.PublishAsync(evt, CancellationToken.None).GetAwaiter().GetResult();
        }
    }

    private static void PollUntil(Func<bool> condition, params KafkaTaskEventSource[] sources)
    {
        var deadline = Stopwatch.StartNew();
        while (!condition())
        {
            Assert.True(deadline.Elapsed < Patience, "condition not reached in time");
            foreach (var source in sources)
            {
                Assert.Null(source.Poll(TimeSpan.FromMilliseconds(100)));
            }
        }
    }

    private static List<(TaskEvent Event, int Partition, long Offset)> PollEvents(KafkaTaskEventSource source, int count)
    {
        var received = new List<(TaskEvent, int, long)>();
        var deadline = Stopwatch.StartNew();
        while (received.Count < count)
        {
            Assert.True(deadline.Elapsed < Patience, $"received {received.Count} of {count} events in time");
            if (source.Poll(TimeSpan.FromMilliseconds(200)) is { } message)
            {
                received.Add((TaskEvent.Parser.ParseFrom(message.Value), message.Partition, message.Offset));
            }
        }
        return received;
    }

    private static List<ConsumedMessage> PollFor(KafkaTaskEventSource source, TimeSpan duration)
    {
        var received = new List<ConsumedMessage>();
        var clock = Stopwatch.StartNew();
        while (clock.Elapsed < duration)
        {
            if (source.Poll(TimeSpan.FromMilliseconds(200)) is { } message)
            {
                received.Add(message);
            }
        }
        return received;
    }

    /// <summary>The group's committed offset on the broker, or null if none.</summary>
    private long? CommittedOffset(int partition)
    {
        var result = _admin.ListConsumerGroupOffsetsAsync(
                [new ConsumerGroupTopicPartitions(_group, [new TopicPartition(_topic, partition)])])
            .GetAwaiter().GetResult();
        var offset = result.Single().Partitions.Single().Offset;
        return offset == Offset.Unset ? null : offset.Value;
    }
}
