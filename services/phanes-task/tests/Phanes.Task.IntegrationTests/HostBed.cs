using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Phanes.Task.Contracts;
using StackExchange.Redis;
using Xunit.Abstractions;

namespace IntegrationTests;

/// <summary>
/// Everything one scenario test owns on the shared dev infra: a topic, a
/// consumer group, a Redis key prefix and the host processes it starts. All of
/// it is removed on dispose. Assertions go through the host's HTTP API and the
/// broker's own view of the group (committed offsets, members), never logs.
/// </summary>
internal sealed class HostBed : IAsyncDisposable
{
    public static readonly TimeSpan Patience = TimeSpan.FromSeconds(90);

    /// <summary>Lease the bed's hosts take on an executing event, unless a test overrides it.</summary>
    public const int LeaseSeconds = 6;

    private readonly ITestOutputHelper _output;
    private readonly IAdminClient _admin;
    private readonly IConsumer<Ignore, byte[]> _reader;
    private readonly List<HostProcess> _hosts = [];
    private readonly Stopwatch _clock = Stopwatch.StartNew();

    public HostBed(ITestOutputHelper output, int partitions)
    {
        _output = output;
        Partitions = partitions;
        _admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Infra.Kafka }).Build();
        _admin.CreateTopicsAsync([new TopicSpecification { Name = Topic, NumPartitions = partitions, ReplicationFactor = 1 }])
            .GetAwaiter().GetResult();
        // Reads the topic and its end offsets directly. Never subscribes, so it
        // is not a member of any group and commits nothing.
        _reader = new ConsumerBuilder<Ignore, byte[]>(new ConsumerConfig
        {
            BootstrapServers = Infra.Kafka,
            GroupId = $"phanes-itest-reader-{Guid.NewGuid():N}",
            EnableAutoCommit = false,
        }).Build();
    }

    public string Topic { get; } = $"phanes.itest.host.{Guid.NewGuid():N}";
    public string Group { get; } = $"phanes-itest-host-{Guid.NewGuid():N}";
    public string Prefix { get; } = $"phanes:itest:host:{Guid.NewGuid():N}";
    public int Partitions { get; }

    public void Note(string message) => _output.WriteLine($"[{_clock.Elapsed.TotalSeconds,6:0.0}s] {message}");

    // ---------------------------------------------------------------- hosts

    /// <summary>
    /// Environment for a host on this bed. The phanes-config overlay is
    /// switched off (an empty Url disables it): it sits ABOVE environment
    /// variables and a document on the dev config service could otherwise
    /// replace the topic, group or timings under the test.
    /// </summary>
    public Dictionary<string, string> Environment(Action<Dictionary<string, string>>? adjust = null)
    {
        var env = new Dictionary<string, string>
        {
            ["PhanesTask__ConfigService__Url"] = "",
            ["PhanesTask__Kafka__BootstrapServers"] = Infra.Kafka,
            ["PhanesTask__Kafka__Topic"] = Topic,
            ["PhanesTask__Kafka__ConsumerGroup"] = Group,
            // Failover after a hard kill in ~6 s instead of the 45 s default.
            ["PhanesTask__Kafka__SessionTimeoutMs"] = "6000",
            // Lease on an executing event: as long as the session timeout, so
            // a killed host's leases run out by the time its partitions reach
            // somebody else. Renewed every 2 s; a waiting host asks every second.
            ["PhanesTask__Worker__ClaimLeaseSeconds"] = LeaseSeconds.ToString(),
            ["PhanesTask__Worker__ClaimRetrySeconds"] = "1",
            ["PhanesTask__Redis__ConnectionString"] = Infra.Redis,
            ["PhanesTask__Redis__KeyPrefix"] = Prefix,
        };
        adjust?.Invoke(env);
        return env;
    }

    public async Task<HostProcess> StartHostAsync(string name, Action<Dictionary<string, string>>? adjust = null)
    {
        var host = HostProcess.Start(name, Environment(adjust));
        _hosts.Add(host);
        await host.WaitUntilReadyAsync(TimeSpan.FromSeconds(60));

        // The bed's settings really are the ones in effect.
        var kafka = (await host.OptionsAsync()).GetProperty("kafka");
        Assert.Equal(Topic, kafka.GetProperty("topic").GetString());
        Assert.Equal(Group, kafka.GetProperty("consumerGroup").GetString());
        Note($"{name} ready on :{host.Port}");
        return host;
    }

    /// <summary>Starts a host that is expected NOT to come up; the caller watches it exit.</summary>
    public HostProcess StartHostWithoutWaiting(string name, Action<Dictionary<string, string>>? adjust = null)
    {
        var host = HostProcess.Start(name, Environment(adjust));
        _hosts.Add(host);
        return host;
    }

    // -------------------------------------------------------------- waiting

    public static async Task Eventually(Func<Task<bool>> condition, string because, TimeSpan? timeout = null)
    {
        var clock = Stopwatch.StartNew();
        var limit = timeout ?? Patience;
        while (!await condition())
        {
            Assert.True(clock.Elapsed < limit, $"timed out after {limit.TotalSeconds:0}s waiting: {because}");
            await Task.Delay(200);
        }
    }

    public Task WaitForStatusAsync(HostProcess via, string taskType, IEnumerable<string> taskIds, string status, string because)
    {
        var pending = taskIds.ToList();
        return Eventually(async () =>
        {
            foreach (var id in pending.ToArray())
            {
                var events = await via.EventsAsync(taskType, id);
                if (events.Count > 0 && events.All(e => e.Status == status))
                {
                    pending.Remove(id);
                }
            }
            return pending.Count == 0;
        }, $"{because} (still waiting for: {string.Join(",", pending.Take(5))})");
    }

    // ---------------------------------------------------- the broker's view

    /// <summary>The group's committed next-offset per partition; null = nothing committed.</summary>
    public async Task<Dictionary<int, long?>> CommittedAsync()
    {
        var partitions = Enumerable.Range(0, Partitions).Select(p => new TopicPartition(Topic, p)).ToList();
        var result = await _admin.ListConsumerGroupOffsetsAsync([new ConsumerGroupTopicPartitions(Group, partitions)]);
        return result.Single().Partitions.ToDictionary(
            p => p.Partition.Value,
            p => p.Offset == Offset.Unset ? (long?)null : p.Offset.Value);
    }

    /// <summary>Next offset to be written, per partition (= number of messages, the topic is new).</summary>
    public Dictionary<int, long> EndOffsets()
        => Enumerable.Range(0, Partitions).ToDictionary(
            p => p,
            p => _reader.QueryWatermarkOffsets(new TopicPartition(Topic, p), TimeSpan.FromSeconds(10)).High.Value);

    /// <summary>Messages written but not covered by the group's committed offsets.</summary>
    public async Task<long> LagAsync()
    {
        var committed = await CommittedAsync();
        return EndOffsets().Sum(end => end.Value - (committed[end.Key] ?? 0));
    }

    public Task WaitForZeroLagAsync(string because)
        => Eventually(async () => await LagAsync() == 0, because);

    /// <summary>Group members and the partitions each one owns, once the group is stable with that many members.</summary>
    public async Task<Dictionary<string, int[]>> WaitForMembersAsync(int count)
    {
        Dictionary<string, int[]> members = [];
        await Eventually(async () =>
        {
            ConsumerGroupDescription group;
            try
            {
                group = (await _admin.DescribeConsumerGroupsAsync([Group])).ConsumerGroupDescriptions.Single();
            }
            catch (KafkaException)
            {
                return false;
            }
            members = group.Members.ToDictionary(
                m => m.ConsumerId,
                m => m.Assignment.TopicPartitions.Select(tp => tp.Partition.Value).Order().ToArray());
            return group.State == ConsumerGroupState.Stable
                   && members.Count == count
                   && members.Values.Sum(owned => owned.Length) == Partitions;
        }, $"group stable with {count} member(s) owning all {Partitions} partitions");
        Note("group: " + string.Join("  ", members.Select(m => $"{Short(m.Key)}=[{string.Join(",", m.Value)}]")));
        return members;

        static string Short(string memberId) => memberId.Length > 8 ? memberId[^8..] : memberId;
    }

    /// <summary>The group's members right now (empty if the group does not exist).</summary>
    public async Task<IReadOnlyList<string>> MembersNowAsync()
    {
        try
        {
            var group = (await _admin.DescribeConsumerGroupsAsync([Group])).ConsumerGroupDescriptions.Single();
            return group.Members.Select(m => m.ConsumerId).ToList();
        }
        catch (KafkaException)
        {
            return [];
        }
    }

    /// <summary>Every work event in the topic with the partition it landed on.</summary>
    public List<(int Partition, long Offset, TaskEvent Event)> ReadTopic()
    {
        var ends = EndOffsets();
        var events = new List<(int, long, TaskEvent)>();
        foreach (var (partition, end) in ends.Where(e => e.Value > 0))
        {
            _reader.Assign(new TopicPartitionOffset(Topic, partition, Offset.Beginning));
            while (true)
            {
                var result = _reader.Consume(TimeSpan.FromSeconds(10));
                Assert.True(result is not null, $"could not read partition {partition} up to offset {end}");
                events.Add((partition, result!.Offset.Value, TaskEvent.Parser.ParseFrom(result.Message.Value)));
                if (result.Offset.Value >= end - 1)
                {
                    break;
                }
            }
        }
        _reader.Unassign();
        return events;
    }

    // -------------------------------------------------------------- cleanup

    public async ValueTask DisposeAsync()
    {
        // Graceful first, so live hosts leave the group and it can be deleted.
        _hosts.ForEach(h => h.RequestStop());
        var stopping = Stopwatch.StartNew();
        while (_hosts.Any(h => !h.HasExited) && stopping.Elapsed < TimeSpan.FromSeconds(20))
        {
            await Task.Delay(100);
        }
        foreach (var host in _hosts)
        {
            var tail = host.Output.TakeLast(40).ToList();
            host.Dispose(); // kills whatever is left
            _output.WriteLine($"---- last output of {host.Name} ----");
            tail.ForEach(_output.WriteLine);
        }

        _reader.Close();
        _reader.Dispose();
        // A killed host stays a group member until its session times out.
        var deleting = Stopwatch.StartNew();
        while (true)
        {
            try
            {
                await _admin.DeleteGroupsAsync([Group]);
                break;
            }
            catch (Exception ex) when (deleting.Elapsed < TimeSpan.FromSeconds(15) && ex.Message.Contains("not empty"))
            {
                await Task.Delay(1000);
            }
            catch (Exception ex)
            {
                _output.WriteLine($"cleanup: group not deleted ({ex.Message})");
                break;
            }
        }
        await Quietly("topic", () => _admin.DeleteTopicsAsync([Topic]));
        _admin.Dispose();

        try
        {
            using var redis = await ConnectionMultiplexer.ConnectAsync(Infra.Redis);
            foreach (var endpoint in redis.GetEndPoints())
            {
                var keys = redis.GetServer(endpoint).Keys(pattern: Prefix + ":*").ToArray();
                if (keys.Length > 0)
                {
                    await redis.GetDatabase().KeyDeleteAsync(keys);
                }
            }
        }
        catch (Exception ex)
        {
            _output.WriteLine($"cleanup: redis keys not deleted ({ex.Message})");
        }

        async Task Quietly(string what, Func<Task> delete)
        {
            try { await delete(); }
            catch (Exception ex) { _output.WriteLine($"cleanup: {what} not deleted ({ex.Message})"); }
        }
    }
}
