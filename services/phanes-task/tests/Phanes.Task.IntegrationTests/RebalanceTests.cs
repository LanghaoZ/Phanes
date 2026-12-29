using Xunit.Abstractions;

namespace IntegrationTests;

/// <summary>
/// Scenarios with more than one live instance in the consumer group (design
/// document, "Failure Recovery" → "More than one instance"): two real host
/// processes sharing a 4-partition topic on the dev Kafka and Redis.
///
/// Who executed what is established without logs: the broker says which
/// member owns which partition, the topic says which partition each task is
/// on, each host's GET /watermark says how many events it has in flight per
/// partition, and each event's status record counts its executions.
/// </summary>
[Trait("Category", "Integration")]
public sealed class RebalanceTests(ITestOutputHelper output) : IAsyncLifetime
{
    private const string Slow = "phanes.slow";
    private const int Partitions = 4;

    private readonly HostBed _bed = new(output, Partitions);

    public Task InitializeAsync() => Task.CompletedTask;
    public async Task DisposeAsync() => await _bed.DisposeAsync();

    /// <summary>Baseline: both instances are up before any work arrives.</summary>
    [HostFact]
    public async Task Two_instances_split_the_partitions_and_each_executes_its_share_exactly_once()
    {
        var a = await _bed.StartHostAsync("A");
        var memberA = (await _bed.WaitForMembersAsync(1)).Keys.Single();
        var b = await _bed.StartHostAsync("B");
        var members = await _bed.WaitForMembersAsync(2);
        var ownedByA = members[memberA];
        var ownedByB = members.Single(m => m.Key != memberA).Value;
        Assert.NotEmpty(ownedByA);
        Assert.NotEmpty(ownedByB);

        var tasks = await SubmitSlowAsync(a, count: 40, milliseconds: 6000);
        await _bed.WaitForStatusAsync(a, Slow, tasks, "processing", "all tasks executing");
        var onPartition = TasksByPartition();

        // Each instance has exactly the tasks of its own partitions in flight.
        await HostBed.Eventually(async () => await InFlightAsync(a) + await InFlightAsync(b) == tasks.Count,
            "every task in flight on one of the two instances");
        Assert.Equal(ExpectedInFlight(ownedByA, onPartition), await InFlightByPartitionAsync(a));
        Assert.Equal(ExpectedInFlight(ownedByB, onPartition), await InFlightByPartitionAsync(b));
        Assert.True(await InFlightAsync(a) > 0 && await InFlightAsync(b) > 0, "both instances execute some");
        _bed.Note($"in flight: A={await InFlightAsync(a)} B={await InFlightAsync(b)}");

        await _bed.WaitForStatusAsync(a, Slow, tasks, "completed", "all tasks completed");
        await _bed.WaitForZeroLagAsync("all offsets committed");
        Assert.Empty(await ExecutedMoreThanOnceAsync(a, tasks));
    }

    /// <summary>Graceful leave: one instance stops while it has events in flight.</summary>
    [HostFact]
    public async Task Graceful_leave_hands_in_flight_tasks_to_the_survivor_without_running_any_twice()
    {
        var a = await _bed.StartHostAsync("A");
        var memberA = (await _bed.WaitForMembersAsync(1)).Keys.Single();
        var b = await _bed.StartHostAsync("B");
        var ownedByB = (await _bed.WaitForMembersAsync(2)).Single(m => m.Key != memberA).Value;

        var tasks = await SubmitSlowAsync(a, count: 12, milliseconds: 10000);
        await _bed.WaitForStatusAsync(a, Slow, tasks, "processing", "all tasks executing");
        var leaving = TasksByPartition().Where(p => ownedByB.Contains(p.Key)).SelectMany(p => p.Value).ToList();
        Assert.NotEmpty(leaving); // otherwise B leaves with nothing in flight and the test proves nothing
        await HostBed.Eventually(async () => await InFlightAsync(b) == leaving.Count, "B is executing its share");

        Assert.Equal(0, await b.StopGracefullyAsync(TimeSpan.FromSeconds(40)));
        _bed.Note($"B left gracefully with {leaving.Count} task(s) in flight");

        await _bed.WaitForMembersAsync(1);
        await _bed.WaitForStatusAsync(a, Slow, tasks, "completed", "all tasks completed on the survivor");
        await _bed.WaitForZeroLagAsync("all offsets committed by the survivor");
        // B's runs were cancelled before they finished, so nothing ran to the end twice.
        Assert.Empty(await ExecutedMoreThanOnceAsync(a, tasks));
    }

    /// <summary>
    /// A partition moves while its events are executing: an instance joins
    /// while the only other one has events in flight, and takes over partitions
    /// with unfinished work on them.
    ///
    /// TODAY the old owner keeps executing those events and the new owner
    /// executes them again: every in-flight task on a partition that moves
    /// runs twice. This test asserts what must already hold — nothing is lost,
    /// and tasks on partitions that did NOT move run once — and REPORTS the
    /// number of duplicates. The lease hand-over (next PR) turns the report
    /// into an assertion of zero.
    /// </summary>
    [HostFact]
    public async Task Instance_joining_while_tasks_are_in_flight_loses_nothing()
    {
        var a = await _bed.StartHostAsync("A");
        var memberA = (await _bed.WaitForMembersAsync(1)).Keys.Single();
        var tasks = await SubmitSlowAsync(a, count: 16, milliseconds: 15000);
        await _bed.WaitForStatusAsync(a, Slow, tasks, "processing", "all tasks executing on A");
        await HostBed.Eventually(async () => await InFlightAsync(a) == tasks.Count, "A has all tasks in flight");

        var b = await _bed.StartHostAsync("B");
        var movedPartitions = (await _bed.WaitForMembersAsync(2)).Single(m => m.Key != memberA).Value;
        var moved = TasksByPartition().Where(p => movedPartitions.Contains(p.Key)).SelectMany(p => p.Value).ToHashSet();
        Assert.NotEmpty(moved); // otherwise no in-flight work changed owner
        Assert.All(moved, id => Assert.Equal("processing", StatusOf(a, id).Result)); // ...and it was still unfinished when it did
        _bed.Note($"B joined; partitions [{string.Join(",", movedPartitions)}] moved with {moved.Count} task(s) in flight");

        await _bed.WaitForStatusAsync(b, Slow, tasks, "completed", "all tasks completed");
        await _bed.WaitForZeroLagAsync("all offsets committed");

        var duplicated = await ExecutedMoreThanOnceAsync(b, tasks);
        _bed.Note($"DUPLICATES: {duplicated.Count} of {tasks.Count} tasks were executed more than once " +
                  $"({moved.Count} were in flight on partitions that moved)");
        Assert.Subset(moved, duplicated.ToHashSet()); // tasks on partitions A kept are never run twice
    }

    // ---------------------------------------------------------------- helpers

    private static async Task<List<string>> SubmitSlowAsync(HostProcess via, int count, int milliseconds)
    {
        var ids = Enumerable.Range(0, count).Select(i => $"slow-{i:D2}").ToList();
        await Task.WhenAll(ids.Select(id => via.SubmitAsync(Slow, id, content: milliseconds.ToString())));
        return ids;
    }

    private Dictionary<int, List<string>> TasksByPartition()
        => _bed.ReadTopic().GroupBy(e => e.Partition).ToDictionary(g => g.Key, g => g.Select(e => e.Event.TaskId).ToList());

    private static Dictionary<int, int> ExpectedInFlight(int[] owned, Dictionary<int, List<string>> onPartition)
        => owned.Where(onPartition.ContainsKey).ToDictionary(p => p, p => onPartition[p].Count);

    private static async Task<Dictionary<int, int>> InFlightByPartitionAsync(HostProcess host)
        => (await host.WatermarkAsync()).Where(w => w.InFlightCount > 0).ToDictionary(w => w.Partition, w => w.InFlightCount);

    private static async Task<int> InFlightAsync(HostProcess host)
        => (await host.WatermarkAsync()).Sum(w => w.InFlightCount);

    private static async Task<string> StatusOf(HostProcess via, string taskId)
        => (await via.EventsAsync(Slow, taskId)).Single().Status;

    private static async Task<List<string>> ExecutedMoreThanOnceAsync(HostProcess via, IEnumerable<string> taskIds)
    {
        var duplicated = new List<string>();
        foreach (var id in taskIds)
        {
            var executions = (await via.EventsAsync(Slow, id)).Single().Executions;
            Assert.True(executions >= 1, $"{id} is completed but was never counted as executed");
            if (executions > 1)
            {
                duplicated.Add(id);
            }
        }
        return duplicated;
    }
}
