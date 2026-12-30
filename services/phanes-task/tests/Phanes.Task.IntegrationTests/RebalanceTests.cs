using System.Diagnostics;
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

    /// <summary>
    /// Graceful leave: one instance stops while it has events in flight. It
    /// releases their leases, so the survivor runs them at once — the lease
    /// here is longer than the test's patience.
    /// </summary>
    [HostFact]
    public async Task Graceful_leave_hands_in_flight_tasks_to_the_survivor_without_running_any_twice()
    {
        void LeaseLongerThanTheTest(Dictionary<string, string> env) => env["PhanesTask__Worker__ClaimLeaseSeconds"] = "300";
        var a = await _bed.StartHostAsync("A", LeaseLongerThanTheTest);
        var memberA = (await _bed.WaitForMembersAsync(1)).Keys.Single();
        var b = await _bed.StartHostAsync("B", LeaseLongerThanTheTest);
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
    /// while the only other one has events in flight, and takes over
    /// partitions with unfinished work on them.
    ///
    /// The old owner keeps executing those events and keeps its leases on
    /// them. The new owner reads them again, finds them held, waits, and
    /// releases them once the old owner has written their end state. Nothing
    /// runs twice. (Before the lease, every in-flight task on a moved
    /// partition ran twice: 8 of 16 here.)
    /// </summary>
    [HostFact]
    public async Task Instance_joining_while_tasks_are_in_flight_runs_nothing_twice()
    {
        var a = await _bed.StartHostAsync("A");
        var memberA = (await _bed.WaitForMembersAsync(1)).Keys.Single();
        var tasks = await SubmitSlowAsync(a, count: 16, milliseconds: 15000);
        await _bed.WaitForStatusAsync(a, Slow, tasks, "processing", "all tasks executing on A");
        await HostBed.Eventually(async () => await InFlightAsync(a) == tasks.Count, "A has all tasks in flight");

        var b = await _bed.StartHostAsync("B");
        var (movedPartitions, moved) = await MovedToAsync(memberA);
        Assert.All(moved, id => Assert.Equal("processing", StatusOf(a, id).Result)); // still unfinished when they moved
        _bed.Note($"B joined; partitions [{string.Join(",", movedPartitions)}] moved with {moved.Count} task(s) in flight");

        // B holds every moved event in flight — and executes none of them.
        await HostBed.Eventually(async () => await InFlightAsync(b) == moved.Count, "B is waiting on every moved task");

        await _bed.WaitForStatusAsync(b, Slow, tasks, "completed", "all tasks completed");
        await _bed.WaitForZeroLagAsync("all offsets committed, the moved partitions by B");

        var duplicated = await ExecutedMoreThanOnceAsync(b, tasks);
        _bed.Note($"DUPLICATES: {duplicated.Count} of {tasks.Count} ({moved.Count} were in flight on partitions that moved)");
        Assert.Empty(duplicated);
    }

    // ------------------------------------------- crashes during the hand-over

    /// <summary>
    /// "A dies while B waits": nobody renews the lease, it expires, and B
    /// executes the event.
    /// </summary>
    [HostFact]
    public async Task Old_owner_killed_while_the_new_owner_waits_the_new_owner_executes_after_the_lease_expires()
    {
        const int slowSeconds = 15;
        var a = await _bed.StartHostAsync("A");
        var memberA = (await _bed.WaitForMembersAsync(1)).Keys.Single();
        var tasks = await SubmitSlowAsync(a, count: 16, milliseconds: slowSeconds * 1000);
        await _bed.WaitForStatusAsync(a, Slow, tasks, "processing", "all tasks executing on A");

        var b = await _bed.StartHostAsync("B");
        var (_, moved) = await MovedToAsync(memberA);
        await HostBed.Eventually(async () => await InFlightAsync(b) == moved.Count, "B is waiting on every moved task");

        // Let B wait a while: had it started executing when it got the events,
        // it would now be 5 s into them.
        await Task.Delay(TimeSpan.FromSeconds(5));
        Assert.All(tasks, id => Assert.Equal("processing", StatusOf(b, id).Result));
        a.Kill();
        var killed = Stopwatch.StartNew();
        _bed.Note($"A killed (SIGKILL) while B waited on {moved.Count} task(s)");

        TimeSpan? firstMovedCompletion = null;
        await HostBed.Eventually(async () =>
        {
            var done = 0;
            foreach (var id in tasks)
            {
                if (await StatusOf(b, id) == "completed")
                {
                    done++;
                    if (moved.Contains(id))
                    {
                        firstMovedCompletion ??= killed.Elapsed;
                    }
                }
            }
            return done == tasks.Count;
        }, "every task completed on B");
        _bed.Note($"first moved task completed {firstMovedCompletion!.Value.TotalSeconds:0.0}s after the kill");

        // An execution takes 15 s and B's cannot have begun before the kill:
        // A's leases were alive until then. An execution begun when B received
        // the events would have finished within 10 s of the kill.
        Assert.True(firstMovedCompletion > TimeSpan.FromSeconds(slowSeconds),
            $"a moved task completed {firstMovedCompletion.Value.TotalSeconds:0.0}s after the kill: B did not wait for the lease");
        await _bed.WaitForZeroLagAsync("all offsets committed by B");
        Assert.Empty(await ExecutedMoreThanOnceAsync(b, tasks)); // A's runs never reached an outcome
    }

    /// <summary>
    /// "B dies while waiting; A still running": the partitions go back to A,
    /// which reads the events again behind its own running executions and
    /// releases them when those finish.
    /// </summary>
    [HostFact]
    public async Task New_owner_killed_while_waiting_the_old_owner_finishes_and_gets_the_partitions_back()
    {
        var a = await _bed.StartHostAsync("A");
        var memberA = (await _bed.WaitForMembersAsync(1)).Keys.Single();
        var tasks = await SubmitSlowAsync(a, count: 16, milliseconds: 15000);
        await _bed.WaitForStatusAsync(a, Slow, tasks, "processing", "all tasks executing on A");

        var b = await _bed.StartHostAsync("B");
        var (_, moved) = await MovedToAsync(memberA);
        await HostBed.Eventually(async () => await InFlightAsync(b) == moved.Count, "B is waiting on every moved task");

        b.Kill();
        _bed.Note($"B killed (SIGKILL) while waiting on {moved.Count} task(s)");

        await _bed.WaitForMembersAsync(1); // session timeout, then everything is A's again
        await _bed.WaitForStatusAsync(a, Slow, tasks, "completed", "all tasks completed on A");
        await _bed.WaitForZeroLagAsync("all offsets committed by A, including the partitions that came back");
        Assert.Empty(await ExecutedMoreThanOnceAsync(a, tasks));
        Assert.DoesNotContain(await a.WatermarkAsync(), w => w.Stuck);
    }

    /// <summary>
    /// "A already wrote the end state; B dies before committing": the next
    /// owner reads the events once more and releases them at the loop's
    /// replay guard, without executing.
    /// </summary>
    [HostFact]
    public async Task End_state_written_but_never_committed_the_next_owner_releases_without_executing()
    {
        var a = await _bed.StartHostAsync("A");
        var memberA = (await _bed.WaitForMembersAsync(1)).Keys.Single();
        var tasks = await SubmitSlowAsync(a, count: 16, milliseconds: 10000);
        await _bed.WaitForStatusAsync(a, Slow, tasks, "processing", "all tasks executing on A");

        // B never commits on its own (its watermark tick is switched off, so
        // GET /watermark on B shows nothing either): whatever it releases
        // stays uncommitted.
        var b = await _bed.StartHostAsync("B", env => env["PhanesTask__Worker__WatermarkCommitIntervalSeconds"] = "3600");
        var (movedPartitions, moved) = await MovedToAsync(memberA);

        await _bed.WaitForStatusAsync(a, Slow, tasks, "completed", "A finished everything, the moved tasks included");
        await HostBed.Eventually(async () => await _bed.LagAsync() == moved.Count, "A committed its own partitions");
        await Task.Delay(TimeSpan.FromSeconds(5)); // B has long seen the end states (it asks every second)
        var committed = await _bed.CommittedAsync();
        Assert.All(movedPartitions, p => Assert.Null(committed[p])); // finished, but never committed

        b.Kill();
        _bed.Note($"B killed (SIGKILL) with {moved.Count} finished event(s) uncommitted");

        await _bed.WaitForMembersAsync(1);
        await _bed.WaitForZeroLagAsync("A read the finished events again and released them");
        Assert.Empty(await ExecutedMoreThanOnceAsync(a, tasks));
    }

    // ------------------------------------------------ kill during a hand-over

    /// <summary>
    /// "Kill during a hand-over": the KILL event goes to the partition's new
    /// owner, B, while the execution it is aimed at runs on A, which no longer
    /// reads that partition. B records Killed; A learns of it when it next
    /// renews its lease, and cancels the execution.
    ///
    /// That A's execution really stopped — and was not merely run to the end
    /// with its result thrown away — shows in the execution counter: a run
    /// that reaches its natural end is counted, even when its end state loses.
    /// </summary>
    [HostFact]
    public async Task Kill_during_a_hand_over_stops_the_execution_on_the_former_owner()
    {
        const int slowSeconds = 40;
        var a = await _bed.StartHostAsync("A");
        var memberA = (await _bed.WaitForMembersAsync(1)).Keys.Single();
        var submitted = Stopwatch.StartNew();
        var tasks = await SubmitSlowAsync(a, count: 16, milliseconds: slowSeconds * 1000);
        await _bed.WaitForStatusAsync(a, Slow, tasks, "processing", "all tasks executing on A");
        await HostBed.Eventually(async () => await InFlightAsync(a) == tasks.Count, "A has all tasks in flight");

        var b = await _bed.StartHostAsync("B");
        var (movedPartitions, moved) = await MovedToAsync(memberA);
        await HostBed.Eventually(async () => await InFlightAsync(b) == moved.Count, "B is waiting on every moved task");
        Assert.All(moved, id => Assert.Equal("processing", StatusOf(b, id).Result)); // still running, on A

        // Kill every task that changed owner. Their KILL events land on the
        // moved partitions, so it is B that handles them.
        foreach (var id in moved)
        {
            await b.KillTaskAsync(Slow, id);
        }
        var killedAt = submitted.Elapsed;
        await _bed.WaitForStatusAsync(b, Slow, moved, "killed", "B recorded the kills");
        _bed.Note($"{moved.Count} task(s) on partitions [{string.Join(",", movedPartitions)}] killed " +
                  $"{killedAt.TotalSeconds:0.0}s into their {slowSeconds}s executions on A");
        Assert.True(submitted.Elapsed < TimeSpan.FromSeconds(slowSeconds - 10),
            "the kills came too late to tell a cancelled execution from a finished one");

        // Everything else runs to its end on A. By then the killed executions
        // would have ended too, had they been left running.
        var untouched = tasks.Except(moved).ToList();
        await _bed.WaitForStatusAsync(a, Slow, untouched, "completed", "the other tasks completed on A");
        await Task.Delay(TimeSpan.FromSeconds(5));
        Assert.True(submitted.Elapsed > TimeSpan.FromSeconds(slowSeconds + 3));

        foreach (var id in moved)
        {
            var record = (await a.EventsAsync(Slow, id)).Single();
            Assert.Equal("killed", record.Status);
            Assert.True(record.Executions == 0,
                $"{id}: its execution on A ran to the end ({record.Executions} counted) although the task was killed {killedAt.TotalSeconds:0.0}s in");
        }
        await _bed.WaitForZeroLagAsync("all offsets committed, the KILL events included");
        Assert.Empty(await ExecutedMoreThanOnceAsync(a, untouched));
        Assert.DoesNotContain(await a.WatermarkAsync(), w => w.Stuck);
        Assert.DoesNotContain(await b.WatermarkAsync(), w => w.Stuck);
    }

    // ---------------------------------------------------------------- helpers

    private static async Task<List<string>> SubmitSlowAsync(HostProcess via, int count, int milliseconds)
    {
        var ids = Enumerable.Range(0, count).Select(i => $"slow-{i:D2}").ToList();
        await Task.WhenAll(ids.Select(id => via.SubmitAsync(Slow, id, content: milliseconds.ToString())));
        return ids;
    }

    /// <summary>The partitions the second member took over from the first, and the tasks on them.</summary>
    private async Task<(int[] Partitions, HashSet<string> Tasks)> MovedToAsync(string firstMember)
    {
        var partitions = (await _bed.WaitForMembersAsync(2)).Single(m => m.Key != firstMember).Value;
        var tasks = TasksByPartition().Where(p => partitions.Contains(p.Key)).SelectMany(p => p.Value).ToHashSet();
        Assert.NotEmpty(tasks); // otherwise no in-flight work changed owner and the test proves nothing
        return (partitions, tasks);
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
