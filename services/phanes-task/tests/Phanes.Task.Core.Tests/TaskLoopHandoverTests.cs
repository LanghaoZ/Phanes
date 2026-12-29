using Phanes.Task.Core.Status;
using static CoreTests.TestUtil;

namespace CoreTests;

/// <summary>
/// The hand-over through whole loops: each LoopHarness is one instance (loop,
/// actors, watermark, its own consumer), and they share the status store as
/// two processes share Redis. A message "moves" by being pushed to the other
/// instance's source, the way Kafka redelivers an uncommitted offset to a
/// partition's new owner.
/// </summary>
public class TaskLoopHandoverTests
{
    private const string Type = LoopHarness.Type;
    private readonly InMemoryExecutionStatusStore _redis = new();

    private LoopHarness Instance(string id, Action<Phanes.Task.Core.Options.WorkerOptions>? tune = null)
        => new(status: _redis, instance: id, tune: tune);

    private static TaskCompletionSource Hold(LoopHarness h, string eventId, out TaskCompletionSource started)
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        h.Log.OnExecute = async (_, evt, ct) =>
        {
            if (evt.EventId == eventId)
            {
                entered.TrySetResult();
                await release.Task.WaitAsync(ct);
            }
            return null;
        };
        return release;
    }

    private static Task Revoke(LoopHarness h, params int[] partitions)
        => h.Source.RunOnPollThread(() => h.Source.OnPartitionsRevoked!.Invoke(partitions));

    private async Task<long> Executions(string taskId, string eventId)
        => (await _redis.GetEventsAsync(Type, taskId)).Single(e => e.EventId == eventId).Executions;

    [Fact]
    public async Task Partition_moves_mid_execution_and_the_event_still_runs_once()
    {
        await using var a = Instance("a");
        await using var b = Instance("b");
        var finishA = Hold(a, "e0", out var runningOnA);
        await a.StartAsync();
        await b.StartAsync();

        a.Source.Push(Event("t1", "e0"));   // offset 0: running on A when the partition moves
        a.Source.Push(Event("t1", "e1"));   // offset 1: in A's mailbox, not started
        await runningOnA.Task.WaitAsync(Patience);

        // A loses the partition. Nothing of it was finished, so nothing is
        // committed, and Kafka gives both events to B.
        await Revoke(a, 0);
        b.Source.Push(Event("t1", "e0"));
        b.Source.Push(Event("t1", "e1"));

        // B holds back while A is still at it.
        await Eventually(() => b.Watermark.Snapshot.Any(s => s.InFlightCount == 1), "B is waiting on A's lease");
        await Task.Delay(100);
        Assert.Empty(b.Log.Executed);
        Assert.Equal(-1, b.Position());

        finishA.SetResult();
        await Eventually(() => b.Position() == 2, "B released e0 and executed e1");

        Assert.Equal(["e0"], a.Log.EventIds);   // A finished what was running and did not start e1
        Assert.Equal(["e1"], b.Log.EventIds);   // B never executed e0
        Assert.Equal(1, await Executions("t1", "e0"));
        Assert.Equal(1, await Executions("t1", "e1"));
        Assert.Equal(-1, a.Position());         // A committed nothing for the partition it gave up
    }

    [Fact]
    public async Task A_partition_that_comes_back_is_processed_again_under_its_new_assignment()
    {
        await using var a = Instance("a");
        var finish = Hold(a, "e0", out var running);
        await a.StartAsync();
        a.Source.Push(Event("t1", "e0"));
        a.Source.Push(Event("t1", "e1"));
        await running.Task.WaitAsync(Patience);

        // Revoked and assigned again while e0 runs; Kafka redelivers both
        // events (nothing was committed) behind the copies A still holds.
        await Revoke(a, 0);
        await a.Source.RunOnPollThread(() => a.Source.OnPartitionsAssigned!.Invoke([0]));
        var again = a.Source.Push(Event("t1", "e0"));
        a.Source.Push(Event("t1", "e1"));
        finish.SetResult();

        await Eventually(() => a.Position() == again + 2, "the redelivered copies were released");

        // e0: the running execution finished it, its redelivered copy was
        // released as already terminal. e1: the old copy was discarded, the
        // new one executed. Nothing ran twice.
        Assert.Equal(["e0", "e1"], a.Log.EventIds);
        Assert.Equal(1, await Executions("t1", "e0"));
        Assert.Equal(1, await Executions("t1", "e1"));
    }

    [Fact]
    public async Task An_event_that_already_has_its_end_state_is_released_by_the_loop_and_never_reaches_an_actor()
    {
        // A finished e0 but its offset was never committed (A, or the instance
        // that waited for A, died first). The next owner reads e0 again.
        await using (var a = Instance("a", w => w.WatermarkCommitIntervalSeconds = 3600))
        {
            await a.StartAsync();
            a.Source.Push(Event("t1", "e0"));
            await Eventually(() => a.Log.EventIds.Contains("e0"), "A executed e0");
            await Eventually(() => _redis.IsCompletedAsync(Type, "t1", "e0").Result, "end state written");
        }

        await using var c = Instance("c");
        await c.StartAsync();
        c.Source.Push(Event("t1", "e0"));
        await Eventually(() => c.Position() == 1, "released");

        Assert.Empty(c.Scopes.Created);  // replay guard: no actor, no claim, no wait
        Assert.Empty(c.Log.Executed);
        Assert.Equal(1, await Executions("t1", "e0"));
    }

    [Fact]
    public async Task Revoked_partitions_are_committed_as_far_as_proven_and_lost_ones_not_at_all()
    {
        // The periodic commit is off: only the rebalance callbacks store positions.
        await using var h = Instance("a", w => w.WatermarkCommitIntervalSeconds = 3600);
        await h.StartAsync();
        h.Source.Push(Event("t0", "e0"), partition: 0);
        h.Source.Push(Event("t1", "e1"), partition: 1);
        await Eventually(() => h.Log.Executed.Count == 2, "both executed");
        await Eventually(() => _redis.IsCompletedAsync(Type, "t0", "e0").Result
                               && _redis.IsCompletedAsync(Type, "t1", "e1").Result, "both finished");
        await Task.Delay(50); // completion reports follow the status write

        // Partition 1 was lost: it may already have another owner. Nothing may be stored for it.
        await h.Source.RunOnPollThread(() => h.Source.OnPartitionsLost!.Invoke([1]));
        Assert.Empty(h.Source.Positions);

        // Partition 0 is revoked while still owned: the finished prefix is stored.
        await Revoke(h, 0);
        Assert.Equal(1, h.Position(0));
        Assert.Equal(-1, h.Position(1));
    }
}
