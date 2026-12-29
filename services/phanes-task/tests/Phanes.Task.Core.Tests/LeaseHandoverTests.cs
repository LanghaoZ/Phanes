using Phanes.Task.Contracts;
using Phanes.Task.Core.Status;
using static CoreTests.TestUtil;

namespace CoreTests;

/// <summary>
/// Two instances and one event: who executes it when its partition moves
/// (design doc, "Partition hand-over with a lease"). Each ActorHarness is one
/// instance — its own watermark, partition ownership and instance id — and
/// they share the status store, as two processes share Redis.
/// </summary>
public class LeaseHandoverTests
{
    private const string Type = ActorHarness.Type;
    private readonly ManualClock _clock = new();
    private readonly InMemoryExecutionStatusStore _redis;

    public LeaseHandoverTests() => _redis = new InMemoryExecutionStatusStore(_clock);

    private ActorHarness Instance(string id, Action<Phanes.Task.Core.Options.WorkerOptions>? tune = null)
        => new(status: _redis, instance: id, tune: tune);

    /// <summary>An execution that blocks until the test lets it finish.</summary>
    private static TaskCompletionSource Hold(ActorHarness h, out TaskCompletionSource started)
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        h.Log.OnExecute = async (_, _, ct) =>
        {
            entered.TrySetResult();
            await release.Task.WaitAsync(ct);
            return null;
        };
        return release;
    }

    private static int InFlight(ActorHarness h)
    {
        h.Watermark.InitializePartition(0, 0);
        h.Watermark.Advance(DateTime.UtcNow);
        return h.Watermark.Snapshot.Single(s => s.Partition == 0).InFlightCount;
    }

    private async Task<EventStatusRecord> Record(string eventId = "e0")
        => (await _redis.GetEventsAsync(Type, "task-1")).Single(e => e.EventId == eventId);

    // ---------------------------------------------------------- the hand-over

    [Fact]
    public async Task New_owner_waits_for_the_old_owner_and_releases_the_event_without_executing_it()
    {
        // A executes e0.
        var a = Instance("a");
        var finishA = Hold(a, out var runningOnA);
        var actorA = a.NewActor();
        _ = actorA.RunAsync(default);
        await actorA.EnqueueAsync(Envelope("task-1", "e0"), default);
        await runningOnA.Task.WaitAsync(Patience);

        // The partition moves: A lets go of it, B reads e0 again.
        a.Ownership.Changed(0);
        var b = Instance("b");
        var actorB = b.NewActor();
        _ = actorB.RunAsync(default);
        await actorB.EnqueueAsync(Envelope("task-1", "e0"), default);

        // B stands by: the offset is in flight on B, nothing is released, nothing runs.
        await Eventually(() => InFlight(b) == 1, "B registered the offset as in flight");
        await Task.Delay(100);
        Assert.Empty(b.Log.Executed);
        Assert.Equal(-1, b.Cursor());

        // A finishes. B sees the end state on its next attempt and releases.
        finishA.SetResult();
        await Eventually(() => b.Cursor() == 0, "B released the offset");

        Assert.Empty(b.Log.Executed);
        var record = await Record();
        Assert.Equal((ExecutionStatus.Completed, 1L), (record.Status, record.Executions));
        Assert.Equal(-1, a.Cursor()); // A reported nothing: the partition is not its any more
    }

    [Fact]
    public async Task When_the_old_owner_dies_the_waiting_owner_executes_once_the_lease_has_expired()
    {
        // A claimed e0 and died: its lease is there, nobody renews it.
        var lease = TimeSpan.FromSeconds(30);
        await _redis.TryClaimAsync(Type, "task-1", "e0", "a-dead", lease);

        var b = Instance("b");
        var actorB = b.NewActor();
        _ = actorB.RunAsync(default);
        await actorB.EnqueueAsync(Envelope("task-1", "e0"), default);

        await Eventually(() => InFlight(b) == 1, "B is waiting on the lease");
        _clock.Advance(lease - TimeSpan.FromSeconds(1));
        await Task.Delay(100);
        Assert.Empty(b.Log.Executed); // lease still running: B must not start

        _clock.Advance(TimeSpan.FromSeconds(1));
        await Eventually(() => b.Cursor() == 0, "B executed and released after the lease expired");

        Assert.Equal(["e0"], b.Log.EventIds);
        var record = await Record();
        Assert.Equal((ExecutionStatus.Completed, 1L), (record.Status, record.Executions));
    }

    [Fact]
    public async Task The_owner_renews_while_it_executes_so_a_long_execution_is_not_taken_over()
    {
        // Real time here: A's lease is 0.3 s and its execution outlives it several times.
        var redis = new InMemoryExecutionStatusStore();
        var a = new ActorHarness(status: redis, instance: "a", tune: w => w.ClaimLeaseSeconds = 0.3);
        var finishA = Hold(a, out var runningOnA);
        var actorA = a.NewActor();
        _ = actorA.RunAsync(default);
        await actorA.EnqueueAsync(Envelope("task-1", "e0"), default);
        await runningOnA.Task.WaitAsync(Patience);

        var b = new ActorHarness(status: redis, instance: "b");
        var actorB = b.NewActor();
        _ = actorB.RunAsync(default);
        await actorB.EnqueueAsync(Envelope("task-1", "e0"), default);

        await Task.Delay(TimeSpan.FromSeconds(1.2)); // four lease periods
        Assert.Empty(b.Log.Executed);

        finishA.SetResult();
        await Eventually(() => b.Cursor() == 0, "B released after A finished");
        Assert.Empty(b.Log.Executed);
        Assert.Equal(1, (await redis.GetEventsAsync(Type, "task-1")).Single().Executions);
    }

    [Fact]
    public async Task Graceful_stop_drops_the_lease_so_the_next_owner_executes_without_waiting()
    {
        var a = Instance("a");
        Hold(a, out var runningOnA);
        var actorA = a.NewActor();
        using var stopA = new CancellationTokenSource();
        var runA = actorA.RunAsync(stopA.Token);
        await actorA.EnqueueAsync(Envelope("task-1", "e0"), default);
        await runningOnA.Task.WaitAsync(Patience);

        stopA.Cancel(); // graceful shutdown of A mid-execution
        await runA.WaitAsync(Patience);
        Assert.Equal(ExecutionStatus.Processing, (await Record()).Status); // no end state, not released
        Assert.Equal(-1, a.Cursor());

        // The clock never moves: only a dropped lease lets B in.
        var b = Instance("b");
        var actorB = b.NewActor();
        _ = actorB.RunAsync(default);
        await actorB.EnqueueAsync(Envelope("task-1", "e0"), default);

        await Eventually(() => b.Cursor() == 0, "B executed straight away");
        Assert.Equal(["e0"], b.Log.EventIds);
    }

    // ------------------------------------------------- while the new owner waits

    [Fact]
    public async Task Kill_while_waiting_records_killed_and_releases_without_executing()
    {
        await _redis.TryClaimAsync(Type, "task-1", "e0", "a", TimeSpan.FromSeconds(30));
        var b = Instance("b");
        var actorB = b.NewActor();
        var runB = actorB.RunAsync(default);
        await actorB.EnqueueAsync(Envelope("task-1", "e0", offset: 0), default);
        await actorB.EnqueueAsync(Envelope("task-1", "e1", offset: 1), default);
        await Eventually(() => InFlight(b) == 1, "B is waiting");

        await _redis.MarkKilledAsync(Type, "task-1"); // what the loop does before RequestKill
        actorB.RequestKill();
        await runB.WaitAsync(Patience);

        Assert.Empty(b.Log.Executed);
        Assert.Equal(ExecutionStatus.Killed, (await Record("e0")).Status);
        Assert.Equal(ExecutionStatus.Killed, (await Record("e1")).Status);
        Assert.Equal(1, b.Cursor()); // both released
    }

    [Fact]
    public async Task Shutdown_while_waiting_leaves_the_event_and_the_other_instances_lease_alone()
    {
        await _redis.TryClaimAsync(Type, "task-1", "e0", "a", TimeSpan.FromSeconds(30));
        var b = Instance("b");
        var actorB = b.NewActor();
        using var stopB = new CancellationTokenSource();
        var runB = actorB.RunAsync(stopB.Token);
        await actorB.EnqueueAsync(Envelope("task-1", "e0"), default);
        await Eventually(() => InFlight(b) == 1, "B is waiting");

        stopB.Cancel();
        await runB.WaitAsync(Patience);

        Assert.Empty(b.Log.Executed);
        Assert.Equal(-1, b.Cursor());                                        // not released → redelivered
        Assert.Equal(ExecutionStatus.Processing, (await Record()).Status);  // no status written by B
        Assert.Equal(ClaimResult.HeldByOther,                               // A's lease untouched
            await _redis.TryClaimAsync(Type, "task-1", "e0", "c", TimeSpan.FromSeconds(30)));
    }

    [Fact]
    public async Task Later_events_of_the_task_queue_behind_the_one_being_waited_for()
    {
        await _redis.TryClaimAsync(Type, "task-1", "e0", "a", TimeSpan.FromSeconds(30));
        var b = Instance("b");
        var actorB = b.NewActor();
        _ = actorB.RunAsync(default);
        await actorB.EnqueueAsync(Envelope("task-1", "e0", offset: 0), default);
        await actorB.EnqueueAsync(Envelope("task-1", "e1", offset: 1), default);
        await Eventually(() => InFlight(b) == 1, "B is waiting on e0");
        await Task.Delay(100);
        Assert.Empty(b.Log.Executed); // e1 does not overtake e0

        await _redis.TrySetAsync(Type, "task-1", "e0", ExecutionStatus.Completed); // A finishes e0
        await Eventually(() => b.Cursor() == 1, "e0 released, then e1 executed");
        Assert.Equal(["e1"], b.Log.EventIds);
    }

    // --------------------------------------------------- the old owner's side

    [Fact]
    public async Task On_revoke_unstarted_events_are_discarded_and_only_the_running_one_finishes()
    {
        var a = Instance("a");
        var finish = Hold(a, out var running);
        var actor = a.NewActor();
        _ = actor.RunAsync(default);
        a.Watermark.InitializePartition(0, 0);
        await actor.EnqueueAsync(Envelope("task-1", "e0", offset: 0), default);
        await actor.EnqueueAsync(Envelope("task-1", "e1", offset: 1), default);
        await actor.EnqueueAsync(Envelope("task-1", "e2", offset: 2), default);
        await running.Task.WaitAsync(Patience);

        // Partition 0 is revoked — what the loop does: commit what is proven,
        // drop the partition's watermark state, bump its epoch.
        a.Watermark.Advance(DateTime.UtcNow);
        a.Watermark.ForgetPartition(0);
        a.Ownership.Changed(0);
        a.Log.OnExecute = null;
        finish.SetResult();

        // Later the partition comes back, still at offset 0 (nothing was
        // committed). The actor is through with the three old envelopes once
        // it takes an event of the new assignment.
        a.Watermark.InitializePartition(0, 0);
        await actor.EnqueueAsync(new(Event("task-1", "e9"), 0, 9, Epoch: a.Ownership.Epoch(0)), default);
        await Eventually(() => a.Log.EventIds.Contains("e9"), "actor moved on");

        Assert.Equal(["e0", "e9"], a.Log.EventIds);                  // e1, e2 never started here
        var records = await _redis.GetEventsAsync(Type, "task-1");
        Assert.Equal(["e0", "e9"], records.Select(r => r.EventId).Order()); // and no status was written for them
        Assert.All(records, r => Assert.Equal(ExecutionStatus.Completed, r.Status));

        // Only e9 (offset 9) was reported to the watermark: nothing for 0, 1, 2,
        // although e0 finished after the partition came back.
        a.Watermark.Advance(DateTime.UtcNow);
        var partition = a.Watermark.Snapshot.Single();
        Assert.Equal((-1L, 1, 0), (partition.CommittedOffset, partition.PendingCount, partition.InFlightCount));
    }

    [Fact]
    public async Task Waiting_for_another_instance_ends_when_the_partition_is_revoked()
    {
        await _redis.TryClaimAsync(Type, "task-1", "e0", "a", TimeSpan.FromSeconds(30));
        var b = Instance("b");
        var actorB = b.NewActor();
        _ = actorB.RunAsync(default);
        await actorB.EnqueueAsync(Envelope("task-1", "e0"), default);
        await Eventually(() => InFlight(b) == 1, "B is waiting");

        b.Ownership.Changed(0); // B loses the partition as well
        await actorB.EnqueueAsync(new(Event("task-1", "e9"), 0, 9, Epoch: b.Ownership.Epoch(0)), default);
        await Eventually(() => b.Log.EventIds.Contains("e9"), "B stopped waiting and moved on");

        Assert.Equal(["e9"], b.Log.EventIds);
        Assert.Equal(ExecutionStatus.Processing, (await Record("e0")).Status); // e0 untouched
    }

    [Fact]
    public async Task A_killed_task_leaves_events_of_a_revoked_partition_to_their_new_owner()
    {
        var a = Instance("a");
        Hold(a, out var running);
        var actor = a.NewActor();
        var run = actor.RunAsync(default);
        await actor.EnqueueAsync(Envelope("task-1", "e0", offset: 0), default);
        await actor.EnqueueAsync(Envelope("task-1", "e1", offset: 1), default);
        await running.Task.WaitAsync(Patience);

        a.Ownership.Changed(0);
        actor.RequestKill();
        await run.WaitAsync(Patience);

        // The running one is recorded Killed (it was this instance's execution);
        // the buffered one gets no status here, and nothing is reported.
        Assert.Equal(["e0"], (await _redis.GetEventsAsync(Type, "task-1")).Select(r => r.EventId));
        Assert.Equal(ExecutionStatus.Killed, (await Record("e0")).Status);
        Assert.Equal(-1, a.Cursor());
    }

    // ------------------------------------------------------------ store failure

    [Fact]
    public async Task Renewal_that_keeps_failing_stops_the_service_and_the_event_stays_unreleased()
    {
        FaultingStatusStore store = null!;
        var h = new ActorHarness(wrapStore: inner => store = new FaultingStatusStore(inner),
            tune: w => w.ClaimLeaseSeconds = 0.15);
        var claims = 0;
        store.FailWhen = c => c.Method == nameof(IExecutionStatusStore.TryClaimAsync) && Interlocked.Increment(ref claims) > 1;
        Hold(h, out var running);
        var actor = h.NewActor();
        using var stop = new CancellationTokenSource();
        var run = actor.RunAsync(stop.Token);
        await actor.EnqueueAsync(Envelope("task-1", "e0"), default);
        await running.Task.WaitAsync(Patience);

        await Eventually(() => !h.Fatal.Failures.IsEmpty, "the service was told to stop");
        stop.Cancel(); // the host shutting down
        await run.WaitAsync(Patience);

        Assert.Single(h.Fatal.Failures);
        Assert.Equal(-1, h.Cursor());
        Assert.Equal(ExecutionStatus.Processing, await StatusOf(h.Status, Type, "task-1", "e0"));
    }
}
