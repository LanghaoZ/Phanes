using Phanes.Task.Core.Actor;
using Phanes.Task.Core.Status;
using static CoreTests.TestUtil;

namespace CoreTests;

/// <summary>
/// CHARACTERIZATION of what happens TODAY when the status store fails at
/// runtime (design doc, "Redis failures"). These pin the four behaviours found
/// by code reading, before they are replaced by one rule. Each test name says
/// what goes wrong.
/// </summary>
public class StatusStoreFailureTests
{
    private const string Type = LoopHarness.Type;

    [Fact]
    public async Task TODAY_loop_kill_check_failure_is_swallowed_and_a_killed_task_runs()
    {
        FaultingStatusStore store = null!;
        await using var h = new LoopHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        await h.Status.MarkKilledAsync(Type, "victim");
        store.FailWhen = c => c.Method == nameof(IExecutionStatusStore.IsKilledAsync);
        await h.StartAsync();

        h.Source.Push(Event("victim", "e0"));

        await Eventually(() => h.Log.EventIds.Contains("e0"), "the killed task's event executed anyway");
        await Eventually(() => h.Position() == 1, "and its offset was released");
        // The terminal write also consults the kill marker, fails, and is swallowed too.
        Assert.Equal(ExecutionStatus.Processing, await StatusOf(h.Status, Type, "victim", "e0"));
    }

    [Fact]
    public async Task TODAY_loop_replay_guard_failure_crashes_the_loop()
    {
        FaultingStatusStore store = null!;
        var h = new LoopHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        store.FailWhen = c => c.Method == nameof(IExecutionStatusStore.IsCompletedAsync);
        await h.StartAsync();

        h.Source.Push(Event("t1", "e0"));

        await Assert.ThrowsAsync<IOException>(() => h.Loop.ExecuteTask!.WaitAsync(Patience));
        Assert.True(h.Source.Closed);
        Assert.Empty(h.Log.Executed);
        Assert.Equal(-1, h.Position());
    }

    [Fact]
    public async Task TODAY_actor_claim_failure_retires_the_actor_and_pins_the_offset_silently()
    {
        FaultingStatusStore store = null!;
        var h = new ActorHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        store.FailWhen = c => c is { Method: nameof(IExecutionStatusStore.TrySetAsync), Status: ExecutionStatus.Processing };
        var actor = h.NewActor();
        var run = actor.RunAsync(default);
        h.Watermark.InitializePartition(0, 0);

        await actor.EnqueueAsync(Envelope("task-1", "e0", offset: 0), default);
        await run.WaitAsync(Patience);       // the run loop ends normally: nobody is told

        Assert.True(actor.IsCompleted);
        Assert.Empty(h.Log.Executed);        // never ran
        Assert.Equal(-1, h.Cursor());        // never released → partition pinned until restart
    }

    [Fact]
    public async Task TODAY_terminal_write_failure_is_swallowed_and_the_offset_released_anyway()
    {
        FaultingStatusStore store = null!;
        var h = new ActorHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        store.FailWhen = c => c is { Method: nameof(IExecutionStatusStore.TrySetAsync), Status: ExecutionStatus.Completed };
        h.Log.Finished = _ => true;
        var actor = h.NewActor();
        var run = actor.RunAsync(default);
        h.Watermark.InitializePartition(0, 0);

        await actor.EnqueueAsync(Envelope("task-1", "e0", offset: 0), default);
        await run.WaitAsync(Patience);

        Assert.Single(h.Log.Executed);                                                       // the work was done
        Assert.Equal(ExecutionStatus.Processing, await StatusOf(h.Status, Type, "task-1", "e0")); // status stuck forever
        Assert.Equal(0, h.Cursor());                                                         // offset released → never redelivered
    }
}
