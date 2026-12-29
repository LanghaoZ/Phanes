using Phanes.Task.Contracts;
using Phanes.Task.Core.Actor;
using Phanes.Task.Core.Status;
using Phanes.Task.Sdk;
using static CoreTests.TestUtil;

namespace CoreTests;

/// <summary>
/// The status store failing at runtime (design doc, "When Redis fails"). One
/// rule: DO NOT MOVE FORWARD. A failing call is retried briefly; if the store
/// stays down the fatal handler is invoked (the host stops the process) and
/// the event in hand is left exactly as it was — not executed past the failed
/// check, no terminal status invented, offset NOT released — so Kafka
/// redelivers it after restart.
///
/// Before this rule the same four failures produced four different outcomes
/// (a killed task ran; the loop crashed by accident; a partition was pinned
/// silently; finished work was released with its status stuck at processing).
/// </summary>
public class StatusStoreFailureTests
{
    private const string Type = LoopHarness.Type;

    private static bool Is(FaultingStatusStore.Call c, string method, ExecutionStatus? status = null)
        => c.Method == method && (status is null || c.Status == status);

    // ------------------------------------------------------------------ loop

    public static TheoryData<string> LoopChecks => new()
    {
        nameof(IExecutionStatusStore.IsKilledAsync),    // kill check   (was: swallowed, treated as not killed)
        nameof(IExecutionStatusStore.IsCompletedAsync), // replay guard (was: loop crashed)
        nameof(IExecutionStatusStore.TrySetAsync),      // Received     (was: loop crashed)
    };

    [Theory]
    [MemberData(nameof(LoopChecks))]
    public async Task Loop_check_that_keeps_failing_stops_the_service_and_leaves_the_event_untouched(string method)
    {
        FaultingStatusStore store = null!;
        var h = new LoopHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        if (method == nameof(IExecutionStatusStore.IsKilledAsync))
        {
            await h.Status.MarkKilledAsync(Type, "victim"); // a killed task must not slip through a failed kill check
        }
        await h.StartAsync();
        h.Source.Push(Event("before", "ok"));
        await Eventually(() => h.Position() == 1, "healthy event completed and released");

        store.FailWhen = c => Is(c, method);
        h.Source.Push(Event("victim", "e1"));
        h.Source.Push(Event("after", "e2"));

        await h.Loop.ExecuteTask!.WaitAsync(Patience);           // the loop ends by itself, without throwing
        Assert.Single(h.Fatal.Failures);                         // and has asked the host to stop
        Assert.True(h.Source.Closed);
        Assert.Equal(StoreAttempts, store.Failed.Count);         // bounded retry, then give up
        Assert.Equal(["ok"], h.Log.EventIds.ToArray());          // nothing ran past the failed check
        Assert.Equal(1, h.Position());                           // offsets 1 and 2 are not released
        Assert.Empty(await h.Status.GetEventsAsync(Type, "victim")); // no status invented
    }

    [Fact]
    public async Task Kill_marker_that_cannot_be_persisted_leaves_the_KILL_event_unreleased()
    {
        FaultingStatusStore store = null!;
        var h = new LoopHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        h.Log.OnExecute = async (_, _, ct) => { started.TrySetResult(); await Task.Delay(Timeout.Infinite, ct); return null; };
        await h.StartAsync();
        h.Source.Push(Event("victim", "running"));
        await started.Task.WaitAsync(Patience);

        store.FailWhen = c => Is(c, nameof(IExecutionStatusStore.MarkKilledAsync));
        h.Source.Push(new TaskEvent { TaskType = Type, TaskId = "victim", EventId = "k", Kind = TaskEventKind.Kill });

        await h.Loop.ExecuteTask!.WaitAsync(Patience);
        Assert.Single(h.Fatal.Failures);
        Assert.False(await h.Status.IsKilledAsync(Type, "victim"));
        Assert.Equal(-1, h.Position()); // neither the running event nor the KILL is released: both come back
        Assert.Equal(ExecutionStatus.Processing, await StatusOf(h.Status, Type, "victim", "running"));
    }

    [Fact]
    public async Task Skip_status_that_cannot_be_written_does_not_release_the_offset()
    {
        FaultingStatusStore store = null!;
        var h = new LoopHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        store.FailWhen = c => Is(c, nameof(IExecutionStatusStore.TrySetAsync), ExecutionStatus.Failed);
        await h.StartAsync();

        h.Source.Push(Event("t1", "orphan", taskType: "not.registered")); // would be skipped as Failed

        await h.Loop.ExecuteTask!.WaitAsync(Patience);
        Assert.Single(h.Fatal.Failures);
        Assert.Equal(-1, h.Position());
    }

    [Fact]
    public async Task Loop_rides_out_a_store_failure_shorter_than_the_retry()
    {
        FaultingStatusStore store = null!;
        await using var h = new LoopHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        var failures = 0;
        store.FailWhen = c => Is(c, nameof(IExecutionStatusStore.IsCompletedAsync))
                              && Interlocked.Increment(ref failures) < StoreAttempts;
        await h.StartAsync();

        h.Source.Push(Event("t1", "e0"));

        await Eventually(() => h.Position() == 1, "event processed after the store recovered");
        Assert.Equal(ExecutionStatus.Completed, await StatusOf(h.Status, Type, "t1", "e0"));
        Assert.Equal(StoreAttempts - 1, store.Failed.Count);
        Assert.Empty(h.Fatal.Failures);
    }

    // ----------------------------------------------------------------- actor

    [Fact]
    public async Task Claim_that_keeps_failing_stops_the_service_and_the_event_is_neither_run_nor_released()
    {
        FaultingStatusStore store = null!;
        var h = new ActorHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        store.FailWhen = c => Is(c, nameof(IExecutionStatusStore.TrySetAsync), ExecutionStatus.Processing);
        var actor = h.NewActor();
        var run = actor.RunAsync(default);
        h.Watermark.InitializePartition(0, 0);

        await actor.EnqueueAsync(Envelope("task-1", "e0", offset: 0), default);
        await run.WaitAsync(Patience);

        Assert.Single(h.Fatal.Failures);      // was: nobody told, partition pinned until someone restarted
        Assert.Equal(StoreAttempts, store.Failed.Count);
        Assert.Empty(h.Log.Executed);
        Assert.Equal(-1, h.Cursor());
        Assert.True(actor.IsCompleted);
    }

    public static TheoryData<string, ExecutionStatus> Outcomes => new()
    {
        { "ok", ExecutionStatus.Completed },
        { "notok", ExecutionStatus.Failed },
        { "throw", ExecutionStatus.Failed },
    };

    [Theory]
    [MemberData(nameof(Outcomes))]
    public async Task Terminal_write_that_keeps_failing_stops_the_service_and_does_not_release_the_offset(string outcome, ExecutionStatus terminal)
    {
        FaultingStatusStore store = null!;
        var h = new ActorHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        store.FailWhen = c => Is(c, nameof(IExecutionStatusStore.TrySetAsync), terminal);
        h.Log.OnExecute = (exec, _, _) => outcome switch
        {
            "notok" => Task.FromResult<TaskResult?>(TaskResults.Fail(exec, "nope")),
            "throw" => throw new InvalidOperationException("boom"),
            _ => Task.FromResult<TaskResult?>(null),
        };
        var actor = h.NewActor();
        var run = actor.RunAsync(default);
        h.Watermark.InitializePartition(0, 0);

        await actor.EnqueueAsync(Envelope("task-1", "e0", offset: 0), default);
        await actor.EnqueueAsync(Envelope("task-1", "e1", offset: 1), default);
        await run.WaitAsync(Patience);

        Assert.Single(h.Fatal.Failures);
        Assert.Equal(ExecutionStatus.Processing, await StatusOf(h.Status, Type, "task-1", "e0"));
        Assert.Equal(-1, h.Cursor());         // was: released → work done, status stuck, never redelivered
        Assert.True(actor.IsCompleted);       // and the actor does not carry on with e1
        Assert.DoesNotContain("e1", h.Log.EventIds);
    }

    [Fact]
    public async Task Terminal_write_survives_a_store_failure_shorter_than_the_retry()
    {
        FaultingStatusStore store = null!;
        var h = new ActorHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        var failures = 0;
        store.FailWhen = c => Is(c, nameof(IExecutionStatusStore.TrySetAsync), ExecutionStatus.Completed)
                              && Interlocked.Increment(ref failures) < StoreAttempts;
        h.Log.Finished = _ => true;
        var actor = h.NewActor();
        var run = actor.RunAsync(default);
        h.Watermark.InitializePartition(0, 0);

        await actor.EnqueueAsync(Envelope("task-1", "e0", offset: 0), default);
        await run.WaitAsync(Patience);

        Assert.Equal(ExecutionStatus.Completed, await StatusOf(h.Status, Type, "task-1", "e0"));
        Assert.Equal(0, h.Cursor());
        Assert.Empty(h.Fatal.Failures);
    }

    [Fact]
    public async Task Kill_marker_check_before_the_terminal_write_is_not_skipped_when_it_fails()
    {
        FaultingStatusStore store = null!;
        var h = new ActorHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        store.FailWhen = c => Is(c, nameof(IExecutionStatusStore.IsKilledAsync));
        var actor = h.NewActor();
        var run = actor.RunAsync(default);
        h.Watermark.InitializePartition(0, 0);

        await actor.EnqueueAsync(Envelope("task-1", "e0", offset: 0), default);
        await run.WaitAsync(Patience);

        // Without the check a killed task's event could be recorded Completed.
        Assert.Single(h.Fatal.Failures);
        Assert.Equal(ExecutionStatus.Processing, await StatusOf(h.Status, Type, "task-1", "e0"));
        Assert.Equal(-1, h.Cursor());
    }

    [Fact]
    public async Task Kill_during_a_store_outage_releases_nothing_it_could_not_record_as_killed()
    {
        FaultingStatusStore store = null!;
        var h = new ActorHarness(wrapStore: inner => store = new FaultingStatusStore(inner));
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        h.Log.OnExecute = async (_, _, ct) => { started.TrySetResult(); await Task.Delay(Timeout.Infinite, ct); return null; };
        var actor = h.NewActor();
        var run = actor.RunAsync(default);
        h.Watermark.InitializePartition(0, 0);
        await actor.EnqueueAsync(Envelope("task-1", "running", 0), default);
        await started.Task.WaitAsync(Patience);
        await actor.EnqueueAsync(Envelope("task-1", "queued", 1), default);

        store.FailWhen = c => Is(c, nameof(IExecutionStatusStore.TrySetAsync), ExecutionStatus.Killed);
        actor.RequestKill();
        await run.WaitAsync(Patience);

        Assert.Single(h.Fatal.Failures);
        Assert.Equal(-1, h.Cursor());
        Assert.Equal(ExecutionStatus.Processing, await StatusOf(h.Status, Type, "task-1", "running"));
        Assert.True(actor.IsCompleted);
    }

    // ----------------------------------------------------------------- guard

    [Fact]
    public async Task Guard_fails_immediately_once_tripped_and_reports_only_once()
    {
        var inner = new FaultingStatusStore(new InMemoryExecutionStatusStore()) { FailWhen = _ => true };
        var fatal = new FakeFatalHandler();
        var guard = Guard(inner, fatal);

        await Assert.ThrowsAsync<StatusStoreUnavailableException>(() => guard.IsKilledAsync("t", "a"));
        Assert.True(guard.IsTripped);
        Assert.Equal(StoreAttempts, inner.Failed.Count);

        inner.FailWhen = null; // the store is back, but the process is already stopping
        await Assert.ThrowsAsync<StatusStoreUnavailableException>(() => guard.TrySetAsync("t", "a", "e", ExecutionStatus.Completed));
        Assert.Equal(StoreAttempts, inner.Failed.Count);
        Assert.Single(fatal.Failures);
        Assert.Empty(await new InMemoryExecutionStatusStore().GetEventsAsync("t", "a"));
    }

    [Fact]
    public async Task Guard_lets_cancellation_through_without_declaring_the_store_dead()
    {
        var inner = new FaultingStatusStore(new InMemoryExecutionStatusStore()) { FailWhen = _ => true };
        var fatal = new FakeFatalHandler();
        var guard = new StatusStoreGuard(inner,
            Options(), fatal, Microsoft.Extensions.Logging.Abstractions.NullLogger<StatusStoreGuard>.Instance);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => guard.IsKilledAsync("t", "a", cts.Token));
        Assert.False(guard.IsTripped);
        Assert.Empty(fatal.Failures);
    }
}
