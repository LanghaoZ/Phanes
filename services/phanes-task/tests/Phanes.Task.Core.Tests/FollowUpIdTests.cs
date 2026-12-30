using Phanes.Task.Contracts;
using Phanes.Task.Core.Actor;
using Phanes.Task.Core.Status;
using Phanes.Task.Sdk;
using Phanes.Task.Tasks;
using static CoreTests.TestUtil;

namespace CoreTests;

/// <summary>
/// Follow-up event ids are derived from the source event and the follow-up's
/// position, so executing the same source event again emits the same ids
/// (design doc, "Deterministic follow-up ids").
/// </summary>
public class FollowUpIdTests
{
    private const string Countdown = PhanesNativeTaskTypes.Countdown;

    /// <summary>
    /// The crash this is for: follow-ups published, process gone before the
    /// source's end state is written. The source is redelivered, executes
    /// again and publishes its follow-up again. With random ids both copies
    /// run and the countdown continues twice from every such point.
    /// </summary>
    [Fact]
    public async Task Re_executing_a_source_event_after_a_crash_before_its_end_state_does_not_fork_a_countdown_chain()
    {
        var status = new InMemoryExecutionStatusStore(); // Redis: survives the "process"
        var start = Event("cd", "start", Countdown, content: "3");

        // First life. "start" executes and its follow-up is published; then the
        // end-state write fails for good and the service stops — the same
        // state a crash at that point leaves behind.
        FaultingStatusStore store = null!;
        var first = new LoopHarness(status: status, taskType: Countdown, newTask: () => new CountdownTask(),
            instance: "first-life", tune: w => w.ClaimLeaseSeconds = 0.3,
            wrapStore: inner => store = new FaultingStatusStore(inner));
        store.FailWhen = c => c is { Method: nameof(IExecutionStatusStore.TrySetAsync), Status: ExecutionStatus.Completed };
        await first.StartAsync();
        first.Source.Push(start);
        await Eventually(() => !first.Fatal.Failures.IsEmpty, "the service was told to stop");
        await first.DisposeAsync(); // what the host does next: a normal shutdown

        var alreadyInKafka = Assert.Single(first.Publisher.Published);
        Assert.Equal("2", alreadyInKafka.Content);
        Assert.Equal(ExecutionStatus.Processing, await StatusOf(status, Countdown, "cd", "start"));
        Assert.Equal(-1, first.Position()); // not committed → Kafka redelivers "start"

        // Second life: another process, so it first waits out the lease the
        // first one left on "start". Kafka hands back "start", then the
        // follow-up that was already in the topic. Whatever is published now
        // comes back as well.
        await using var second = new LoopHarness(status: status, taskType: Countdown, newTask: () => new CountdownTask(),
            instance: "second-life");
        second.Publisher.OnPublished = evt => second.Source.Push(evt);
        await second.StartAsync();
        second.Source.Push(start);
        second.Source.Push(alreadyInKafka);

        await Eventually(
            () => status.GetEventsAsync(Countdown, "cd").Result.Any(e => e.CompletionReason == "reached_zero")
                  && second.Position() == second.Source.Pushed,
            "countdown reached zero and every delivered message was released");

        var events = await status.GetEventsAsync(Countdown, "cd");
        Assert.All(events, e => Assert.Equal(ExecutionStatus.Completed, e.Status));
        Assert.Equal(4, events.Count);                                   // start + 2, 1, 0. A fork shows up as 7.
        Assert.Equal(2, events.Single(e => e.EventId == "start").Executions); // the repeat itself is expected (at-least-once)
        Assert.All(events.Where(e => e.EventId != "start"), e => Assert.Equal(1, e.Executions));
        Assert.Equal(5, second.Source.Pushed);                           // start, 2, 2 again (dropped), 1, 0
    }

    [Fact]
    public async Task Unnamed_follow_ups_get_ids_that_depend_only_on_the_source_event_and_their_position()
    {
        async Task<TaskEvent[]> Run(string taskId, string eventId)
        {
            var h = new ActorHarness();
            h.Log.OnExecute = (exec, _, _) =>
            {
                var r = TaskResults.Ok(exec);
                r.NextEvents.Add(TaskResults.Continue(exec, "a"));
                r.NextEvents.Add(TaskResults.Spawn("test.other", "child", "b"));
                r.NextEvents.Add(TaskResults.Spawn("test.other", "child", "c"));
                r.NextEvents.Add(TaskResults.Spawn("test.other", "child", "d", eventId: "named-by-the-task"));
                return Task.FromResult<TaskResult?>(r);
            };
            h.Log.Finished = _ => true;
            var actor = h.NewActor(taskId);
            var run = actor.RunAsync(default);
            await actor.EnqueueAsync(Envelope(taskId, eventId), default);
            await run.WaitAsync(Patience);
            return h.Publisher.Published.ToArray();
        }

        var once = await Run("task-1", "e0");
        var again = await Run("task-1", "e0");            // the same source event, executed again
        var otherEvent = await Run("task-1", "e1");
        var otherTask = await Run("task-2", "e0");        // same event id, different task, same target

        Assert.Equal(once.Select(e => e.EventId), again.Select(e => e.EventId));
        Assert.Equal(4, once.Select(e => e.EventId).Distinct().Count());       // position separates siblings
        Assert.Equal("named-by-the-task", once[3].EventId);                    // a named id is left alone
        Assert.All(once.Take(3), e => Assert.Matches("^[0-9a-f]{32}$", e.EventId));
        Assert.Empty(once.Take(3).Select(e => e.EventId).Intersect(otherEvent.Select(e => e.EventId)));
        Assert.Empty(once.Take(3).Select(e => e.EventId).Intersect(otherTask.Select(e => e.EventId)));
    }

    [Fact]
    public void Derived_ids_do_not_confuse_adjacent_parts()
    {
        static TaskEvent Source(string type, string task, string evt) => new() { TaskType = type, TaskId = task, EventId = evt };

        Assert.NotEqual(FollowUpId.Derive(Source("t", "ab", "c"), 0), FollowUpId.Derive(Source("t", "a", "bc"), 0));
        Assert.NotEqual(FollowUpId.Derive(Source("t", "a", "e1"), 1), FollowUpId.Derive(Source("t", "a", "e"), 11));
        Assert.Equal(FollowUpId.Derive(Source("t", "a", "e"), 3), FollowUpId.Derive(Source("t", "a", "e"), 3));
    }

    [Fact]
    public void Sdk_helpers_leave_the_id_to_the_framework_unless_the_task_names_one()
    {
        var exec = new TaskExecution("t", "a", "e", "a", "t", "", 0, new FakeContext("t"),
            Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance, null!);

        Assert.Empty(TaskResults.Continue(exec, "x").EventId);
        Assert.Empty(TaskResults.Spawn("t2", "b", "x").EventId);
        Assert.Equal("mine", TaskResults.Continue(exec, "x", eventId: "mine").EventId);
    }
}
