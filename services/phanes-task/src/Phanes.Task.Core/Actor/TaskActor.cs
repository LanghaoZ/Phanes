using System.Diagnostics;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Phanes.Task.Core.Dispatch;
using Phanes.Task.Core.Model;
using Phanes.Task.Core.Registry;
using Phanes.Task.Core.Status;
using Phanes.Task.Sdk;

namespace Phanes.Task.Core.Actor;

using System.Threading.Tasks;

/// <summary>
/// Default ITaskActor. See ITaskActor for the lifecycle contract.
///
/// Concurrency: EnqueueAsync is called from the Task Loop thread, RunAsync
/// runs on the thread pool. The two meet only at <see cref="_gate"/>, which
/// makes "accept an event" and "retire" mutually exclusive.
///
/// Per-event flow:
///   still our partition? (no → discard: no status write, no release)
///   → claim: Processing + lease, one atomic step
///       already terminal        → release, nothing to execute
///       held by another instance→ mark in flight, ask again until it is
///                                 terminal (release) or the lease is free (execute)
///   → in-flight registered with the watermark
///   → ExecuteAsync inside an execution scope, lease renewed meanwhile
///   → on success: publish follow-ups FIRST, then terminal status (ends the lease)
///   → release the offset (completion notification)
/// Shutdown mid-execution leaves the event non-terminal and unreleased so
/// Kafka redelivers it, and drops the lease so whoever gets it next need not
/// wait; a kill records Killed and releases.
///
/// The lease is what stops two instances from both executing an event when
/// its partition moves mid-execution: the old owner keeps running and
/// renewing, the new owner's actor waits here. A lease nobody renews (owner
/// died) expires, and the waiting actor executes.
///
/// The lease also carries an end state back to an execution that cannot see
/// it otherwise. A kill during a hand-over reaches the partition's new owner,
/// which records Killed; the old owner no longer reads that partition. Its
/// next renewal is answered "already has an end state", and the execution is
/// cancelled: no status write (the first end state has won), no follow-ups,
/// and a completion report only if the partition is still this instance's.
///
/// Partition ownership: each envelope carries the partition's epoch at
/// dispatch. Once that epoch is stale the partition has changed hands since:
/// events not yet started are discarded, and for the one already running no
/// in-flight or completion report is sent — the partition's current owner
/// turns the terminal status into watermark progress.
///
/// An offset is released only AFTER its terminal status is in the store. If
/// the store stays down (StatusStoreUnavailableException from the guard, which
/// has already stopped the host) the actor retires and leaves the event as it
/// is: unreleased, to be redelivered after restart.
/// </summary>
public sealed class TaskActor : ITaskActor
{
    private const int ContinuationAttempts = 3;
    private static readonly TimeSpan ContinuationBackoff = TimeSpan.FromMilliseconds(200);
    private static readonly ActivitySource Tracing = new("Phanes.Task");

    private readonly IActorScope _scope;
    private readonly TaskTypeDescriptor _type;
    private readonly ActorServices _services;
    private readonly Channel<TaskEventEnvelope> _mailbox;
    private readonly TimeSpan _idleTimeout;
    private readonly ILogger<TaskActor> _logger;

    private readonly object _gate = new();
    private readonly CancellationTokenSource _kill = new();
    private bool _terminalWritten; // for the event in hand; run-loop thread only
    // Set BEFORE this actor starts writing the end state of the event in hand,
    // so the lease renewal can tell its own end state from somebody else's.
    private volatile bool _writingEndState;
    private bool _running = true;
    private volatile bool _completed;

    public TaskActor(
        string taskId,
        TaskTypeDescriptor type,
        IActorScope scope,
        ActorServices services,
        ILogger<TaskActor> logger)
    {
        TaskId = taskId;
        _type = type;
        _scope = scope;
        _services = services;
        _logger = logger;
        _idleTimeout = TimeSpan.FromSeconds(services.Worker.ActorIdleTimeoutSeconds);
        _mailbox = Channel.CreateBounded<TaskEventEnvelope>(new BoundedChannelOptions(services.Worker.ActorMailboxCapacity)
        {
            SingleReader = true,
            SingleWriter = false,
            FullMode = BoundedChannelFullMode.Wait,
        });
    }

    public string TaskId   { get; }
    public string TaskType => _type.TaskType;

    public bool IsRunning
    {
        get { lock (_gate) { return _running; } }
    }

    public bool IsCompleted => _completed;

    public async ValueTask<EnqueueResult> EnqueueAsync(TaskEventEnvelope envelope, CancellationToken ct)
    {
        while (true)
        {
            lock (_gate)
            {
                if (!_running)
                {
                    return EnqueueResult.NotRunning;
                }
                if (_mailbox.Writer.TryWrite(envelope))
                {
                    return EnqueueResult.Ok;
                }
            }
            if (!await _mailbox.Writer.WaitToWriteAsync(ct))
            {
                return EnqueueResult.NotRunning;
            }
        }
    }

    public void RequestKill() => _kill.Cancel();

    public async global::System.Threading.Tasks.Task RunAsync(CancellationToken shutdown)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(shutdown, _kill.Token);
        var ct = linked.Token;
        using var actorLog = _logger.BeginScope(new Dictionary<string, object>
        {
            ["TaskType"] = TaskType,
            ["TaskId"] = TaskId,
        });

        try
        {
            while (true)
            {
                if (!await WaitForEventOrIdleAsync(ct))
                {
                    if (TryRetire("idle"))
                    {
                        return;
                    }
                    continue;
                }

                while (_mailbox.Reader.TryRead(out var envelope))
                {
                    await ProcessAsync(envelope, ct);

                    if (IsTaskFinished() && TryRetire("finished"))
                    {
                        return;
                    }
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // shutdown or kill — handled in finally
        }
        catch (StatusStoreUnavailableException ex)
        {
            // The service is stopping. Whatever this actor holds stays
            // unreleased → redelivered after restart.
            _logger.LogError(ex, "Status store unavailable; actor retiring without releasing its events.");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Actor run loop faulted; retiring actor.");
        }
        finally
        {
            await RetireAsync(killed: _kill.IsCancellationRequested);
        }
    }

    private bool IsTaskFinished()
    {
        try
        {
            return _scope.Task.IsFinished();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "IsFinished threw; treating the task as finished.");
            return true;
        }
    }

    private async ValueTask<bool> WaitForEventOrIdleAsync(CancellationToken ct)
    {
        using var idle = CancellationTokenSource.CreateLinkedTokenSource(ct);
        idle.CancelAfter(_idleTimeout);
        try
        {
            return await _mailbox.Reader.WaitToReadAsync(idle.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return false;
        }
    }

    // ---------------------------------------------------------------- events

    private async global::System.Threading.Tasks.Task ProcessAsync(TaskEventEnvelope envelope, CancellationToken ct)
    {
        var evt = envelope.Event;
        using var eventLog = _logger.BeginScope(new Dictionary<string, object>
        {
            ["EventId"] = evt.EventId,
            ["Partition"] = envelope.Partition,
            ["Offset"] = envelope.Offset,
        });

        if (!await ClaimAsync(envelope, ct))
        {
            return; // finished elsewhere (released), or no longer this instance's (discarded)
        }

        // This instance holds the lease from here until the terminal status
        // is written, or until it gives the event up.
        _terminalWritten = false;
        _writingEndState = false;
        // Cancelled by the renewal when the event got its end state elsewhere.
        using var superseded = new CancellationTokenSource();
        using var execution = CancellationTokenSource.CreateLinkedTokenSource(ct, superseded.Token);
        using var stopRenewal = new CancellationTokenSource();
        var renewal = RenewLeaseAsync(evt, superseded, stopRenewal.Token);
        try
        {
            await ExecuteClaimedAsync(envelope, execution.Token, superseded.Token);
        }
        finally
        {
            // Renewal first: a renewal after the release would take the lease back.
            stopRenewal.Cancel();
            await renewal;
            if (!_terminalWritten)
            {
                // Shutdown (or a failure) ended the execution without an end
                // state: the event will be redelivered, and its next owner
                // must not have to wait for a lease nobody is using. (After an
                // end state written elsewhere there is no lease left to drop;
                // the call removes only this instance's own.)
                await DropLeaseAsync(evt);
            }
        }
    }

    private string Owner => _services.Instance.Id;
    private TimeSpan Lease => TimeSpan.FromSeconds(Math.Max(0.1, _services.Worker.ClaimLeaseSeconds));
    private TimeSpan ClaimRetry => TimeSpan.FromSeconds(Math.Max(0.01, _services.Worker.ClaimRetrySeconds));

    /// <summary>
    /// True: this instance holds the lease — execute. False: nothing to do
    /// here, and the envelope has been dealt with (released because the event
    /// already has an end state, or discarded because the partition moved).
    /// </summary>
    private async global::System.Threading.Tasks.Task<bool> ClaimAsync(TaskEventEnvelope envelope, CancellationToken ct)
    {
        var evt = envelope.Event;
        var waiting = false;
        try
        {
            while (true)
            {
                if (!_services.Ownership.IsCurrent(envelope))
                {
                    // Not started and the partition has changed hands: its
                    // owner reads the event from Kafka. No status write, no
                    // release.
                    _logger.LogInformation("Partition no longer owned; unstarted event discarded. waited={Waited}", waiting);
                    return false;
                }

                switch (await _services.Status.TryClaimAsync(TaskType, TaskId, evt.EventId, Owner, Lease, ct))
                {
                    case ClaimResult.AlreadyTerminal:
                        _logger.LogInformation(
                            waiting ? "Event finished by the instance that was executing it; releasing without executing."
                                    : "Event already terminal; skipping duplicate delivery.");
                        Release(envelope);
                        return false;

                    case ClaimResult.Claimed:
                        if (waiting)
                        {
                            _logger.LogWarning("Lease of the other instance is gone without an end state; executing the event here.");
                        }
                        MarkInFlight(envelope);
                        return true;

                    default: // HeldByOther
                        if (!waiting)
                        {
                            waiting = true;
                            // In flight here although it runs elsewhere: this
                            // instance owns the gap, so it is not reported stuck.
                            MarkInFlight(envelope);
                            _logger.LogInformation(
                                "Event is being executed by another instance; waiting for its end state or for its lease to expire.");
                        }
                        await global::System.Threading.Tasks.Task.Delay(ClaimRetry, ct);
                        break;
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested && _kill.IsCancellationRequested)
        {
            // Killed before this instance started it (typically while waiting).
            await WriteTerminalAsync(evt, ExecutionStatus.Killed, "task killed before execution");
            Release(envelope);
            throw;
        }
    }

    /// <summary>
    /// Keeps the lease alive while the event is in hand. Renewing is the same
    /// atomic step as claiming, so its answer also says what became of the
    /// event meanwhile:
    ///   end state written by somebody else → the execution here is cancelled
    ///     (<paramref name="superseded"/>). This is how a kill handled by the
    ///     partition's new owner reaches the old owner, at most one renewal
    ///     interval later.
    ///   lease held by another instance (this process was frozen for longer
    ///     than the lease) → it only says so: the execution carries on and the
    ///     first end state wins — the at-least-once case a lease cannot close.
    /// </summary>
    private async global::System.Threading.Tasks.Task RenewLeaseAsync(
        TaskEvent evt, CancellationTokenSource superseded, CancellationToken stop)
    {
        try
        {
            while (true)
            {
                await global::System.Threading.Tasks.Task.Delay(Lease / 3, stop);
                var renewed = await _services.Status.TryClaimAsync(TaskType, TaskId, evt.EventId, Owner, Lease, stop);
                if (renewed == ClaimResult.HeldByOther)
                {
                    _logger.LogWarning(
                        "Lease lost to another instance; the execution continues here too, the first end state wins. event_id={EventId}",
                        evt.EventId);
                    return;
                }
                if (renewed == ClaimResult.AlreadyTerminal)
                {
                    if (_writingEndState)
                    {
                        // This actor's own end state: the renewal raced the
                        // end of the execution. Nothing to cancel.
                        return;
                    }
                    _logger.LogInformation(
                        "Event was given its end state elsewhere while it was executing here; cancelling the execution. event_id={EventId}",
                        evt.EventId);
                    superseded.Cancel();
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            // the event is no longer in hand
        }
        catch (StatusStoreUnavailableException)
        {
            // The guard has stopped the host; shutdown cancels the execution.
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Lease renewal stopped unexpectedly. event_id={EventId}", evt.EventId);
        }
    }

    private async global::System.Threading.Tasks.Task DropLeaseAsync(TaskEvent evt)
    {
        if (_services.Status.IsTripped)
        {
            return; // store is down: the lease expires on its own
        }
        try
        {
            await _services.Status.ReleaseClaimAsync(TaskType, TaskId, evt.EventId, Owner, CancellationToken.None);
        }
        catch (StatusStoreUnavailableException ex)
        {
            // Nothing moved forward: the event is unreleased either way, and
            // the lease now simply runs out.
            _logger.LogWarning(ex, "Could not drop the lease; it will expire on its own. event_id={EventId}", evt.EventId);
        }
    }

    /// <param name="ct">Shutdown, kill, or <paramref name="superseded"/>.</param>
    /// <param name="superseded">The event got its end state elsewhere: stop, and write nothing.</param>
    private async global::System.Threading.Tasks.Task ExecuteClaimedAsync(
        TaskEventEnvelope envelope, CancellationToken ct, CancellationToken superseded)
    {
        var evt = envelope.Event;

        using var activity = Tracing.StartActivity("task.execute");
        activity?.SetTag("phanes.task_type", TaskType);
        activity?.SetTag("phanes.task_id", TaskId);
        activity?.SetTag("phanes.event_id", evt.EventId);

        TaskResult? result = null;
        Exception? thrown = null;
        try
        {
            using var execution = _scope.BeginExecution();
            var context = new TaskExecution(
                TaskType, TaskId, evt.EventId,
                RootTaskId: string.IsNullOrEmpty(evt.RootTaskId) ? TaskId : evt.RootTaskId,
                RootTaskType: string.IsNullOrEmpty(evt.RootTaskType) ? TaskType : evt.RootTaskType,
                ParentTaskId: evt.ParentTaskId,
                ChainDepth: evt.ChainDepth,
                Shared: _type.Shared,
                Logger: _type.Logger,
                Services: execution.Services);

            result = await _scope.Task.ExecuteAsync(context, evt, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            if (_kill.IsCancellationRequested)
            {
                await WriteTerminalAsync(evt, ExecutionStatus.Killed, "killed during execution");
                Release(envelope);
                throw;
            }
            if (!superseded.IsCancellationRequested)
            {
                // Shutdown: leave non-terminal and unreleased → Kafka redelivers.
                throw;
            }
            // Interrupted like a killed run, so not counted as an execution.
            Superseded(envelope);
            return;
        }
        catch (Exception ex)
        {
            thrown = ex;
        }

        // The task code ran to an outcome: count it before anything else, so a
        // second execution of the same event is visible in its status record.
        await _services.Status.RecordExecutionAsync(TaskType, TaskId, evt.EventId, CancellationToken.None);

        if (superseded.IsCancellationRequested)
        {
            // The task code did not stop when cancelled; its outcome is void.
            Superseded(envelope);
            return;
        }

        if (thrown is not null || result is null)
        {
            _logger.LogError(thrown, "Task execution threw.");
            activity?.SetStatus(ActivityStatusCode.Error, thrown?.GetType().Name);
            await WriteTerminalAsync(evt, ExecutionStatus.Failed,
                thrown is null ? "task returned no result" : $"{thrown.GetType().Name}: {thrown.Message}");
            Release(envelope);
            return;
        }

        if (!result.Ok)
        {
            _logger.LogWarning("Task returned not-ok. error={Error}", result.ErrorMessage);
            activity?.SetStatus(ActivityStatusCode.Error, "not_ok");
            await WriteTerminalAsync(evt, ExecutionStatus.Failed,
                string.IsNullOrEmpty(result.ErrorMessage) ? "task execution failed" : result.ErrorMessage);
            Release(envelope);
            return;
        }

        // Follow-ups BEFORE the terminal status and offset release: the
        // continuation must be durable before the source is marked done.
        var handoff = await PublishFollowUpsAsync(evt, result, ct);
        if (superseded.IsCancellationRequested)
        {
            Superseded(envelope);
            return;
        }
        switch (handoff)
        {
            case Handoff.LostToShutdown:
                _logger.LogWarning(
                    "Could not publish {Count} follow-up(s) during shutdown; leaving event for redelivery.",
                    result.NextEvents.Count);
                return;
            case Handoff.Failed:
                await WriteTerminalAsync(evt, ExecutionStatus.Failed, "continuation_persist_failed");
                Release(envelope);
                return;
        }

        await WriteTerminalAsync(evt, ExecutionStatus.Completed, null,
            string.IsNullOrEmpty(result.CompletionReason) ? null : result.CompletionReason);
        Release(envelope);
    }

    /// <summary>
    /// The event in hand has an end state this actor did not write. Nothing
    /// more is written for it here. The offset is reported complete under the
    /// usual rule: only while the partition is still this instance's — which
    /// it is not for the old owner in a hand-over, and is for an instance that
    /// took the event over from an owner that then finished it after all.
    /// </summary>
    private void Superseded(TaskEventEnvelope envelope)
    {
        _logger.LogDebug("Execution ended without an outcome here: the event already has its end state.");
        Release(envelope);
    }

    private enum Handoff { Ok, Failed, LostToShutdown }

    private async global::System.Threading.Tasks.Task<Handoff> PublishFollowUpsAsync(TaskEvent source, TaskResult result, CancellationToken ct)
    {
        if (result.NextEvents.Count == 0)
        {
            return Handoff.Ok;
        }

        if (await _services.Status.IsKilledAsync(TaskType, TaskId, ct))
        {
            _logger.LogInformation("Task is killed; dropping {Count} follow-up(s) at source.", result.NextEvents.Count);
            return Handoff.Ok;
        }

        var outcome = Handoff.Ok;
        for (var position = 0; position < result.NextEvents.Count; position++)
        {
            var next = result.NextEvents[position];
            var child = BuildChild(source, next, position);
            if (child.ChainDepth > _services.Worker.MaxChainDepth)
            {
                _logger.LogError(
                    "Dropping follow-up: chain depth {Depth} exceeds max {Max}. next_task_type={NextType} next_task_id={NextId}",
                    child.ChainDepth, _services.Worker.MaxChainDepth, child.TaskType, child.TaskId);
                continue; // deliberate drop, not a persistence failure
            }

            var delay = TimeSpan.FromMilliseconds(next.DelayMs);
            try
            {
                await RetryAsync(ct, attempt => delay > TimeSpan.Zero
                    ? _services.Dispatcher.SubmitWithDelayAsync(child, delay, ct)
                    : _services.Dispatcher.SubmitAsync(child, ct));
            }
            catch (DelayTooLongException ex)
            {
                _logger.LogError(ex, "Dropping malformed follow-up. next_task_id={NextId}", child.TaskId);
            }
            catch (Exception ex) when (ex is DispatcherClosedException or OperationCanceledException || ct.IsCancellationRequested)
            {
                return Handoff.LostToShutdown;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Follow-up publish failed after {Attempts} attempts. next_task_id={NextId}",
                    ContinuationAttempts, child.TaskId);
                outcome = Handoff.Failed; // keep going so siblings are not stranded
            }
        }
        return outcome;
    }

    private TaskEvent BuildChild(TaskEvent source, NextEvent next, int position)
    {
        var selfChain = next.TaskId == TaskId && next.TaskType == TaskType;
        var child = new TaskEvent
        {
            TaskType = next.TaskType,
            TaskId = next.TaskId,
            // Deterministic when the task did not name one: a repeated
            // execution of `source` must emit the same id (see FollowUpId).
            EventId = string.IsNullOrEmpty(next.EventId) ? FollowUpId.Derive(source, position) : next.EventId,
            Content = next.Content,
            Kind = TaskEventKind.Work,
            ProducerTaskId = TaskId,
            ChainDepth = selfChain ? source.ChainDepth : source.ChainDepth + 1,
            RootTaskId = string.IsNullOrEmpty(source.RootTaskId) ? TaskId : source.RootTaskId,
            RootTaskType = string.IsNullOrEmpty(source.RootTaskType) ? TaskType : source.RootTaskType,
            ParentTaskId = TaskId,
        };
        child.Context.Add(next.Context);
        return child;
    }

    private static async global::System.Threading.Tasks.Task RetryAsync(CancellationToken ct, Func<int, global::System.Threading.Tasks.Task> attempt)
    {
        for (var i = 1; ; i++)
        {
            try
            {
                await attempt(i);
                return;
            }
            catch (Exception ex) when (
                i < ContinuationAttempts
                && ex is not (DispatcherClosedException or DelayTooLongException or OperationCanceledException)
                && !ct.IsCancellationRequested)
            {
                await global::System.Threading.Tasks.Task.Delay(ContinuationBackoff * i, ct);
            }
        }
    }

    /// <summary>
    /// Record the terminal status. Throws StatusStoreUnavailableException when
    /// the store stays down: callers release the offset only on the line after
    /// this call, so a status that was not written is never released.
    /// </summary>
    private async global::System.Threading.Tasks.Task WriteTerminalAsync(TaskEvent evt, ExecutionStatus status, string? error, string? reason = null)
    {
        if (status != ExecutionStatus.Killed
            && await _services.Status.IsKilledAsync(TaskType, TaskId, CancellationToken.None))
        {
            status = ExecutionStatus.Killed;
            error = "task killed";
        }
        _writingEndState = true;
        await _services.Status.TrySetAsync(TaskType, TaskId, evt.EventId, status, error, reason, CancellationToken.None);
        _terminalWritten = true; // a terminal status ends the lease
    }

    private void MarkInFlight(TaskEventEnvelope envelope)
    {
        if (_services.Ownership.IsCurrent(envelope))
        {
            _services.Watermark.NotifyInFlight(envelope.Partition, envelope.Offset);
        }
    }

    /// <summary>
    /// Report the offset complete — unless the partition has changed hands
    /// since the event was read. Then the report is not this instance's to
    /// make: the current owner (another instance, or this one under a new
    /// assignment) reads the event again, finds the terminal status and
    /// releases it there.
    /// </summary>
    private void Release(TaskEventEnvelope envelope)
    {
        if (_services.Ownership.IsCurrent(envelope))
        {
            _services.Watermark.NotifyCompletion(envelope.Partition, envelope.Offset);
        }
        else
        {
            _logger.LogInformation(
                "Partition moved while the event was in hand; completion left to its current owner. partition={Partition} offset={Offset}",
                envelope.Partition, envelope.Offset);
        }
    }

    // ------------------------------------------------------------ retirement

    private bool TryRetire(string reason)
    {
        lock (_gate)
        {
            if (_mailbox.Reader.Count > 0)
            {
                return false;
            }
            _running = false;
            _completed = true;
            _mailbox.Writer.TryComplete();
        }
        _logger.LogDebug("Actor retired ({Reason}).", reason);
        return true;
    }

    /// <summary>
    /// Unconditional retirement. Killed: buffered events are recorded Killed
    /// and released. Shutdown/fault: they stay unreleased so Kafka redelivers
    /// them.
    /// </summary>
    private async global::System.Threading.Tasks.Task RetireAsync(bool killed)
    {
        lock (_gate)
        {
            _running = false;
            _completed = true;
            _mailbox.Writer.TryComplete();
        }

        var abandoned = 0;
        while (_mailbox.Reader.TryRead(out var envelope))
        {
            abandoned++;
            if (!killed || !_services.Ownership.IsCurrent(envelope))
            {
                continue; // not this instance's any more: its owner sees the kill marker
            }
            try
            {
                await WriteTerminalAsync(envelope.Event, ExecutionStatus.Killed, "task killed before execution");
                Release(envelope);
            }
            catch (StatusStoreUnavailableException)
            {
                killed = false; // store is down: leave the rest unreleased for redelivery
            }
        }
        if (abandoned > 0)
        {
            _logger.LogWarning("Actor retired with {Count} unprocessed events (killed={Killed}).", abandoned, killed);
        }

        try
        {
            _scope.Dispose();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Actor scope dispose failed.");
        }
    }

    public global::System.Threading.Tasks.Task SnapshotAsync()
        => throw new NotImplementedException("Phase 3");

    public global::System.Threading.Tasks.Task RestoreAsync(string taskId)
        => throw new NotImplementedException("Phase 3");
}
