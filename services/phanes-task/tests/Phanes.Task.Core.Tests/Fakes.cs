using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Phanes.Task.Contracts;
using Phanes.Task.Core.Actor;
using Phanes.Task.Core.Consumer;
using Phanes.Task.Core.Dispatch;
using Phanes.Task.Core.Hosting;
using Phanes.Task.Core.Model;
using Phanes.Task.Core.Options;
using Phanes.Task.Core.Registry;
using Phanes.Task.Core.Status;
using Phanes.Task.Core.Watermark;
using Phanes.Task.Sdk;

// Not under Phanes.Task.* on purpose: inside that namespace `Task` binds to
// the namespace instead of System.Threading.Tasks.Task.
namespace CoreTests;

/// <summary>Shared across all FakeTask instances of a test so executions are observable.</summary>
internal sealed class ExecutionLog
{
    private int _inFlight;
    public ConcurrentQueue<(string TaskId, string EventId)> Executed { get; } = new();
    public int MaxConcurrency { get; private set; }
    public Func<TaskExecution, TaskEvent, CancellationToken, Task<TaskResult?>>? OnExecute { get; set; }
    public Func<FakeTask, bool> Finished { get; set; } = _ => false;

    public IEnumerable<string> EventIds => Executed.Select(e => e.EventId);
    public bool Executing => Volatile.Read(ref _inFlight) > 0;

    internal void Enter() => MaxConcurrency = Math.Max(MaxConcurrency, Interlocked.Increment(ref _inFlight));
    internal void Exit() => Interlocked.Decrement(ref _inFlight);
}

internal sealed class FakeTask(string taskType, string taskId, ExecutionLog log) : ITask
{
    public string TaskType => taskType;
    public string TaskId => taskId;
    public int ExecutedCount { get; private set; }

    public async Task<TaskResult> ExecuteAsync(TaskExecution execution, TaskEvent evt, CancellationToken ct)
    {
        log.Enter();
        try
        {
            TaskResult? custom = null;
            if (log.OnExecute is not null)
            {
                custom = await log.OnExecute(execution, evt, ct);
            }
            ExecutedCount++;
            log.Executed.Enqueue((evt.TaskId, evt.EventId));
            return custom ?? TaskResults.Ok(execution);
        }
        finally
        {
            log.Exit();
        }
    }

    public bool IsFinished() => log.Finished(this);
}

internal sealed class FakeContext(string taskType) : ITaskContext
{
    public string TaskType => taskType;
    public ILogger Logger => NullLogger.Instance;
    public void Set<T>(string key, T value) where T : notnull { }
    public T Get<T>(string key) where T : notnull => throw new KeyNotFoundException(key);
}

internal sealed class FakeTypeRegistry(params string[] taskTypes) : ITaskTypeRegistry
{
    private readonly Dictionary<string, TaskTypeDescriptor> _types = taskTypes.ToDictionary(
        t => t, t => new TaskTypeDescriptor(t, typeof(FakeTask), new FakeContext(t), NullLogger.Instance));

    public bool TryGet(string taskType, out TaskTypeDescriptor descriptor) => _types.TryGetValue(taskType, out descriptor!);
    public IReadOnlyCollection<TaskTypeDescriptor> All => _types.Values;
}

/// <summary>
/// Creates one task per actor — a FakeTask, or whatever <see cref="NewTask"/>
/// builds (a real task class) — and records scopes so disposal is observable.
/// </summary>
internal sealed class FakeScopeFactory(ExecutionLog log, params string[] knownTypes) : IActorScopeFactory
{
    public ConcurrentBag<FakeScope> Created { get; } = new();
    public Func<ITask>? NewTask { get; init; }

    public IActorScope Create(string taskType, string taskId)
    {
        if (!knownTypes.Contains(taskType))
        {
            throw new KeyNotFoundException(taskType);
        }
        var scope = new FakeScope(NewTask?.Invoke() ?? new FakeTask(taskType, taskId, log));
        Created.Add(scope);
        return scope;
    }

    internal sealed class FakeScope(ITask task) : IActorScope
    {
        public FakeTask FakeTask => (FakeTask)task;
        public ITask Task => task;
        public bool Disposed { get; private set; }
        public IExecutionScope BeginExecution() => new Exec();
        public void Dispose() => Disposed = true;

        private sealed class Exec : IExecutionScope, IServiceProvider
        {
            public IServiceProvider Services => this;
            public object? GetService(Type serviceType) => null;
            public void Dispose() { }
        }
    }
}

internal sealed class FakePublisher : ITaskEventPublisher
{
    public ConcurrentQueue<TaskEvent> Published { get; } = new();
    public Func<TaskEvent, Exception?>? FailWith { get; set; }

    /// <summary>Called for every published event, e.g. to feed it back into a source like Kafka would.</summary>
    public Action<TaskEvent>? OnPublished { get; set; }

    public Task PublishAsync(TaskEvent evt, CancellationToken ct)
    {
        var failure = FailWith?.Invoke(evt);
        if (failure is not null)
        {
            throw failure;
        }
        if (Hold is not null)
        {
            return Held(evt, ct);
        }
        Published.Enqueue(evt);
        OnPublished?.Invoke(evt);
        return Task.CompletedTask;
    }

    /// <summary>A publish that does not get through until this completes (or the caller gives up).</summary>
    public Func<TaskEvent, Task>? Hold { get; set; }

    private async Task Held(TaskEvent evt, CancellationToken ct)
    {
        await Hold!(evt).WaitAsync(ct);
        Published.Enqueue(evt);
        OnPublished?.Invoke(evt);
    }
}

/// <summary>In-memory event source. Poll-thread hooks run inside Poll, like Kafka's.</summary>
internal sealed class FakeEventSource : ITaskEventSource
{
    private readonly ConcurrentQueue<ConsumedMessage> _messages = new();
    private readonly ConcurrentQueue<Action> _onPollThread = new();
    private readonly ConcurrentDictionary<int, long> _positions = new();
    private long _nextOffset;

    public Action<IReadOnlyList<int>>? OnPartitionsAssigned { get; set; }
    public Action<IReadOnlyList<int>>? OnPartitionsRevoked { get; set; }
    public Action<IReadOnlyList<int>>? OnPartitionsLost { get; set; }
    public bool Opened { get; private set; }
    public bool Closed { get; private set; }

    /// <summary>Next offset to read, per partition, as last stored.</summary>
    public IReadOnlyDictionary<int, long> Positions => _positions;

    /// <summary>Messages pushed so far (= the next offset).</summary>
    public long Pushed => Interlocked.Read(ref _nextOffset);

    public long Push(byte[]? value, int partition = 0)
    {
        var offset = Interlocked.Increment(ref _nextOffset) - 1;
        _messages.Enqueue(new ConsumedMessage(value, partition, offset));
        return offset;
    }

    public long Push(TaskEvent evt, int partition = 0)
        => Push(Google.Protobuf.MessageExtensions.ToByteArray(evt), partition);

    public Task RunOnPollThread(Action action)
    {
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _onPollThread.Enqueue(() =>
        {
            try { action(); done.SetResult(); }
            catch (Exception ex) { done.SetException(ex); }
        });
        return done.Task;
    }

    public void Open() => Opened = true;

    public ConsumedMessage? Poll(TimeSpan timeout)
    {
        while (_onPollThread.TryDequeue(out var action))
        {
            action();
        }
        if (_messages.TryDequeue(out var message))
        {
            return message;
        }
        Thread.Sleep(TimeSpan.FromMilliseconds(Math.Min(timeout.TotalMilliseconds, 5)));
        return null;
    }

    public void StorePosition(int partition, long nextOffset) => _positions[partition] = nextOffset;

    public void Close() => Closed = true;
}

internal static class TestUtil
{
    public static readonly TimeSpan Patience = TimeSpan.FromSeconds(5);

    public static StaticMonitor Options(Action<WorkerOptions>? _ = null, WorkerOptions? worker = null, KafkaOptions? kafka = null, DispatcherOptions? dispatcher = null)
        => new(new TaskOptions
        {
            Worker = worker ?? new WorkerOptions(),
            Kafka = kafka ?? new KafkaOptions { PollTimeoutMs = 5 },
            Dispatcher = dispatcher ?? new DispatcherOptions(),
            Redis = new RedisOptions { RetryAttempts = StoreAttempts, RetryBackoffMs = 1 },
        });

    /// <summary>Attempts the guard makes per store call in tests (the production default).</summary>
    public const int StoreAttempts = 3;

    public static StatusStoreGuard Guard(IExecutionStatusStore store, IFatalErrorHandler? fatal = null)
        => new(store, Options(), fatal ?? new FakeFatalHandler(), NullLogger<StatusStoreGuard>.Instance);

    /// <summary>IOptionsMonitor over a fixed value; tests can swap it to simulate a hot reload.</summary>
    public sealed class StaticMonitor(TaskOptions value) : IOptionsMonitor<TaskOptions>
    {
        public TaskOptions CurrentValue { get; set; } = value;
        public TaskOptions Get(string? name) => CurrentValue;
        public IDisposable? OnChange(Action<TaskOptions, string?> listener) => null;
    }

    public static WorkerOptions FastWorker(double idleSeconds = 300, int mailbox = 8, int maxChainDepth = 64) => new()
    {
        ActorIdleTimeoutSeconds = idleSeconds,
        ActorScanIntervalSeconds = 0.01,
        WatermarkCommitIntervalSeconds = 0.01,
        WatermarkStuckSeconds = 0.05,
        ActorMailboxCapacity = mailbox,
        MaxChainDepth = maxChainDepth,
        ClaimLeaseSeconds = 30,   // long: no renewal fires unless a test shortens it
        ClaimRetrySeconds = 0.01,
    };

    public static WatermarkManager Watermark(WorkerOptions? worker = null)
        => new(Options(worker: worker ?? FastWorker()), NullLogger<WatermarkManager>.Instance);

    public static TaskEvent Event(string taskId, string eventId, string taskType = "test.fake", string content = "")
        => new() { TaskType = taskType, TaskId = taskId, EventId = eventId, Content = content };

    public static TaskEventEnvelope Envelope(string taskId, string eventId, long offset = 0, int partition = 0, string taskType = "test.fake")
        => new(Event(taskId, eventId, taskType), partition, offset);

    public static async Task Eventually(Func<bool> condition, string because)
    {
        var deadline = DateTime.UtcNow + Patience;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
            {
                Assert.Fail($"Timed out waiting: {because}");
            }
            await Task.Delay(5);
        }
    }

    public static async Task<ExecutionStatus> StatusOf(IExecutionStatusStore store, string taskType, string taskId, string eventId)
        => (await store.GetEventsAsync(taskType, taskId)).Single(e => e.EventId == eventId).Status;
}

/// <summary>
/// A status store that fails on demand. <see cref="FailWhen"/> sees each call
/// before it reaches the inner store; returning true makes that call throw.
/// </summary>
internal sealed class FaultingStatusStore(IExecutionStatusStore inner) : IExecutionStatusStore
{
    /// <summary>One store call: the method name, and the status for TrySet.</summary>
    public readonly record struct Call(string Method, ExecutionStatus? Status, string TaskId, string? EventId);

    public Func<Call, bool>? FailWhen { get; set; }
    public ConcurrentQueue<Call> Failed { get; } = new();

    private void Check(string method, string taskId, string? eventId = null, ExecutionStatus? status = null)
    {
        var call = new Call(method, status, taskId, eventId);
        if (FailWhen?.Invoke(call) == true)
        {
            Failed.Enqueue(call);
            throw new IOException($"status store unavailable ({method})");
        }
    }

    public async Task<StatusWriteResult> TrySetAsync(
        string taskType, string taskId, string eventId, ExecutionStatus status,
        string? error = null, string? completionReason = null, CancellationToken ct = default)
    {
        await Task.Yield();
        Check(nameof(TrySetAsync), taskId, eventId, status);
        return await inner.TrySetAsync(taskType, taskId, eventId, status, error, completionReason, ct);
    }

    public async Task<bool> IsCompletedAsync(string taskType, string taskId, string eventId, CancellationToken ct = default)
    {
        await Task.Yield();
        Check(nameof(IsCompletedAsync), taskId, eventId);
        return await inner.IsCompletedAsync(taskType, taskId, eventId, ct);
    }

    public async Task<ClaimResult> TryClaimAsync(
        string taskType, string taskId, string eventId, string owner, TimeSpan lease, CancellationToken ct = default)
    {
        await Task.Yield();
        Check(nameof(TryClaimAsync), taskId, eventId);
        return await inner.TryClaimAsync(taskType, taskId, eventId, owner, lease, ct);
    }

    public async Task ReleaseClaimAsync(string taskType, string taskId, string eventId, string owner, CancellationToken ct = default)
    {
        await Task.Yield();
        Check(nameof(ReleaseClaimAsync), taskId, eventId);
        await inner.ReleaseClaimAsync(taskType, taskId, eventId, owner, ct);
    }

    public async Task<long> RecordExecutionAsync(string taskType, string taskId, string eventId, CancellationToken ct = default)
    {
        await Task.Yield();
        Check(nameof(RecordExecutionAsync), taskId, eventId);
        return await inner.RecordExecutionAsync(taskType, taskId, eventId, ct);
    }

    public async Task MarkKilledAsync(string taskType, string taskId, CancellationToken ct = default)
    {
        await Task.Yield();
        Check(nameof(MarkKilledAsync), taskId);
        await inner.MarkKilledAsync(taskType, taskId, ct);
    }

    public async Task<bool> IsKilledAsync(string taskType, string taskId, CancellationToken ct = default)
    {
        await Task.Yield();
        Check(nameof(IsKilledAsync), taskId);
        return await inner.IsKilledAsync(taskType, taskId, ct);
    }

    public Task<IReadOnlyList<EventStatusRecord>> GetEventsAsync(string taskType, string taskId, CancellationToken ct = default)
        => inner.GetEventsAsync(taskType, taskId, ct);
}

/// <summary>Records fatal failures instead of stopping a process.</summary>
internal sealed class FakeFatalHandler : IFatalErrorHandler
{
    public ConcurrentQueue<(string Reason, Exception? Exception)> Failures { get; } = new();
    public void Fail(string reason, Exception? exception = null) => Failures.Enqueue((reason, exception));
}

/// <summary>A clock tests move by hand, for lease expiry in the in-memory store.</summary>
internal sealed class ManualClock : TimeProvider
{
    private long _ticks = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).UtcTicks;
    public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref _ticks), TimeSpan.Zero);
    public void Advance(TimeSpan by) => Interlocked.Add(ref _ticks, by.Ticks);
}
