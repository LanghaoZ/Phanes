using Microsoft.Extensions.Logging.Abstractions;
using Phanes.Task.Core.Actor;
using Phanes.Task.Core.Consumer;
using Phanes.Task.Core.Dispatch;
using Phanes.Task.Core.Hosting;
using Phanes.Task.Core.Options;
using Phanes.Task.Core.Registry;
using Phanes.Task.Core.Status;
using Phanes.Task.Core.Watermark;
using static CoreTests.TestUtil;

namespace CoreTests;

/// <summary>
/// A TaskLoop over fakes: in-memory source, publisher and status store.
/// <see cref="Status"/> is always the in-memory truth; <c>wrapStore</c> lets a
/// test put a misbehaving store between it and the loop/actors.
/// </summary>
internal sealed class LoopHarness : IAsyncDisposable
{
    public const string Type = "test.fake";

    public ExecutionLog Log { get; } = new();
    public FakeEventSource Source { get; } = new();
    public InMemoryExecutionStatusStore Status { get; }
    public FakePublisher Publisher { get; } = new();
    public FakeFatalHandler Fatal { get; } = new();
    public WatermarkManager Watermark { get; }
    public PartitionOwnership Ownership { get; } = new();
    public InstanceIdentity Instance { get; }
    public FakeScopeFactory Scopes { get; }
    public ActorRegistry Registry { get; }
    public TaskLoop Loop { get; }

    /// <param name="status">Pass the same store to a second harness to model a restart or a second instance.</param>
    /// <param name="taskType">Registered task type; with <paramref name="newTask"/> a real task class runs instead of FakeTask.</param>
    /// <param name="instance">This "process"'s id: the owner name on its leases.</param>
    public LoopHarness(
        IActorRegistry? registryOverride = null,
        Func<IExecutionStatusStore, IExecutionStatusStore>? wrapStore = null,
        InMemoryExecutionStatusStore? status = null,
        string taskType = Type,
        Func<Phanes.Task.Sdk.ITask>? newTask = null,
        string instance = "instance-a",
        Action<WorkerOptions>? tune = null)
    {
        Status = status ?? new InMemoryExecutionStatusStore();
        Instance = new InstanceIdentity(instance);
        var worker = FastWorker();
        tune?.Invoke(worker);
        var options = Options(worker: worker);
        var store = Guard(wrapStore?.Invoke(Status) ?? Status, Fatal);
        Watermark = new WatermarkManager(options, NullLogger<WatermarkManager>.Instance);
        Scopes = new FakeScopeFactory(Log, taskType) { NewTask = newTask };
        Registry = new ActorRegistry(new FakeTypeRegistry(taskType), Scopes, store,
            new TaskDispatcher(Publisher, options, NullLogger<TaskDispatcher>.Instance),
            Watermark, Ownership, Instance, options, NullLoggerFactory.Instance);
        Loop = new TaskLoop(options, Source, registryOverride ?? Registry, Watermark, Ownership, store, NullLogger<TaskLoop>.Instance);
    }

    public Task StartAsync() => Loop.StartAsync(default);

    public long Position(int partition = 0) => Source.Positions.TryGetValue(partition, out var p) ? p : -1;

    public async ValueTask DisposeAsync()
    {
        await Loop.StopAsync(default).WaitAsync(Patience);
        Loop.Dispose();
    }
}

/// <summary>One TaskActor over fakes, driven directly (no loop).</summary>
internal sealed class ActorHarness
{
    public const string Type = "test.fake";

    public ExecutionLog Log { get; } = new();
    public InMemoryExecutionStatusStore Status { get; }
    public FakePublisher Publisher { get; } = new();
    public FakeFatalHandler Fatal { get; } = new();
    public WatermarkManager Watermark { get; } = TestUtil.Watermark();
    public PartitionOwnership Ownership { get; } = new();
    public InstanceIdentity Instance { get; }
    public TaskDispatcher Dispatcher { get; }
    public FakeScopeFactory Scopes { get; }
    public ActorServices Services { get; }

    /// <param name="status">Share one store between two harnesses to model two instances.</param>
    /// <param name="instance">This "process"'s id: the owner name on its leases.</param>
    public ActorHarness(double idleSeconds = 300, int mailbox = 8, int maxChainDepth = 64,
        Func<IExecutionStatusStore, IExecutionStatusStore>? wrapStore = null,
        InMemoryExecutionStatusStore? status = null,
        string instance = "instance-a",
        Action<WorkerOptions>? tune = null)
    {
        Status = status ?? new InMemoryExecutionStatusStore();
        Instance = new InstanceIdentity(instance);
        var worker = FastWorker(idleSeconds, mailbox, maxChainDepth);
        tune?.Invoke(worker);
        Dispatcher = new TaskDispatcher(Publisher, Options(), NullLogger<TaskDispatcher>.Instance);
        Scopes = new FakeScopeFactory(Log, Type);
        Services = new ActorServices(Guard(wrapStore?.Invoke(Status) ?? Status, Fatal), Dispatcher, Watermark,
            Ownership, Instance, Options(worker: worker));
    }

    public TaskActor NewActor(string taskId = "task-1")
    {
        var descriptor = new TaskTypeDescriptor(Type, typeof(FakeTask), new FakeContext(Type), NullLogger.Instance);
        return new TaskActor(taskId, descriptor, Scopes.Create(Type, taskId), Services, NullLogger<TaskActor>.Instance);
    }

    /// <summary>Drain watermark notifications; returns the committed cursor for partition 0 (-1 = nothing released).</summary>
    public long Cursor()
    {
        Watermark.InitializePartition(0, 0);
        Watermark.Advance(DateTime.UtcNow);
        return Watermark.Snapshot.Single(s => s.Partition == 0).CommittedOffset;
    }
}
