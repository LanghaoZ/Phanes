using System.Diagnostics;
using Autofac;
using Autofac.Core;
using Autofac.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Phanes.Task.Core.Actor;
using Phanes.Task.Core.Consumer;
using Phanes.Task.Core.Hosting;
using Phanes.Task.Core.Options;
using Phanes.Task.Core.Registry;
using Phanes.Task.Core.Status;
using Phanes.Task.Sdk;
using Phanes.Task.Tasks;

namespace HostTests;

public class ContainerCompositionTests
{
    /// <summary>The explicit switch that lets these tests run without Redis.</summary>
    private static void InMemoryForTests(TaskOptions o) => o.Redis.UseInMemoryStoreForTests = true;

    private static IContainer BuildContainer(Action<TaskOptions> configure, IHostApplicationLifetime? lifetime = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddOptions<TaskOptions>().Configure(configure);
        services.AddSingleton(lifetime ?? new RecordingLifetime());
        var builder = new ContainerBuilder();
        builder.Populate(services);
        builder.RegisterModule<Phanes.Task.Host.TaskModule>();
        return builder.Build();
    }

    private sealed class RecordingLifetime : IHostApplicationLifetime
    {
        public int StopRequests;
        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => CancellationToken.None;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication() => Interlocked.Increment(ref StopRequests);
    }

    [Fact]
    public void Every_built_in_task_type_is_registered_and_resolvable_per_actor_scope()
    {
        using var container = BuildContainer(InMemoryForTests);
        var types = container.Resolve<ITaskTypeRegistry>();
        var factory = container.Resolve<IActorScopeFactory>();

        Assert.Equal(
            new[] { PhanesNativeTaskTypes.Countdown, PhanesNativeTaskTypes.Echo, PhanesNativeTaskTypes.Flaky, PhanesNativeTaskTypes.Slow },
            types.All.Select(t => t.TaskType).OrderBy(x => x));

        using var a = factory.Create(PhanesNativeTaskTypes.Echo, "t1");
        using var b = factory.Create(PhanesNativeTaskTypes.Echo, "t2");
        Assert.IsType<EchoTask>(a.Task);
        Assert.NotSame(a.Task, b.Task);                   // one instance per actor scope
        using var exec = a.BeginExecution();
        Assert.NotNull(exec.Services.GetService(typeof(ITaskTypeRegistry))); // singletons visible from execution scope
    }

    [Fact]
    public void Unknown_task_type_is_a_KeyNotFound_at_the_factory()
    {
        using var container = BuildContainer(InMemoryForTests);
        var factory = container.Resolve<IActorScopeFactory>();
        Assert.Throws<KeyNotFoundException>(() => factory.Create("nope.nope", "t1"));
    }

    [Fact]
    public void Everything_the_task_loop_needs_resolves()
    {
        using var container = BuildContainer(InMemoryForTests);
        Assert.NotNull(container.Resolve<IActorRegistry>());
        Assert.NotNull(container.Resolve<StatusStoreGuard>());
        Assert.NotNull(container.Resolve<ITaskEventSource>());
    }

    // --------------------------------------------------- Redis is required

    [Fact]
    public void Empty_redis_connection_string_fails_and_names_the_setting()
    {
        // No silent fallback: an unconfigured service must not run on a store
        // that forgets everything on restart.
        using var container = BuildContainer(_ => { });

        var ex = Assert.Throws<DependencyResolutionException>(() => container.Resolve<IExecutionStatusStore>());

        var cause = Assert.IsType<InvalidOperationException>(ex.GetBaseException());
        Assert.Contains("PhanesTask:Redis:ConnectionString", cause.Message);
        Assert.Contains("PhanesTask__Redis__ConnectionString", cause.Message);
    }

    [Fact]
    public void In_memory_store_needs_the_explicit_switch()
    {
        using var container = BuildContainer(InMemoryForTests);
        Assert.IsType<InMemoryExecutionStatusStore>(container.Resolve<IExecutionStatusStore>());
    }

    [Theory]
    [InlineData("127.0.0.1:1,connectTimeout=500,connectRetry=1")]
    // abortConnect=false normally means "start anyway and connect in the background".
    [InlineData("127.0.0.1:1,connectTimeout=500,connectRetry=1,abortConnect=false")]
    public void Unreachable_redis_fails_when_the_store_is_built_not_at_the_first_call(string connectionString)
    {
        using var container = BuildContainer(o => o.Redis.ConnectionString = connectionString + ",password=s3cret-do-not-log");
        var clock = Stopwatch.StartNew();

        var ex = Assert.Throws<DependencyResolutionException>(() => container.Resolve<IExecutionStatusStore>());

        var cause = Assert.IsType<InvalidOperationException>(ex.InnerException);
        Assert.Contains("PhanesTask:Redis:ConnectionString", cause.Message);
        Assert.Contains("127.0.0.1:1", cause.Message);
        Assert.DoesNotContain("s3cret", ex.ToString());      // the message names endpoints, never the full string
        Assert.InRange(clock.Elapsed, TimeSpan.Zero, TimeSpan.FromSeconds(20));
    }

    // ------------------------------------------------------------ fail-stop

    [Fact]
    public void Fatal_handler_stops_the_host_once_with_a_non_zero_exit_code()
    {
        var lifetime = new RecordingLifetime();
        using var container = BuildContainer(InMemoryForTests, lifetime);
        var handler = container.Resolve<IFatalErrorHandler>();
        var before = Environment.ExitCode;
        try
        {
            handler.Fail("status store unavailable", new IOException("down"));
            handler.Fail("again");

            Assert.Equal(1, lifetime.StopRequests);
            Assert.NotEqual(0, Environment.ExitCode);
        }
        finally
        {
            Environment.ExitCode = before; // do not fail the test run itself
        }
    }
}
