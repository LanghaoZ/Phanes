using Autofac;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Phanes.Task.Core.Actor;
using Phanes.Task.Core.Consumer;
using Phanes.Task.Core.Dispatch;
using Phanes.Task.Core.Hosting;
using Phanes.Task.Core.Options;
using Phanes.Task.Core.Registry;
using Phanes.Task.Core.Status;
using Phanes.Task.Core.Watermark;
using Phanes.Task.Sdk;
using Phanes.Task.Tasks;
using Serilog.Extensions.Logging;

namespace Phanes.Task.Host;

/// <summary>
/// Autofac module for phanes-task. Everything is registered ONCE here; the
/// lifetime declaration decides where instances live:
///   SingleInstance                        → root (loop, registry, watermark, status, dispatcher)
///   InstancePerMatchingLifetimeScope("actor") → one per actor (task instances)
/// TaskLoop itself is a HostedService (Program.cs).
/// </summary>
internal sealed class TaskModule : Autofac.Module
{
    protected override void Load(ContainerBuilder builder)
    {
        // Built-in tasks live in Phanes.Task.Tasks. Phase 4 adds plugin
        // assemblies through the same registry + keyed registration path.
        var taskAssemblies = new[] { typeof(EchoTask).Assembly };
        var registry = new TaskTypeRegistry(taskAssemblies, new SerilogLoggerFactory());
        builder.RegisterInstance(registry).As<ITaskTypeRegistry>().AsSelf();

        foreach (var descriptor in registry.All)
        {
            builder.RegisterType(descriptor.ClrType)
                .Keyed<ITask>(descriptor.TaskType)
                .InstancePerMatchingLifetimeScope(AutofacActorScopeFactory.ActorTag);
        }

        builder.RegisterType<AutofacActorScopeFactory>().As<IActorScopeFactory>().SingleInstance();
        builder.RegisterType<ActorRegistry>().As<IActorRegistry>().SingleInstance();
        builder.RegisterType<KafkaTaskEventSource>().As<ITaskEventSource>().SingleInstance();
        builder.RegisterType<WatermarkManager>().As<IWatermarkManager>().SingleInstance();
        builder.RegisterType<PartitionOwnership>().AsSelf().SingleInstance();
        builder.RegisterInstance(InstanceIdentity.Create());
        builder.RegisterType<KafkaTaskEventPublisher>().As<ITaskEventPublisher>().SingleInstance();
        builder.RegisterType<TaskDispatcher>().As<ITaskDispatcher>().SingleInstance();

        // Redis is required. The factory throws when it is not configured or
        // not reachable; Program.cs resolves the store before the host starts,
        // so that failure happens at boot. The in-memory store is reachable
        // only through Redis:UseInMemoryStoreForTests.
        builder.Register(ctx => StatusStoreFactory.Create(
                ctx.Resolve<IOptions<TaskOptions>>(), ctx.Resolve<ILogger<TaskModule>>()))
            .As<IExecutionStatusStore>()
            .SingleInstance();

        // The loop and the actors reach the store only through the guard
        // (retry, then stop the process); the HTTP API reads the store directly.
        builder.RegisterType<StatusStoreGuard>().AsSelf().SingleInstance();
        builder.RegisterType<HostFatalErrorHandler>().As<IFatalErrorHandler>().SingleInstance();
    }
}
