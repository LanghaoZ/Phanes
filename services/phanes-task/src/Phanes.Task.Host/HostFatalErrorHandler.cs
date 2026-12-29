using Phanes.Task.Core.Hosting;

namespace Phanes.Task.Host;

/// <summary>
/// Stops the host and makes the process exit non-zero. Shutdown is the normal
/// graceful one: actors are cancelled, nothing unfinished is released, the
/// consumer commits only what the watermark proved complete.
/// </summary>
internal sealed class HostFatalErrorHandler(IHostApplicationLifetime lifetime, ILogger<HostFatalErrorHandler> logger)
    : IFatalErrorHandler
{
    public const int ExitCode = 1;

    private int _failed;

    public void Fail(string reason, Exception? exception = null)
    {
        if (Interlocked.Exchange(ref _failed, 1) == 1)
        {
            return;
        }
        logger.LogCritical(exception,
            "FATAL: {Reason}. Stopping the service; unfinished events stay uncommitted and are redelivered after restart.",
            reason);
        Environment.ExitCode = ExitCode;
        lifetime.StopApplication();
    }
}
