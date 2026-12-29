namespace Phanes.Task.Core.Hosting;

/// <summary>
/// The way out when the service cannot continue correctly. The host's
/// implementation stops the process with a non-zero exit code; whatever was
/// not finished stays uncommitted in Kafka and is redelivered after restart.
/// Safe to call more than once and from any thread.
/// </summary>
public interface IFatalErrorHandler
{
    void Fail(string reason, Exception? exception = null);
}
