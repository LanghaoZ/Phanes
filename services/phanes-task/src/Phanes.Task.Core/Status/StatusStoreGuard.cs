using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Phanes.Task.Core.Hosting;
using Phanes.Task.Core.Options;

namespace Phanes.Task.Core.Status;

using System.Threading.Tasks;

/// <summary>
/// Thrown once the status store has kept failing through the bounded retry.
/// By then the host has been asked to stop; the caller must leave its event
/// exactly as it is — no status, no offset release.
/// </summary>
public sealed class StatusStoreUnavailableException(string operation, Exception? inner)
    : Exception($"Status store unavailable: {operation} kept failing; the service is stopping without moving forward.", inner);

/// <summary>
/// The processing path's only door to the status store (the loop and the
/// actors; the HTTP API reads the store directly). It enforces one rule for a
/// store that fails at runtime: DO NOT MOVE FORWARD.
///
///   - every call is retried briefly (Redis:RetryAttempts, Redis:RetryBackoffMs);
///   - if it still fails, the host is told to stop and the call throws
///     <see cref="StatusStoreUnavailableException"/>. Nothing is swallowed.
///
/// Callers let that exception end their work without releasing the offset, so
/// Kafka redelivers the event after restart. Once tripped, every later call
/// fails immediately: the process is on its way out and must not make
/// half-progress against a store that is coming and going.
/// </summary>
public sealed class StatusStoreGuard
{
    private readonly IExecutionStatusStore _store;
    private readonly IOptionsMonitor<TaskOptions> _options;
    private readonly IFatalErrorHandler _fatal;
    private readonly ILogger<StatusStoreGuard> _logger;
    private volatile bool _tripped;

    public StatusStoreGuard(
        IExecutionStatusStore store,
        IOptionsMonitor<TaskOptions> options,
        IFatalErrorHandler fatal,
        ILogger<StatusStoreGuard> logger)
    {
        _store = store;
        _options = options;
        _fatal = fatal;
        _logger = logger;
    }

    /// <summary>True once the store has been declared unavailable.</summary>
    public bool IsTripped => _tripped;

    public Task<StatusWriteResult> TrySetAsync(
        string taskType, string taskId, string eventId, ExecutionStatus status,
        string? error = null, string? completionReason = null, CancellationToken ct = default)
        => RunAsync($"write status '{status.Wire()}'",
            () => _store.TrySetAsync(taskType, taskId, eventId, status, error, completionReason, ct), ct);

    public Task<bool> IsCompletedAsync(string taskType, string taskId, string eventId, CancellationToken ct = default)
        => RunAsync("replay check", () => _store.IsCompletedAsync(taskType, taskId, eventId, ct), ct);

    public Task<ClaimResult> TryClaimAsync(
        string taskType, string taskId, string eventId, string owner, TimeSpan lease, CancellationToken ct = default)
        => RunAsync("claim", () => _store.TryClaimAsync(taskType, taskId, eventId, owner, lease, ct), ct);

    public Task ReleaseClaimAsync(string taskType, string taskId, string eventId, string owner, CancellationToken ct = default)
        => RunAsync("release claim", async () =>
        {
            await _store.ReleaseClaimAsync(taskType, taskId, eventId, owner, ct);
            return true;
        }, ct);

    public Task<long> RecordExecutionAsync(string taskType, string taskId, string eventId, CancellationToken ct = default)
        => RunAsync("count execution", () => _store.RecordExecutionAsync(taskType, taskId, eventId, ct), ct);

    public Task<bool> IsKilledAsync(string taskType, string taskId, CancellationToken ct = default)
        => RunAsync("kill check", () => _store.IsKilledAsync(taskType, taskId, ct), ct);

    public Task MarkKilledAsync(string taskType, string taskId, CancellationToken ct = default)
        => RunAsync("write kill marker", async () =>
        {
            await _store.MarkKilledAsync(taskType, taskId, ct);
            return true;
        }, ct);

    private async Task<T> RunAsync<T>(string operation, Func<Task<T>> call, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            if (_tripped)
            {
                throw new StatusStoreUnavailableException(operation, null);
            }

            var redis = _options.CurrentValue.Redis;
            try
            {
                return await call();
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (attempt < Math.Max(1, redis.RetryAttempts))
            {
                _logger.LogWarning(ex,
                    "Status store call failed, retrying. operation={Operation} attempt={Attempt}/{Attempts}",
                    operation, attempt, redis.RetryAttempts);
                await Task.Delay(TimeSpan.FromMilliseconds(Math.Max(0, redis.RetryBackoffMs) * attempt), ct);
            }
            catch (Exception ex)
            {
                _tripped = true;
                _fatal.Fail($"status store unavailable: {operation} failed {attempt} time(s)", ex);
                throw new StatusStoreUnavailableException(operation, ex);
            }
        }
    }
}
