using System.Diagnostics;
using Xunit.Abstractions;

namespace IntegrationTests;

/// <summary>
/// Single-instance failure scenarios (design document, "Failure Recovery" →
/// "Single instance" and "When Redis fails"), on the real host as a child
/// process against the dev Kafka and Redis. One partition, so offsets are
/// predictable.
///
/// What "recovered" means in every test: the status of each event, how often
/// its task code ran ("executions" in the status record), and the group's
/// committed offset on the broker.
/// </summary>
[Trait("Category", "Integration")]
public sealed class CrashRecoveryTests(ITestOutputHelper output) : IAsyncLifetime
{
    private const string Slow = "phanes.slow";
    private const string Echo = "phanes.echo";

    private readonly HostBed _bed = new(output, partitions: 1);

    public Task InitializeAsync() => Task.CompletedTask;
    public async Task DisposeAsync() => await _bed.DisposeAsync();

    /// <summary>
    /// "Process dies while an event executes" and "process dies after an event
    /// finished but before its offset was committed", in one crash: a slow
    /// event is executing (offset 0) and an echo behind it has finished
    /// (offset 1) when the process is killed with SIGKILL.
    ///
    /// The dead process leaves its lease on the slow event behind. The
    /// restarted one is a different owner, so it waits until that lease has
    /// run out before it executes the event again.
    /// </summary>
    [HostFact]
    public async Task Hard_kill_mid_execution_redelivers_the_unfinished_event_and_skips_the_finished_one()
    {
        // Lease 20 s, renewed every 6.7 s: at the kill at least 13.3 s of it are left.
        const int leaseSeconds = 20;
        void LongLease(Dictionary<string, string> env) => env["PhanesTask__Worker__ClaimLeaseSeconds"] = leaseSeconds.ToString();
        var first = await _bed.StartHostAsync("first", LongLease);
        await first.SubmitAsync(Slow, "slow", content: "12000");
        await _bed.WaitForStatusAsync(first, Slow, ["slow"], "processing", "slow event is executing");
        await first.SubmitAsync(Echo, "echo");
        await _bed.WaitForStatusAsync(first, Echo, ["echo"], "completed", "echo behind it finished");

        // Give the commit machinery every chance to commit something it should
        // not: one watermark tick (2 s) and one client auto-commit (5 s).
        await Task.Delay(TimeSpan.FromSeconds(6));
        Assert.Equal("processing", (await first.EventsAsync(Slow, "slow")).Single().Status);
        var watermark = (await first.WatermarkAsync()).Single();
        Assert.Equal((-1L, 1, 1), (watermark.CommittedOffset, watermark.PendingCount, watermark.InFlightCount));
        Assert.Null((await _bed.CommittedAsync())[0]); // the finished echo is NOT committed past the unfinished slow

        first.Kill();
        var killed = Stopwatch.StartNew();
        _bed.Note("first killed (SIGKILL)");
        Assert.Null((await _bed.CommittedAsync())[0]);

        var second = await _bed.StartHostAsync("second", LongLease);
        await _bed.WaitForStatusAsync(second, Slow, ["slow"], "completed", "redelivered slow event completed");
        _bed.Note($"redelivered slow event completed {killed.Elapsed.TotalSeconds:0.0}s after the kill");
        // 12 s of execution that cannot have begun before the dead owner's
        // lease ran out (>= 13.3 s after the kill). Without the wait it would
        // be done some 15 s after the kill (start-up + 12 s).
        Assert.True(killed.Elapsed > TimeSpan.FromSeconds(23),
            $"the event was executed again before the dead owner's lease expired ({killed.Elapsed.TotalSeconds:0.0}s after the kill)");
        await _bed.WaitForZeroLagAsync("both offsets committed");

        Assert.Equal(1, (await second.EventsAsync(Slow, "slow")).Single().Executions); // the killed run never finished; the redelivery ran once
        Assert.Equal(1, (await second.EventsAsync(Echo, "echo")).Single().Executions); // redelivered too, but skipped by the replay guard
        Assert.Equal(2, (await _bed.CommittedAsync())[0]);
    }

    /// <summary>
    /// "Graceful stop with events in flight": offsets 0-1 finished, 2-4
    /// executing, 5 finished behind them.
    ///
    /// The stopping process drops its leases, so the restarted one executes
    /// the interrupted events without waiting. The lease here is longer than
    /// the test's patience: a lease left behind would fail the test.
    /// </summary>
    [HostFact]
    public async Task Graceful_stop_commits_only_the_finished_prefix_and_the_rest_is_redelivered()
    {
        void LeaseLongerThanTheTest(Dictionary<string, string> env) => env["PhanesTask__Worker__ClaimLeaseSeconds"] = "300";
        var first = await _bed.StartHostAsync("first", LeaseLongerThanTheTest);
        await first.SubmitAsync(Echo, "echo-0");
        await first.SubmitAsync(Echo, "echo-1");
        await _bed.WaitForStatusAsync(first, Echo, ["echo-0", "echo-1"], "completed", "leading echoes finished");
        string[] slow = ["slow-2", "slow-3", "slow-4"];
        foreach (var id in slow)
        {
            await first.SubmitAsync(Slow, id, content: "8000");
        }
        await _bed.WaitForStatusAsync(first, Slow, slow, "processing", "slow events are executing");
        await first.SubmitAsync(Echo, "echo-5");
        await _bed.WaitForStatusAsync(first, Echo, ["echo-5"], "completed", "trailing echo finished");

        Assert.Equal(0, await first.StopGracefullyAsync(TimeSpan.FromSeconds(40)));
        _bed.Note("first stopped (SIGTERM)");

        // Committed on close: exactly the proven prefix (offsets 0-1). Offset 5
        // is finished but sits behind the interrupted 2-4, which were neither
        // given a terminal status nor released.
        Assert.Equal(2, (await _bed.CommittedAsync())[0]);

        var second = await _bed.StartHostAsync("second", LeaseLongerThanTheTest);
        await _bed.WaitForStatusAsync(second, Slow, slow, "completed", "interrupted events redelivered and completed");
        await _bed.WaitForZeroLagAsync("everything committed");
        foreach (var id in slow)
        {
            Assert.Equal(1, (await second.EventsAsync(Slow, id)).Single().Executions); // only the redelivery ran to the end
        }
        Assert.Equal(1, (await second.EventsAsync(Echo, "echo-5")).Single().Executions); // redelivered, skipped by the replay guard
        Assert.Equal(6, (await _bed.CommittedAsync())[0]);
    }

    // ------------------------------------------------------------ Redis down

    /// <summary>
    /// Redis fails at runtime: the host's only route to Redis is cut while an
    /// event is executing. The terminal status cannot be written, so the
    /// service must stop rather than release the offset.
    /// </summary>
    [HostFact]
    public async Task Redis_outage_at_runtime_stops_the_process_and_the_event_is_redelivered_after_restart()
    {
        using var relay = new TcpRelay(Infra.Redis);
        var first = await _bed.StartHostAsync("first", env => env["PhanesTask__Redis__ConnectionString"] = relay.Endpoint);
        await first.SubmitAsync(Slow, "slow", content: "4000");
        await _bed.WaitForStatusAsync(first, Slow, ["slow"], "processing", "slow event is executing");

        relay.Cut();
        _bed.Note("redis cut for first");

        // Retry (3 attempts, each bounded by the client's 5 s timeout), then exit.
        var exitCode = await first.WaitForExitAsync(TimeSpan.FromSeconds(60));
        _bed.Note($"first exited with code {exitCode}");
        Assert.NotEqual(0, exitCode);
        Assert.Null((await _bed.CommittedAsync())[0]); // the event whose status could not be written was not released

        var second = await _bed.StartHostAsync("second"); // Redis reachable again
        Assert.Equal("processing", (await second.EventsAsync(Slow, "slow")).Single().Status); // no terminal status was invented
        await _bed.WaitForStatusAsync(second, Slow, ["slow"], "completed", "redelivered after restart");
        await _bed.WaitForZeroLagAsync("offset committed after the redelivery");
    }

    // -------------------------------------------------- Redis at startup

    [HostTheory]
    [InlineData("")]                                              // not configured
    [InlineData("127.0.0.1:1,connectTimeout=1000,connectRetry=1")] // configured, nothing listening
    public async Task Without_redis_the_process_exits_at_boot_before_it_serves_or_consumes(string connectionString)
    {
        var host = _bed.StartHostWithoutWaiting("doomed", env => env["PhanesTask__Redis__ConnectionString"] = connectionString);

        var exitCode = await host.WaitForExitAsync(TimeSpan.FromSeconds(30));

        Assert.NotEqual(0, exitCode);
        await Assert.ThrowsAsync<HttpRequestException>(() => host.Http.GetAsync("/task-types")); // never listened
        Assert.Empty(await _bed.MembersNowAsync()); // never joined the consumer group
    }
}
