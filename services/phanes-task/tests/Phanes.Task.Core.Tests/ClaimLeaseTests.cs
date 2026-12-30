using Phanes.Task.Core.Status;

namespace CoreTests;

/// <summary>
/// The claim: Processing + lease in one step, three outcomes. Semantics of
/// the in-memory store; an integration test holds the Redis store to the same.
/// </summary>
public class ClaimLeaseTests
{
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(10);
    private readonly ManualClock _clock = new();
    private readonly InMemoryExecutionStatusStore _store;

    public ClaimLeaseTests() => _store = new InMemoryExecutionStatusStore(_clock);

    private Task<ClaimResult> Claim(string owner, TimeSpan? lease = null) => _store.TryClaimAsync("t", "a", "e", owner, lease ?? Lease);
    private async Task<ExecutionStatus> Status() => (await _store.GetEventsAsync("t", "a")).Single().Status;

    [Fact]
    public async Task First_claim_wins_and_a_second_instance_is_told_the_event_is_held()
    {
        Assert.Equal(ClaimResult.Claimed, await Claim("a"));
        Assert.Equal(ExecutionStatus.Processing, await Status());

        Assert.Equal(ClaimResult.HeldByOther, await Claim("b"));
        Assert.Equal(ClaimResult.Claimed, await Claim("a")); // the holder asking again renews
    }

    [Fact]
    public async Task A_lease_nobody_renews_expires_and_the_event_can_be_claimed_by_another_instance()
    {
        await Claim("a");

        _clock.Advance(Lease - TimeSpan.FromMilliseconds(1));
        Assert.Equal(ClaimResult.HeldByOther, await Claim("b"));

        _clock.Advance(TimeSpan.FromMilliseconds(1));
        Assert.Equal(ClaimResult.Claimed, await Claim("b"));
        Assert.Equal(ClaimResult.HeldByOther, await Claim("a")); // and now it is b's
    }

    [Fact]
    public async Task Renewing_pushes_the_expiry_out()
    {
        await Claim("a");
        _clock.Advance(TimeSpan.FromSeconds(8));
        await Claim("a"); // renew at t=8 → expires at t=18

        _clock.Advance(TimeSpan.FromSeconds(9)); // t=17
        Assert.Equal(ClaimResult.HeldByOther, await Claim("b"));
        _clock.Advance(TimeSpan.FromSeconds(1)); // t=18
        Assert.Equal(ClaimResult.Claimed, await Claim("b"));
    }

    [Theory]
    [InlineData(ExecutionStatus.Completed)]
    [InlineData(ExecutionStatus.Failed)]
    [InlineData(ExecutionStatus.Killed)]
    public async Task A_terminal_event_cannot_be_claimed_by_anyone_lease_or_not(ExecutionStatus terminal)
    {
        await Claim("a");
        await _store.TrySetAsync("t", "a", "e", terminal);

        Assert.Equal(ClaimResult.AlreadyTerminal, await Claim("a"));
        Assert.Equal(ClaimResult.AlreadyTerminal, await Claim("b"));
        _clock.Advance(Lease * 2);
        Assert.Equal(ClaimResult.AlreadyTerminal, await Claim("b"));
        Assert.Equal(terminal, await Status());
    }

    [Fact]
    public async Task Releasing_frees_the_event_at_once_but_only_for_the_holder()
    {
        await Claim("a");

        await _store.ReleaseClaimAsync("t", "a", "e", "b"); // not the holder: nothing happens
        Assert.Equal(ClaimResult.HeldByOther, await Claim("b"));

        await _store.ReleaseClaimAsync("t", "a", "e", "a");
        Assert.Equal(ExecutionStatus.Processing, await Status()); // status untouched
        Assert.Equal(ClaimResult.Claimed, await Claim("b"));
    }

    [Fact]
    public async Task Claiming_raises_the_status_to_processing_and_never_lowers_or_recounts_anything()
    {
        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Received);
        await _store.RecordExecutionAsync("t", "a", "e");

        Assert.Equal(ClaimResult.Claimed, await Claim("a"));
        var record = (await _store.GetEventsAsync("t", "a")).Single();
        Assert.Equal((ExecutionStatus.Processing, 1L), (record.Status, record.Executions));

        // A plain Processing write after the claim is the duplicate it always was.
        Assert.Equal(StatusWriteResult.Stale, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Processing));

        // A record that is already Processing is left exactly as it is, by a claim and by a renewal.
        await _store.TrySetAsync("t", "a", "e2", ExecutionStatus.Processing, "why");
        var before = (await _store.GetEventsAsync("t", "a")).Single(r => r.EventId == "e2");
        await _store.TryClaimAsync("t", "a", "e2", "a", Lease);
        await _store.TryClaimAsync("t", "a", "e2", "a", Lease);
        Assert.Equal(before, (await _store.GetEventsAsync("t", "a")).Single(r => r.EventId == "e2"));
    }

    [Fact]
    public async Task Leases_are_per_event()
    {
        Assert.Equal(ClaimResult.Claimed, await _store.TryClaimAsync("t", "a", "e1", "a", Lease));
        Assert.Equal(ClaimResult.Claimed, await _store.TryClaimAsync("t", "a", "e2", "b", Lease));
        Assert.Equal(ClaimResult.Claimed, await _store.TryClaimAsync("t", "other", "e1", "b", Lease));
        Assert.Equal(ClaimResult.HeldByOther, await _store.TryClaimAsync("t", "a", "e1", "b", Lease));
    }
}
