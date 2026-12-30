using Microsoft.Extensions.Options;
using Phanes.Task.Core.Options;
using Phanes.Task.Core.Status;
using StackExchange.Redis;

namespace IntegrationTests;

/// <summary>
/// RedisExecutionStatusStore against the real dev Redis. Every test instance
/// works under its own key prefix and deletes it afterwards.
/// </summary>
[Trait("Category", "Integration")]
public sealed class RedisExecutionStatusStoreTests : IDisposable
{
    private const int TtlSeconds = 600;

    private readonly string _prefix = $"phanes:itest:{Guid.NewGuid():N}";
    private readonly ConnectionMultiplexer _redis;
    private readonly RedisExecutionStatusStore _store;

    public RedisExecutionStatusStoreTests()
    {
        _redis = ConnectionMultiplexer.Connect(Infra.Redis);
        _store = NewStore(_redis);
    }

    public void Dispose()
    {
        foreach (var endpoint in _redis.GetEndPoints())
        {
            var keys = _redis.GetServer(endpoint).Keys(pattern: _prefix + ":*").ToArray();
            if (keys.Length > 0)
            {
                _redis.GetDatabase().KeyDelete(keys);
            }
        }
        _redis.Dispose();
    }

    private RedisExecutionStatusStore NewStore(IConnectionMultiplexer redis)
        => new(redis, Options.Create(new TaskOptions
        {
            Redis = new RedisOptions { ConnectionString = Infra.Redis, KeyPrefix = _prefix, StatusTtlSeconds = TtlSeconds },
        }));

    // ------------------------------------------------------------ CAS rules

    [RedisFact]
    public async Task Transitions_are_monotonic()
    {
        Assert.Equal(StatusWriteResult.Applied, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Submitted));
        Assert.Equal(StatusWriteResult.Applied, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Received));
        Assert.Equal(StatusWriteResult.Stale, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Submitted));
        Assert.Equal(StatusWriteResult.Applied, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Processing));
        Assert.Equal(StatusWriteResult.Stale, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Processing));

        Assert.False(await _store.IsCompletedAsync("t", "a", "e"));
        Assert.Equal(ExecutionStatus.Processing, (await _store.GetEventsAsync("t", "a")).Single().Status);
    }

    [RedisFact]
    public async Task First_terminal_status_wins_and_keeps_its_error()
    {
        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Processing);
        Assert.Equal(StatusWriteResult.Applied, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Failed, "boom"));
        Assert.Equal(StatusWriteResult.AlreadyTerminal, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Completed, null, "late"));
        Assert.Equal(StatusWriteResult.AlreadyTerminal, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Processing));

        Assert.True(await _store.IsCompletedAsync("t", "a", "e"));
        var record = (await _store.GetEventsAsync("t", "a")).Single();
        Assert.Equal(ExecutionStatus.Failed, record.Status);
        Assert.Equal("boom", record.Error);
        Assert.Null(record.CompletionReason);
    }

    [RedisFact]
    public async Task A_stale_write_changes_nothing()
    {
        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Processing, "first");
        var before = (await _store.GetEventsAsync("t", "a")).Single();

        await Task.Delay(5);
        Assert.Equal(StatusWriteResult.Stale, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Received, "second"));

        Assert.Equal(before, (await _store.GetEventsAsync("t", "a")).Single());
    }

    [RedisFact]
    public async Task Concurrent_processing_claims_have_exactly_one_winner()
    {
        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Received);

        // Two connections, as two service instances racing for the same event.
        using var other = ConnectionMultiplexer.Connect(Infra.Redis);
        var stores = new[] { _store, NewStore(other) };
        var results = await Task.WhenAll(Enumerable.Range(0, 40).Select(i =>
            stores[i % 2].TrySetAsync("t", "a", "e", ExecutionStatus.Processing)));

        Assert.Equal(1, results.Count(r => r == StatusWriteResult.Applied));
        Assert.Equal(39, results.Count(r => r == StatusWriteResult.Stale));
    }

    [RedisFact]
    public async Task Concurrent_terminal_writes_have_exactly_one_winner()
    {
        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Processing);

        using var other = ConnectionMultiplexer.Connect(Infra.Redis);
        var stores = new[] { _store, NewStore(other) };
        var terminals = new[] { ExecutionStatus.Completed, ExecutionStatus.Failed, ExecutionStatus.Killed };
        var attempts = Enumerable.Range(0, 40).Select(i => (Status: terminals[i % 3], Error: $"writer-{i}")).ToList();
        var results = await Task.WhenAll(attempts.Select((a, i) =>
            stores[i % 2].TrySetAsync("t", "a", "e", a.Status, a.Error)));

        var winner = Assert.Single(Enumerable.Range(0, 40).Where(i => results[i] == StatusWriteResult.Applied));
        Assert.Equal(39, results.Count(r => r == StatusWriteResult.AlreadyTerminal));

        var record = (await _store.GetEventsAsync("t", "a")).Single();
        Assert.Equal(attempts[winner].Status, record.Status);
        Assert.Equal(attempts[winner].Error, record.Error);
    }

    // ------------------------------------------------------ execution count

    [RedisFact]
    public async Task Executions_are_counted_atomically_across_connections_and_survive_the_status_cas()
    {
        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Processing);

        // Two instances that both ran the event to the end (a duplicate execution).
        using var other = ConnectionMultiplexer.Connect(Infra.Redis);
        var stores = new[] { _store, NewStore(other) };
        var counts = await Task.WhenAll(Enumerable.Range(0, 40).Select(i => stores[i % 2].RecordExecutionAsync("t", "a", "e")));
        Assert.Equal(Enumerable.Range(1, 40).Select(i => (long)i), counts.Order());

        Assert.Equal(StatusWriteResult.Applied, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Completed, null, "first"));
        Assert.Equal(StatusWriteResult.AlreadyTerminal, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Completed, null, "second"));

        var record = (await _store.GetEventsAsync("t", "a")).Single();
        Assert.Equal(40, record.Executions);          // the terminal write did not reset it
        Assert.Equal(ExecutionStatus.Completed, record.Status);
        Assert.Equal("first", record.CompletionReason);
        Assert.Equal(41, await _store.RecordExecutionAsync("t", "a", "e")); // and still counts after terminal
    }

    [RedisFact]
    public async Task Counting_an_execution_keeps_the_status_and_renews_the_expiry()
    {
        var db = _redis.GetDatabase();
        var key = $"{_prefix}:t:a:ev:e";
        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Processing, "why");
        await db.KeyExpireAsync(key, TimeSpan.FromSeconds(30));

        await _store.RecordExecutionAsync("t", "a", "e");

        var record = (await _store.GetEventsAsync("t", "a")).Single();
        Assert.Equal((ExecutionStatus.Processing, "why", 1L), (record.Status, record.Error, record.Executions));
        Assert.False(await _store.IsCompletedAsync("t", "a", "e"));
        Assert.InRange((await db.KeyTimeToLiveAsync(key))!.Value,
            TimeSpan.FromSeconds(TtlSeconds - 60), TimeSpan.FromSeconds(TtlSeconds));
    }

    // ------------------------------------------------------- claim and lease

    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);
    private string LeaseKey(string eventId = "e") => $"{_prefix}:t:a:lease:{eventId}";

    [RedisFact]
    public async Task Claim_has_three_outcomes_decided_in_one_step()
    {
        Assert.Equal(ClaimResult.Claimed, await _store.TryClaimAsync("t", "a", "e", "instance-a", Lease));
        Assert.Equal(ExecutionStatus.Processing, (await _store.GetEventsAsync("t", "a")).Single().Status);

        Assert.Equal(ClaimResult.HeldByOther, await _store.TryClaimAsync("t", "a", "e", "instance-b", Lease));
        Assert.Equal(ClaimResult.Claimed, await _store.TryClaimAsync("t", "a", "e", "instance-a", Lease)); // holder renews

        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Completed);
        Assert.Equal(ClaimResult.AlreadyTerminal, await _store.TryClaimAsync("t", "a", "e", "instance-a", Lease));
        Assert.Equal(ClaimResult.AlreadyTerminal, await _store.TryClaimAsync("t", "a", "e", "instance-b", Lease));
    }

    [RedisFact]
    public async Task Concurrent_claims_by_different_instances_have_exactly_one_winner()
    {
        using var second = ConnectionMultiplexer.Connect(Infra.Redis);
        var stores = new[] { _store, NewStore(second) };

        var results = await Task.WhenAll(Enumerable.Range(0, 40).Select(i =>
            stores[i % 2].TryClaimAsync("t", "a", "e", $"instance-{i}", Lease)));

        Assert.Equal(1, results.Count(r => r == ClaimResult.Claimed));
        Assert.Equal(39, results.Count(r => r == ClaimResult.HeldByOther));
    }

    [RedisFact]
    public async Task The_lease_expires_in_redis_when_nobody_renews_it()
    {
        var lease = TimeSpan.FromMilliseconds(400);
        await _store.TryClaimAsync("t", "a", "e", "instance-a", lease);
        Assert.Equal("instance-a", (string?)await _redis.GetDatabase().StringGetAsync(LeaseKey()));
        Assert.InRange((await _redis.GetDatabase().KeyTimeToLiveAsync(LeaseKey()))!.Value.TotalMilliseconds, 1, 400);
        Assert.Equal(ClaimResult.HeldByOther, await _store.TryClaimAsync("t", "a", "e", "instance-b", lease));

        await Task.Delay(lease + TimeSpan.FromMilliseconds(200)); // the owner is gone: no renewal

        Assert.Equal(ClaimResult.Claimed, await _store.TryClaimAsync("t", "a", "e", "instance-b", lease));
        Assert.Equal(ClaimResult.HeldByOther, await _store.TryClaimAsync("t", "a", "e", "instance-a", lease));
    }

    [RedisFact]
    public async Task Renewing_keeps_the_lease_past_its_original_expiry()
    {
        var lease = TimeSpan.FromMilliseconds(600);
        await _store.TryClaimAsync("t", "a", "e", "instance-a", lease);
        for (var i = 0; i < 6; i++) // 1.2 s in all, two lease periods
        {
            await Task.Delay(200);
            Assert.Equal(ClaimResult.Claimed, await _store.TryClaimAsync("t", "a", "e", "instance-a", lease));
            Assert.Equal(ClaimResult.HeldByOther, await _store.TryClaimAsync("t", "a", "e", "instance-b", lease));
        }
    }

    [RedisFact]
    public async Task Release_removes_only_the_holders_own_lease_and_leaves_the_status()
    {
        await _store.TryClaimAsync("t", "a", "e", "instance-a", Lease);

        await _store.ReleaseClaimAsync("t", "a", "e", "instance-b");
        Assert.True(await _redis.GetDatabase().KeyExistsAsync(LeaseKey()));

        await _store.ReleaseClaimAsync("t", "a", "e", "instance-a");
        Assert.False(await _redis.GetDatabase().KeyExistsAsync(LeaseKey()));
        Assert.Equal(ExecutionStatus.Processing, (await _store.GetEventsAsync("t", "a")).Single().Status);
        Assert.Equal(ClaimResult.Claimed, await _store.TryClaimAsync("t", "a", "e", "instance-b", Lease));
    }

    [RedisFact]
    public async Task A_terminal_write_removes_the_lease_and_other_writes_do_not()
    {
        await _store.TryClaimAsync("t", "a", "e", "instance-a", Lease);
        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Processing); // stale
        await _store.RecordExecutionAsync("t", "a", "e");
        Assert.True(await _redis.GetDatabase().KeyExistsAsync(LeaseKey()));

        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Failed, "boom");
        Assert.False(await _redis.GetDatabase().KeyExistsAsync(LeaseKey()));
    }

    [RedisFact]
    public async Task Claim_keeps_what_the_record_already_holds()
    {
        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Received);
        await _store.RecordExecutionAsync("t", "a", "e");
        await _store.TrySetAsync("t", "a", "e2", ExecutionStatus.Processing, "why");
        var before = (await _store.GetEventsAsync("t", "a")).Single(r => r.EventId == "e2");

        await _store.TryClaimAsync("t", "a", "e", "instance-a", Lease);
        await _store.TryClaimAsync("t", "a", "e2", "instance-a", Lease);
        await _store.TryClaimAsync("t", "a", "e2", "instance-a", Lease); // a renewal

        var records = await _store.GetEventsAsync("t", "a");
        var record = records.Single(r => r.EventId == "e");
        Assert.Equal((ExecutionStatus.Processing, 1L), (record.Status, record.Executions)); // raised, count kept
        Assert.Equal(before, records.Single(r => r.EventId == "e2"));                       // already Processing: untouched
        var ttl = await _redis.GetDatabase().KeyTimeToLiveAsync($"{_prefix}:t:a:ev:e");
        Assert.InRange(ttl!.Value.TotalSeconds, TtlSeconds - 30, TtlSeconds);
    }

    [RedisFact]
    public async Task Lease_expiry_agrees_with_the_in_memory_store()
    {
        var memory = new InMemoryExecutionStatusStore();
        var lease = TimeSpan.FromMilliseconds(400);
        IExecutionStatusStore[] both = [memory, _store];

        foreach (var store in both)
        {
            Assert.Equal(ClaimResult.Claimed, await store.TryClaimAsync("t", "a", "e", "instance-a", lease));
            Assert.Equal(ClaimResult.HeldByOther, await store.TryClaimAsync("t", "a", "e", "instance-b", lease));
        }
        await Task.Delay(lease + TimeSpan.FromMilliseconds(200));
        foreach (var store in both)
        {
            Assert.Equal(ClaimResult.Claimed, await store.TryClaimAsync("t", "a", "e", "instance-b", lease));
            Assert.Equal(ClaimResult.HeldByOther, await store.TryClaimAsync("t", "a", "e", "instance-a", lease));
        }
    }

    // ------------------------------------------------- parity with the fake

    /// <summary>
    /// The unit tests run everything against InMemoryExecutionStatusStore, so
    /// they are only as good as its agreement with this store.
    /// </summary>
    [RedisFact]
    public async Task Agrees_with_the_in_memory_store_over_random_write_sequences()
    {
        var statuses = Enum.GetValues<ExecutionStatus>().Where(s => s != ExecutionStatus.Unknown).ToArray();
        var random = new Random(20261228);
        var memory = new InMemoryExecutionStatusStore();

        for (var i = 0; i < 400; i++)
        {
            var taskId = $"task-{random.Next(3)}";
            var eventId = $"ev-{random.Next(4)}";
            var status = statuses[random.Next(statuses.Length)];
            var error = random.Next(2) == 0 ? null : $"err-{i}";
            var reason = random.Next(2) == 0 ? null : $"why-{i}";

            var expected = await memory.TrySetAsync("t", taskId, eventId, status, error, reason);
            var actual = await _store.TrySetAsync("t", taskId, eventId, status, error, reason);
            Assert.True(expected == actual, $"op {i}: {taskId}/{eventId} → {status}: memory={expected} redis={actual}");

            if (random.Next(4) == 0)
            {
                Assert.Equal(
                    await memory.RecordExecutionAsync("t", taskId, eventId),
                    await _store.RecordExecutionAsync("t", taskId, eventId));
            }

            // Claims and releases by two instances, interleaved with the plain
            // writes. The lease is long: expiry has its own test below.
            var owner = random.Next(2) == 0 ? "instance-a" : "instance-b";
            switch (random.Next(6))
            {
                case 0 or 1:
                    var expectedClaim = await memory.TryClaimAsync("t", taskId, eventId, owner, TimeSpan.FromMinutes(10));
                    var actualClaim = await _store.TryClaimAsync("t", taskId, eventId, owner, TimeSpan.FromMinutes(10));
                    Assert.True(expectedClaim == actualClaim, $"op {i}: {taskId}/{eventId} claim by {owner}: memory={expectedClaim} redis={actualClaim}");
                    break;
                case 2:
                    await memory.ReleaseClaimAsync("t", taskId, eventId, owner);
                    await _store.ReleaseClaimAsync("t", taskId, eventId, owner);
                    break;
            }
        }

        for (var t = 0; t < 3; t++)
        {
            var taskId = $"task-{t}";
            Assert.Equal(Shape(await memory.GetEventsAsync("t", taskId)), Shape(await _store.GetEventsAsync("t", taskId)));
            for (var e = 0; e < 4; e++)
            {
                Assert.Equal(
                    await memory.IsCompletedAsync("t", taskId, $"ev-{e}"),
                    await _store.IsCompletedAsync("t", taskId, $"ev-{e}"));
            }
        }

        static List<(string, ExecutionStatus, string?, string?, long)> Shape(IReadOnlyList<EventStatusRecord> records)
            => records.OrderBy(r => r.EventId, StringComparer.Ordinal)
                .Select(r => (r.EventId, r.Status, r.Error, r.CompletionReason, r.Executions)).ToList();
    }

    // --------------------------------------------------- kill marker, reads

    [RedisFact]
    public async Task Kill_markers_are_per_task_and_independent_of_event_status()
    {
        Assert.Equal(StatusWriteResult.Applied, await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Killed));
        Assert.False(await _store.IsKilledAsync("t", "a"));

        await _store.MarkKilledAsync("t", "a");
        Assert.True(await _store.IsKilledAsync("t", "a"));
        Assert.False(await _store.IsKilledAsync("t", "b"));
        Assert.False(await _store.IsKilledAsync("other", "a"));
    }

    [RedisFact]
    public async Task Unknown_events_and_tasks_read_as_absent()
    {
        Assert.False(await _store.IsCompletedAsync("t", "nobody", "nothing"));
        Assert.Empty(await _store.GetEventsAsync("t", "nobody"));
        Assert.False(await _store.IsKilledAsync("t", "nobody"));
    }

    [RedisFact]
    public async Task Events_are_listed_per_task_in_update_order_with_their_details()
    {
        await _store.TrySetAsync("t", "a", "e1", ExecutionStatus.Completed, null, "done-early");
        await Task.Delay(5);
        await _store.TrySetAsync("t", "a", "e2", ExecutionStatus.Failed, "boom");
        await Task.Delay(5);
        await _store.TrySetAsync("t", "a", "e3", ExecutionStatus.Received);
        await _store.TrySetAsync("t", "b", "e9", ExecutionStatus.Completed);

        var events = await _store.GetEventsAsync("t", "a");

        Assert.Equal(new[] { "e1", "e2", "e3" }, events.Select(e => e.EventId));
        Assert.Equal("done-early", events[0].CompletionReason);
        Assert.Null(events[0].Error);
        Assert.Equal("boom", events[1].Error);
        Assert.Equal(ExecutionStatus.Received, events[2].Status);
        Assert.InRange(events[2].UpdatedAt, DateTimeOffset.UtcNow.AddMinutes(-1), DateTimeOffset.UtcNow.AddMinutes(1));
    }

    // ------------------------------------------------- durability, key layout

    [RedisFact]
    public async Task State_is_visible_to_a_store_on_a_new_connection()
    {
        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Completed, null, "ok");
        await _store.MarkKilledAsync("t", "a");

        // What a restarted (or second) service instance sees.
        using var other = ConnectionMultiplexer.Connect(Infra.Redis);
        var restarted = NewStore(other);

        Assert.True(await restarted.IsCompletedAsync("t", "a", "e"));
        Assert.True(await restarted.IsKilledAsync("t", "a"));
        Assert.Equal(StatusWriteResult.AlreadyTerminal, await restarted.TrySetAsync("t", "a", "e", ExecutionStatus.Processing));
        Assert.Equal("ok", (await restarted.GetEventsAsync("t", "a")).Single().CompletionReason);
    }

    [RedisFact]
    public async Task Every_key_is_under_the_prefix_and_expires()
    {
        await _store.TryClaimAsync("phanes.echo", "task-1", "ev-1", "instance-a", TimeSpan.FromSeconds(TtlSeconds));
        await _store.MarkKilledAsync("phanes.echo", "task-1");

        var db = _redis.GetDatabase();
        var expected = new[]
        {
            $"{_prefix}:phanes.echo:task-1:ev:ev-1",
            $"{_prefix}:phanes.echo:task-1:events",
            $"{_prefix}:phanes.echo:task-1:killed",
            $"{_prefix}:phanes.echo:task-1:lease:ev-1",
        };
        var actual = _redis.GetEndPoints()
            .SelectMany(e => _redis.GetServer(e).Keys(pattern: _prefix + ":*"))
            .Select(k => k.ToString())
            .OrderBy(k => k, StringComparer.Ordinal);
        Assert.Equal(expected, actual);

        foreach (var key in expected)
        {
            var ttl = await db.KeyTimeToLiveAsync(key);
            Assert.NotNull(ttl);
            Assert.InRange(ttl.Value, TimeSpan.FromSeconds(TtlSeconds - 60), TimeSpan.FromSeconds(TtlSeconds));
        }
    }

    [RedisFact]
    public async Task A_later_write_renews_the_expiry()
    {
        var db = _redis.GetDatabase();
        var key = $"{_prefix}:t:a:ev:e";

        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Received);
        await db.KeyExpireAsync(key, TimeSpan.FromSeconds(30));

        await _store.TrySetAsync("t", "a", "e", ExecutionStatus.Completed);

        Assert.InRange((await db.KeyTimeToLiveAsync(key))!.Value,
            TimeSpan.FromSeconds(TtlSeconds - 60), TimeSpan.FromSeconds(TtlSeconds));
    }
}
