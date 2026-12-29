using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Phanes.Task.Core.Options;
using StackExchange.Redis;

namespace Phanes.Task.Core.Status;

using System.Threading.Tasks;

/// <summary>
/// Builds the status store at startup, and fails there — never at the first
/// event — when Redis is not configured or does not answer.
/// </summary>
public static class StatusStoreFactory
{
    public const string ConnectionStringSetting = "PhanesTask:Redis:ConnectionString";
    public const string InMemorySwitchSetting = "PhanesTask:Redis:UseInMemoryStoreForTests";

    public static IExecutionStatusStore Create(IOptions<TaskOptions> options, ILogger logger)
    {
        var redis = options.Value.Redis;

        if (redis.UseInMemoryStoreForTests)
        {
            logger.LogWarning(
                "{Switch} is set — using the IN-MEMORY status store. Not durable, not shared between instances; for unit tests only.",
                InMemorySwitchSetting);
            return new InMemoryExecutionStatusStore();
        }

        if (string.IsNullOrWhiteSpace(redis.ConnectionString))
        {
            throw new InvalidOperationException(
                $"{ConnectionStringSetting} is empty. Redis is required (replay guard, kill and status all live there); " +
                "set it through the environment variable PhanesTask__Redis__ConnectionString.");
        }

        ConfigurationOptions config;
        try
        {
            config = ConfigurationOptions.Parse(redis.ConnectionString);
        }
        catch (Exception ex)
        {
            throw new InvalidOperationException($"{ConnectionStringSetting} is not a valid Redis connection string.", ex);
        }

        // Whatever the connection string says, an unreachable Redis must stop
        // startup instead of connecting "later" in the background. (After a
        // successful start the client still reconnects on its own.)
        config.AbortOnConnectFail = true;
        // Endpoints only — the connection string itself can carry a password.
        var endpoints = string.Join(",", config.EndPoints.Select(e => EndPointCollection.ToString(e)));

        try
        {
            var connection = ConnectionMultiplexer.Connect(config);
            logger.LogInformation("Status store connected. redis={Endpoints} prefix={Prefix}", endpoints, redis.KeyPrefix);
            return new RedisExecutionStatusStore(connection, options);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            throw new InvalidOperationException(
                $"Redis is not reachable at startup ({ConnectionStringSetting} → {endpoints}). " +
                "Redis is required; the service does not start without it.", ex);
        }
    }
}
