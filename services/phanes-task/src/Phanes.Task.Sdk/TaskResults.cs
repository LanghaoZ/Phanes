using Phanes.Task.Contracts;

namespace Phanes.Task.Sdk;

using System.Threading.Tasks;

/// <summary>Convenience constructors for TaskResult.</summary>
public static class TaskResults
{
    public static TaskResult Ok(TaskExecution execution, string? completionReason = null)
        => new()
        {
            TaskId = execution.TaskId,
            EventId = execution.EventId,
            Ok = true,
            Status = "completed",
            CompletionReason = completionReason ?? string.Empty,
        };

    public static TaskResult Fail(TaskExecution execution, string errorMessage)
        => new()
        {
            TaskId = execution.TaskId,
            EventId = execution.EventId,
            Ok = false,
            Status = "failed",
            ErrorMessage = errorMessage,
        };

    // Follow-up event ids. Leave eventId null (the default) and the framework
    // derives the id from the source event and the follow-up's position in
    // NextEvents. The id is then the SAME every time the source event is
    // executed, so a repeated execution (at-least-once delivery) re-emits the
    // same follow-ups and the copies are dropped as replays. A random id here
    // would make every repeat fork the chain. Name an id yourself only if it
    // is equally stable across repeats.

    /// <summary>Follow-up for the SAME task (self-chain): keeps task_type/task_id.</summary>
    public static NextEvent Continue(TaskExecution execution, string content, TimeSpan? delay = null, string? eventId = null)
        => new()
        {
            TaskType = execution.TaskType,
            TaskId = execution.TaskId,
            EventId = eventId ?? string.Empty,
            Content = content,
            DelayMs = (long)(delay?.TotalMilliseconds ?? 0),
        };

    /// <summary>Follow-up that spawns/addresses another task.</summary>
    public static NextEvent Spawn(string taskType, string taskId, string content, TimeSpan? delay = null, string? eventId = null)
        => new()
        {
            TaskType = taskType,
            TaskId = taskId,
            EventId = eventId ?? string.Empty,
            Content = content,
            DelayMs = (long)(delay?.TotalMilliseconds ?? 0),
        };
}
