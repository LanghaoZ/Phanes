using System.Security.Cryptography;
using System.Text;

namespace Phanes.Task.Core.Actor;

using System.Threading.Tasks;

/// <summary>
/// Event id for a follow-up the task did not name: a pure function of the
/// source event and the follow-up's position in the result.
///
/// Executing the same source event again therefore emits the same ids, and
/// the replay guard and duplicate check drop the second copies. With random
/// ids both copies pass every check and the chain forks.
///
/// The source's task type and task id are part of the input: event ids are
/// only unique per task, and two different tasks that happen to use the same
/// source event id must not produce the same child id for a shared target.
/// The result is a fixed 32 hex characters, so ids do not grow along a chain.
/// </summary>
public static class FollowUpId
{
    public static string Derive(TaskEvent source, int position)
    {
        var input = new StringBuilder();
        foreach (var part in new[] { source.TaskType, source.TaskId, source.EventId })
        {
            input.Append(part.Length).Append(':').Append(part).Append('|'); // length-prefixed: no ambiguity between parts
        }
        input.Append(position);
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(input.ToString()));
        return Convert.ToHexStringLower(hash.AsSpan(0, 16));
    }
}
