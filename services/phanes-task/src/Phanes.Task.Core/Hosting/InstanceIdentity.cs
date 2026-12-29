namespace Phanes.Task.Core.Hosting;

using System.Threading.Tasks;

/// <summary>
/// This process's id: the owner name on every lease it takes. Random per
/// process, so a restarted instance is a different owner and waits out the
/// lease its previous life left behind like anybody else would.
/// </summary>
public sealed record InstanceIdentity(string Id)
{
    public static InstanceIdentity Create()
        => new($"{Environment.MachineName}-{Environment.ProcessId}-{Guid.NewGuid():N}");
}
