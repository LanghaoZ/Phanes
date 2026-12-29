using System.Net;
using System.Net.Sockets;

namespace IntegrationTests;

/// <summary>
/// A TCP relay in front of the shared dev Redis that a test can cut. Only the
/// host pointed at the relay loses Redis; the shared container is untouched.
/// </summary>
internal sealed class TcpRelay : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly string _targetHost;
    private readonly int _targetPort;
    private readonly List<TcpClient> _sockets = [];
    private readonly CancellationTokenSource _stop = new();
    private bool _cut;

    public TcpRelay(string target)
    {
        var parts = target.Split(',')[0].Split(':');
        (_targetHost, _targetPort) = (parts[0], int.Parse(parts[1]));
        _listener.Start();
        Endpoint = $"127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";
        _ = AcceptAsync();
    }

    public string Endpoint { get; }

    /// <summary>Drop every connection and refuse new ones: the target is "down" from here on.</summary>
    public void Cut()
    {
        lock (_sockets)
        {
            _cut = true;
            _listener.Stop();
            _sockets.ForEach(s => s.Close());
            _sockets.Clear();
        }
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (!_stop.IsCancellationRequested)
            {
                var client = await _listener.AcceptTcpClientAsync(_stop.Token);
                var upstream = new TcpClient();
                await upstream.ConnectAsync(_targetHost, _targetPort);
                lock (_sockets)
                {
                    if (_cut)
                    {
                        client.Close();
                        upstream.Close();
                        return;
                    }
                    _sockets.Add(client);
                    _sockets.Add(upstream);
                }
                _ = PumpAsync(client, upstream);
                _ = PumpAsync(upstream, client);
            }
        }
        catch (Exception) when (_cut || _stop.IsCancellationRequested)
        {
            // listener stopped
        }
    }

    private static async Task PumpAsync(TcpClient from, TcpClient to)
    {
        try
        {
            await from.GetStream().CopyToAsync(to.GetStream());
        }
        catch
        {
            // either side closed
        }
        finally
        {
            from.Close();
            to.Close();
        }
    }

    public void Dispose()
    {
        _stop.Cancel();
        Cut();
    }
}
