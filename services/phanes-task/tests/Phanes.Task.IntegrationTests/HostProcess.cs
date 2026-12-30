using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text.Json;

namespace IntegrationTests;

/// <summary>One event of a task as GET /tasks/{type}/{id}/status reports it.</summary>
internal sealed record EventView(string EventId, string Status, long Executions, string? Error, string? CompletionReason);

/// <summary>One partition as GET /watermark reports it.</summary>
internal sealed record WatermarkView(int Partition, long CommittedOffset, int PendingCount, int InFlightCount, bool Stuck);

/// <summary>
/// The real Phanes.Task.Host, started as a child process from its own build
/// output and driven only through what an operator has: environment
/// variables, HTTP, signals. Console output is kept for diagnosis and is never
/// asserted on.
/// </summary>
internal sealed class HostProcess : IDisposable
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private static readonly ConcurrentDictionary<int, Process> Live = new();

    private readonly Process _process;
    private readonly ConcurrentQueue<string> _output = new();
    private readonly string _workDir;

    static HostProcess()
    {
        // A test run that dies must not leave hosts consuming in the background.
        AppDomain.CurrentDomain.ProcessExit += (_, _) =>
        {
            foreach (var process in Live.Values)
            {
                try { process.Kill(entireProcessTree: true); } catch { /* already gone */ }
            }
        };
    }

    private HostProcess(string name, int port, Process process, string workDir)
    {
        Name = name;
        Port = port;
        _process = process;
        _workDir = workDir;
        Http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{port}"), Timeout = TimeSpan.FromSeconds(10) };
    }

    public string Name { get; }
    public int Port { get; }
    public HttpClient Http { get; }
    public bool HasExited => _process.HasExited;
    public int ExitCode => _process.ExitCode;
    public IEnumerable<string> Output => _output;

    /// <summary>Phanes.Task.Host.dll next to this test assembly's own output folder (same configuration and TFM).</summary>
    public static string HostAssembly
    {
        get
        {
            var mine = AppContext.BaseDirectory.TrimEnd(Path.DirectorySeparatorChar);
            var theirs = mine.Replace("Phanes.Task.IntegrationTests", "Phanes.Task.Host");
            var dll = Path.Combine(theirs, "Phanes.Task.Host.dll");
            return File.Exists(dll) ? dll : throw new FileNotFoundException($"Host build output not found at {dll}");
        }
    }

    public static HostProcess Start(string name, IReadOnlyDictionary<string, string> environment)
    {
        var port = FreePort();
        var workDir = Directory.CreateTempSubdirectory("phanes-itest-").FullName; // rolling log files land here
        var start = new ProcessStartInfo
        {
            FileName = Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") is { Length: > 0 } dotnet ? dotnet : "dotnet",
            WorkingDirectory = workDir,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        start.ArgumentList.Add(HostAssembly);
        // appsettings*.json are read from the host's own output folder.
        start.Environment["ASPNETCORE_CONTENTROOT"] = Path.GetDirectoryName(HostAssembly);
        start.Environment["ASPNETCORE_ENVIRONMENT"] = "Development";
        start.Environment["ASPNETCORE_URLS"] = $"http://127.0.0.1:{port}";
        start.Environment["Serilog__MinimumLevel"] = "Information";
        start.Environment["Serilog__MinimumLevel__Override__Microsoft.AspNetCore"] = "Warning";
        start.Environment["Serilog__MinimumLevel__Override__Serilog.AspNetCore"] = "Warning";
        foreach (var (key, value) in environment)
        {
            start.Environment[key] = value;
        }

        var process = new Process { StartInfo = start };
        var host = new HostProcess(name, port, process, workDir);
        process.OutputDataReceived += (_, e) => host.Keep(e.Data);
        process.ErrorDataReceived += (_, e) => host.Keep(e.Data);
        process.Start();
        Live[process.Id] = process;
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        return host;
    }

    private void Keep(string? line)
    {
        if (line is null)
        {
            return;
        }
        _output.Enqueue(line);
        while (_output.Count > 400)
        {
            _output.TryDequeue(out _);
        }
    }

    // ----------------------------------------------------------- lifecycle

    /// <summary>Waits until the HTTP API answers. Fails at once if the process exits first.</summary>
    public async Task WaitUntilReadyAsync(TimeSpan timeout)
    {
        var clock = Stopwatch.StartNew();
        while (clock.Elapsed < timeout)
        {
            Assert.False(_process.HasExited, $"{Name} exited with code {(_process.HasExited ? _process.ExitCode : 0)} before it was ready");
            try
            {
                using var response = await Http.GetAsync("/task-types");
                if (response.StatusCode == HttpStatusCode.OK)
                {
                    return;
                }
            }
            catch (HttpRequestException)
            {
                // not listening yet
            }
            await Task.Delay(100);
        }
        Assert.Fail($"{Name} did not become ready within {timeout.TotalSeconds:0}s");
    }

    /// <summary>SIGKILL: no shutdown code runs, nothing is committed, the group only notices by timeout.</summary>
    public void Kill()
    {
        _process.Kill(entireProcessTree: true);
        _process.WaitForExit();
        Live.TryRemove(_process.Id, out _);
    }

    /// <summary>SIGTERM: the host's normal graceful stop. Returns the exit code.</summary>
    public async Task<int> StopGracefullyAsync(TimeSpan timeout)
    {
        Assert.True(kill(_process.Id, 15) == 0, $"could not signal {Name}");
        return await WaitForExitAsync(timeout);
    }

    /// <summary>Cleanup: ask a still-running host to stop so it leaves its consumer group.</summary>
    public void RequestStop()
    {
        if (!_process.HasExited)
        {
            kill(_process.Id, 15);
        }
    }

    public async Task<int> WaitForExitAsync(TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        try
        {
            await _process.WaitForExitAsync(cts.Token);
        }
        catch (OperationCanceledException)
        {
            Assert.Fail($"{Name} did not exit within {timeout.TotalSeconds:0}s");
        }
        Live.TryRemove(_process.Id, out _);
        return _process.ExitCode;
    }

    [DllImport("libc", SetLastError = true)]
    private static extern int kill(int pid, int sig);

    // ----------------------------------------------------------------- HTTP

    public async Task SubmitAsync(string taskType, string taskId, string content = "", string? eventId = null,
        Dictionary<string, string>? context = null)
    {
        using var response = await Http.PostAsJsonAsync("/tasks/init", new { taskType, taskId, eventId, content, context });
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
    }

    public async Task KillTaskAsync(string taskType, string taskId)
    {
        using var response = await Http.PostAsync($"/tasks/{taskType}/{taskId}/kill", null);
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
    }

    public async Task<IReadOnlyList<EventView>> EventsAsync(string taskType, string taskId)
    {
        using var response = await Http.GetAsync($"/tasks/{taskType}/{taskId}/status");
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return [];
        }
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        return body.RootElement.GetProperty("events").EnumerateArray()
            .Select(e => new EventView(
                e.GetProperty("event_id").GetString()!,
                e.GetProperty("status").GetString()!,
                e.GetProperty("executions").GetInt64(),
                e.GetProperty("error").GetString(),
                e.GetProperty("completion_reason").GetString()))
            .ToList();
    }

    public async Task<IReadOnlyList<WatermarkView>> WatermarkAsync()
        => await Http.GetFromJsonAsync<List<WatermarkView>>("/watermark", Json) ?? [];

    public async Task<JsonElement> OptionsAsync()
        => await Http.GetFromJsonAsync<JsonElement>("/options");

    // ---------------------------------------------------------------- misc

    private static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    public void Dispose()
    {
        try
        {
            if (!_process.HasExited)
            {
                _process.Kill(entireProcessTree: true);
                _process.WaitForExit(5000);
            }
        }
        catch
        {
            // already gone
        }
        Live.TryRemove(_process.Id, out _);
        _process.Dispose();
        Http.Dispose();
        try { Directory.Delete(_workDir, recursive: true); } catch { /* best effort */ }
    }
}
