using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Maguire.Abstractions.Ports;

namespace Maguire.JsSandbox.Node;

internal sealed record JsEvaluateFrameRequest(
    [property: JsonPropertyName("version")] int Version,
    [property: JsonPropertyName("requestId")] string RequestId,
    [property: JsonPropertyName("type")] string Type,
    [property: JsonPropertyName("bundleId")] string BundleId,
    [property: JsonPropertyName("rootDir")] string RootDir,
    [property: JsonPropertyName("entryPath")] string EntryPath,
    [property: JsonPropertyName("exportName")] string ExportName,
    [property: JsonPropertyName("format")] string Format,
    [property: JsonPropertyName("input")] JsonElement Input);

/// <summary>
/// Single-invocation isolated Node.js child process executor (<c>ADR-0018</c>).
/// Scrubs inherited host environment variables, enforces V8 heap cap + Node <c>--permission</c> read allowlist,
/// and kills the entire process tree on timeout, cancellation, or completion.
/// </summary>
internal sealed class NodeProcessWorker
{
    private readonly NodeJsSandboxOptions _options;
    private readonly string _runnerScriptPath;
    private readonly string _runnerDir;

    public NodeProcessWorker(NodeJsSandboxOptions options, string runnerScriptPath)
    {
        _options = options;
        _runnerScriptPath = Path.GetFullPath(runnerScriptPath);
        _runnerDir = Path.GetDirectoryName(_runnerScriptPath)
            ?? throw new InvalidOperationException($"Cannot determine directory for runner script '{_runnerScriptPath}'.");
    }

    public async ValueTask<JsExecutionResult> ExecuteSingleCallAsync(
        JsBundleDescriptor bundle,
        Guid invocationId,
        JsonElement input,
        CancellationToken ct,
        ExitConfirmation? exitConfirmation = null)
    {
        int effectiveTimeoutMs = Math.Clamp(
            bundle.TimeoutMs > 0 ? bundle.TimeoutMs : _options.MaxTimeoutMs,
            50,
            _options.MaxTimeoutMs);
        int effectiveMemoryMb = Math.Clamp(
            bundle.MemoryLimitMb > 0 ? bundle.MemoryLimitMb : _options.MaxMemoryMb,
            32,
            _options.MaxMemoryMb);

        string bundleRoot = ResolveCanonicalPath(bundle.RootDirectory);
        string entryPath = ResolveCanonicalPath(bundle.EntryPath);
        string rootPrefix = bundleRoot.EndsWith(Path.DirectorySeparatorChar)
            ? bundleRoot
            : bundleRoot + Path.DirectorySeparatorChar;
        if (!entryPath.StartsWith(rootPrefix, StringComparison.Ordinal))
        {
            throw new JsSandboxException(
                JsSandboxErrorKind.BundleError,
                $"JS bundle entry '{bundle.EntryPath}' resolves outside canonical root '{bundle.RootDirectory}'.");
        }

        string canonicalRunnerDir = ResolveCanonicalPath(_runnerDir);
        string canonicalRunnerScript = ResolveCanonicalPath(_runnerScriptPath);

        ProcessStartInfo psi = new()
        {
            FileName = _options.NodeExecutable,
            WorkingDirectory = bundleRoot,
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
        };

        // Scrub all inherited Host secrets, DB connection strings, API keys, and master keys.
        psi.Environment.Clear();
        psi.Environment["TZ"] = "UTC";
        psi.Environment["NODE_NO_WARNINGS"] = "1";
        psi.Environment["MAGUIRE_JS_MAX_FRAME_BYTES"] = _options.MaxFrameBytes.ToString(CultureInfo.InvariantCulture);

        psi.ArgumentList.Add($"--max-old-space-size={effectiveMemoryMb}");
        if (_options.EnablePermissionFlag)
        {
            psi.ArgumentList.Add("--permission");
            psi.ArgumentList.Add($"--allow-fs-read={canonicalRunnerDir}");
            psi.ArgumentList.Add($"--allow-fs-read={bundleRoot}");
        }

        psi.ArgumentList.Add(canonicalRunnerScript);

        ct.ThrowIfCancellationRequested();

        long startTicks = Stopwatch.GetTimestamp();
        Process process = new() { StartInfo = psi };
        bool processStarted = false;
        bool exitConfirmed = true;
        try
        {
            if (!process.Start())
            {
                throw new JsSandboxException(
                    JsSandboxErrorKind.Unavailable,
                    $"Failed to start Node.js executable '{_options.NodeExecutable}'.");
            }

            processStarted = true;
            exitConfirmed = false;
            if (exitConfirmation is not null)
            {
                exitConfirmation.Confirmed = false;
            }
        }
        catch (Exception ex) when (ex is not JsSandboxException)
        {
            process.Dispose();
            throw new JsSandboxException(
                JsSandboxErrorKind.Unavailable,
                $"Unable to launch Node.js executable '{_options.NodeExecutable}': {ex.Message}",
                ex);
        }

        StringBuilder stderrBuffer = new();
        object stderrLock = new();
        Task stderrPump = PumpStderrAsync(process.StandardError, stderrBuffer, stderrLock, _options.MaxStderrChars);

        using CancellationTokenSource timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(effectiveTimeoutMs);

        string requestId = invocationId.ToString("N", CultureInfo.InvariantCulture);
        JsEvaluateFrameRequest request = new(
            Version: 1,
            RequestId: requestId,
            Type: "evaluate",
            BundleId: bundle.BundleId,
            RootDir: bundleRoot,
            EntryPath: entryPath,
            ExportName: bundle.ExportName,
            Format: bundle.Format,
            Input: input);

        JsonDocument? responseDoc = null;
        bool exitedWithinGrace = false;
        int capturedExitCode = -1;
        try
        {
            await JsFrameCodec.WriteJsonFrameAsync(
                process.StandardInput.BaseStream,
                request,
                _options.MaxFrameBytes,
                timeoutCts.Token).ConfigureAwait(false);
            process.StandardInput.Close();

            responseDoc = await JsFrameCodec.ReadJsonFrameAsync(
                process.StandardOutput.BaseStream,
                _options.MaxFrameBytes,
                timeoutCts.Token).ConfigureAwait(false);

            // Allow normal scripts to exit cleanly, but kill lingering timers/handles promptly once a frame arrives.
            using CancellationTokenSource exitGraceCts = CancellationTokenSource.CreateLinkedTokenSource(timeoutCts.Token);
            exitGraceCts.CancelAfter(100);
            try
            {
                await process.WaitForExitAsync(exitGraceCts.Token).ConfigureAwait(false);
                exitedWithinGrace = true;
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                // Kill lingering setInterval/open handle immediately in finally.
            }

            exitConfirmed = KillAndConfirmExit(process);
            if (!exitConfirmed)
            {
                throw new JsSandboxException(
                    JsSandboxErrorKind.ProcessCrashed,
                    $"JS bundle '{bundle.BundleId}' child process did not confirm exit after termination.");
            }

            capturedExitCode = SafeExitCode(process);
            await WaitStderrGracefullyAsync(stderrPump).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            exitConfirmed = KillAndConfirmExit(process);
            await WaitStderrGracefullyAsync(stderrPump).ConfigureAwait(false);
            throw new JsSandboxException(
                JsSandboxErrorKind.Timeout,
                $"JS bundle '{bundle.BundleId}' timed out after {effectiveTimeoutMs} ms.");
        }
        catch (OperationCanceledException)
        {
            exitConfirmed = KillAndConfirmExit(process);
            await WaitStderrGracefullyAsync(stderrPump).ConfigureAwait(false);
            throw;
        }
        catch (Exception ex) when (ex is EndOfStreamException or InvalidDataException or IOException)
        {
            exitConfirmed = KillAndConfirmExit(process);
            await WaitStderrGracefullyAsync(stderrPump).ConfigureAwait(false);
            string stderr = ReadStderr(stderrBuffer, stderrLock);
            throw ClassifyCrash(ex, stderr, bundle.BundleId);
        }
        finally
        {
            if (processStarted && !exitConfirmed)
            {
                exitConfirmed = KillAndConfirmExit(process);
            }

            if (exitConfirmed)
            {
                if (exitConfirmation is not null)
                {
                    exitConfirmation.Confirmed = true;
                }

                process.Dispose();
            }
            else if (exitConfirmation is not null)
            {
                // Hand ownership to lease reaper so the pool slot stays reserved until the OS process actually exits.
                exitConfirmation.Confirmed = false;
                exitConfirmation.PendingReapProcess = process;
            }
            else
            {
                process.Dispose();
            }
        }

        if (responseDoc is null)
        {
            string stderr = ReadStderr(stderrBuffer, stderrLock);
            throw ClassifyCrash(
                new EndOfStreamException($"Node process exited with code {capturedExitCode} without returning a frame."),
                stderr,
                bundle.BundleId);
        }

        if (exitedWithinGrace && capturedExitCode != 0)
        {
            responseDoc.Dispose();
            string stderr = ReadStderr(stderrBuffer, stderrLock);
            throw ClassifyCrash(
                new EndOfStreamException($"Node process exited with non-zero code {capturedExitCode}."),
                stderr,
                bundle.BundleId);
        }

        using (responseDoc)
        {
            JsonElement root = responseDoc.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
            {
                throw new JsSandboxException(JsSandboxErrorKind.InvalidOutput, "JS runner returned a non-object frame.");
            }

            if (!root.TryGetProperty("version", out JsonElement verProp) ||
                verProp.ValueKind != JsonValueKind.Number ||
                !verProp.TryGetInt32(out int protocolVersion) ||
                protocolVersion != 1)
            {
                throw new JsSandboxException(JsSandboxErrorKind.ProcessCrashed, "JS runner returned missing or unsupported protocol version.");
            }

            if (!root.TryGetProperty("requestId", out JsonElement respReqId) ||
                respReqId.ValueKind != JsonValueKind.String ||
                !string.Equals(respReqId.GetString(), requestId, StringComparison.Ordinal))
            {
                throw new JsSandboxException(JsSandboxErrorKind.ProcessCrashed, "JS runner returned missing or mismatched requestId.");
            }

            bool ok = root.TryGetProperty("ok", out JsonElement okProp) && okProp.ValueKind == JsonValueKind.True;
            if (!ok)
            {
                string kindText = root.TryGetProperty("errorKind", out JsonElement ek) && ek.ValueKind == JsonValueKind.String
                    ? ek.GetString() ?? "invalid_output"
                    : "invalid_output";
                string errText = root.TryGetProperty("error", out JsonElement em) && em.ValueKind == JsonValueKind.String
                    ? em.GetString() ?? "Unknown JS execution error."
                    : "Unknown JS execution error.";

                throw new JsSandboxException(MapErrorKind(kindText), errText);
            }

            if (!root.TryGetProperty("result", out JsonElement resultProp))
            {
                throw new JsSandboxException(JsSandboxErrorKind.InvalidOutput, "JS runner response omitted 'result'.");
            }

            long elapsedUs = (long)Math.Round(Stopwatch.GetElapsedTime(startTicks).TotalMicroseconds);
            return new JsExecutionResult(resultProp.Clone(), elapsedUs, WorkerRecycled: true);
        }
    }

    private static JsSandboxException ClassifyCrash(Exception ex, string stderr, string bundleId)
    {
        if (stderr.Contains("heap out of memory", StringComparison.OrdinalIgnoreCase) ||
            stderr.Contains("Allocation failed", StringComparison.OrdinalIgnoreCase))
        {
            return new JsSandboxException(
                JsSandboxErrorKind.MemoryLimit,
                $"JS bundle '{bundleId}' exceeded memory limit. {Truncate(stderr, 256)}",
                ex);
        }

        if (stderr.Contains("ERR_ACCESS_DENIED", StringComparison.OrdinalIgnoreCase))
        {
            return new JsSandboxException(
                JsSandboxErrorKind.PermissionDenied,
                $"JS bundle '{bundleId}' violated Node permission policy. {Truncate(stderr, 256)}",
                ex);
        }

        string detail = string.IsNullOrWhiteSpace(stderr) ? ex.Message : $"{ex.Message} | stderr: {Truncate(stderr, 256)}";
        return new JsSandboxException(
            JsSandboxErrorKind.ProcessCrashed,
            $"JS bundle '{bundleId}' process failed: {detail}",
            ex);
    }

    private static JsSandboxErrorKind MapErrorKind(string value) => value switch
    {
        "permission_denied" => JsSandboxErrorKind.PermissionDenied,
        "bundle_error" => JsSandboxErrorKind.BundleError,
        "timeout" => JsSandboxErrorKind.Timeout,
        "memory_limit" => JsSandboxErrorKind.MemoryLimit,
        _ => JsSandboxErrorKind.InvalidOutput,
    };

    private static async Task PumpStderrAsync(StreamReader reader, StringBuilder buffer, object gate, int maxChars)
    {
        char[] chunk = new char[512];
        try
        {
            while (true)
            {
                int read = await reader.ReadAsync(chunk, CancellationToken.None).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                lock (gate)
                {
                    int remaining = maxChars - buffer.Length;
                    if (remaining > 0)
                    {
                        buffer.Append(chunk, 0, Math.Min(remaining, read));
                    }
                }
            }
        }
        catch
        {
            // Swallow reader disposal races during process kill.
        }
    }

    private static async Task WaitStderrGracefullyAsync(Task pump)
    {
        try
        {
            await pump.WaitAsync(TimeSpan.FromMilliseconds(150)).ConfigureAwait(false);
        }
        catch
        {
            // Ignore timeout draining stderr from a killed child process.
        }
    }

    private static string ReadStderr(StringBuilder buffer, object gate)
    {
        lock (gate)
        {
            return buffer.ToString();
        }
    }

    private static string Truncate(string text, int max) =>
        text.Length <= max ? text : text[..max];

    private static int SafeExitCode(Process process)
    {
        try
        {
            return process.HasExited ? process.ExitCode : -1;
        }
        catch
        {
            return -1;
        }
    }

    internal static string ResolveCanonicalPath(string path)
    {
        if (string.IsNullOrWhiteSpace(path))
        {
            throw new JsSandboxException(JsSandboxErrorKind.BundleError, "Path must not be empty.");
        }

        if (path.Contains('*') || path.Contains('?'))
        {
            throw new JsSandboxException(
                JsSandboxErrorKind.BundleError,
                $"Wildcard characters ('*', '?') are forbidden in Node permission path '{path}'.");
        }

        string full = Path.GetFullPath(path);
        // Walk from the target up to the first existing ancestor so macOS symlinks (/var -> /private/var)
        // resolve identically to Node's fs.realpathSync under --allow-fs-read.
        List<string> missingTail = [];
        string? probe = full;
        while (!string.IsNullOrEmpty(probe) && !File.Exists(probe) && !Directory.Exists(probe))
        {
            string? name = Path.GetFileName(probe);
            if (!string.IsNullOrEmpty(name))
            {
                missingTail.Add(name);
            }

            string? parent = Path.GetDirectoryName(probe);
            if (parent == probe)
            {
                break;
            }

            probe = parent;
        }

        if (string.IsNullOrEmpty(probe))
        {
            throw new JsSandboxException(JsSandboxErrorKind.PermissionDenied, $"Unable to canonicalize path '{path}'.");
        }

        // Resolve symlinks on each segment from root down (FileSystemInfo.ResolveLinkTarget only resolves leaf link).
        string root = Path.GetPathRoot(probe) ?? string.Empty;
        string remainder = probe[root.Length..];
        string current = root;
        foreach (string segment in remainder.Split([Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar], StringSplitOptions.RemoveEmptyEntries))
        {
            string next = Path.Combine(current, segment);
            try
            {
                FileSystemInfo info = Directory.Exists(next) ? new DirectoryInfo(next) : new FileInfo(next);
                FileSystemInfo? target = info.ResolveLinkTarget(returnFinalTarget: true);
                if (target is not null)
                {
                    next = Path.GetFullPath(target.FullName);
                }
            }
            catch (Exception ex)
            {
                throw new JsSandboxException(
                    JsSandboxErrorKind.PermissionDenied,
                    $"Failed to resolve canonical path segment '{next}': {ex.Message}",
                    ex);
            }

            current = next;
        }

        for (int i = missingTail.Count - 1; i >= 0; i--)
        {
            current = Path.Combine(current, missingTail[i]);
        }

        if (current.Contains('*') || current.Contains('?'))
        {
            throw new JsSandboxException(
                JsSandboxErrorKind.PermissionDenied,
                $"Canonical path '{current}' contains forbidden wildcard characters.");
        }

        return current;
    }

    private static void TryKillTree(Process process)
    {
        try
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
            }
        }
        catch
        {
            // Process may have exited concurrently.
        }
    }

    private static bool KillAndConfirmExit(Process process)
    {
        TryKillTree(process);
        if (TryWaitForExit(process, 2000))
        {
            return true;
        }

        TryKillTree(process);
        return TryWaitForExit(process, 1000);
    }

    private static bool TryWaitForExit(Process process, int timeoutMs)
    {
        try
        {
            return process.HasExited || process.WaitForExit(timeoutMs);
        }
        catch (InvalidOperationException)
        {
            // Process was already exited/disposed or never started.
            return true;
        }
        catch
        {
            // Unknown wait failure: do NOT claim the OS process has exited so the pool retains the slot safely.
            return false;
        }
    }
}

internal sealed class ExitConfirmation
{
    public bool Confirmed { get; set; } = true;
    public Process? PendingReapProcess { get; set; }
}
