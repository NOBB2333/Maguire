using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Reliable event outbox/delivery publisher port (<c>TECHNICAL-SPEC.md</c> §4.2, §11.3).
/// </summary>
public interface IEventPublisher
{
    /// <summary>
    /// Publishes committed outbox domain events idempotently.
    /// </summary>
    ValueTask PublishAsync(
        IReadOnlyList<DomainEventEffect> events,
        CancellationToken ct = default);
}

/// <summary>
/// Asynchronous Run control command operation status (<c>TECHNICAL-SPEC.md</c> §5.1, §13.1).
/// </summary>
/// <param name="OperationId">Idempotent control operation identifier.</param>
/// <param name="RunId">Target Run identifier.</param>
/// <param name="TargetState">Requested target Run state.</param>
/// <param name="CommandRevision">Applied monotonic command revision.</param>
/// <param name="IsCompleted">Whether the distributed barrier has completed.</param>
public sealed record RunControlOperation(
    string OperationId,
    RunId RunId,
    RunState TargetState,
    CommandRevision CommandRevision,
    bool IsCompleted);

/// <summary>
/// Control plane port for Run lifecycle transitions and input sealing.
/// </summary>
public interface IRunController
{
    /// <summary>
    /// Starts a newly created Run.
    /// </summary>
    ValueTask<RunControlOperation> StartRunAsync(
        RunId runId,
        string idempotencyKey,
        CancellationToken ct = default);

    /// <summary>
    /// Requests a Run pause using the specified <see cref="PauseMode"/>.
    /// </summary>
    ValueTask<RunControlOperation> PauseRunAsync(
        RunId runId,
        PauseMode mode,
        CommandRevision expectedRevision,
        string idempotencyKey,
        CancellationToken ct = default);

    /// <summary>
    /// Resumes a paused Run, incrementing <see cref="RunGeneration"/>.
    /// </summary>
    ValueTask<RunControlOperation> ResumeRunAsync(
        RunId runId,
        CommandRevision expectedRevision,
        string idempotencyKey,
        CancellationToken ct = default);

    /// <summary>
    /// Cancels a Run with hard fencing.
    /// </summary>
    ValueTask<RunControlOperation> CancelRunAsync(
        RunId runId,
        CommandRevision expectedRevision,
        string idempotencyKey,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves the current authoritative lifecycle snapshot of a Run.
    /// </summary>
    ValueTask<RunLifecycleSnapshot?> GetRunStateAsync(
        RunId runId,
        CancellationToken ct = default);

    /// <summary>
    /// Marks external ingress and Seed input streams as sealed for finite Run completion detection.
    /// </summary>
    ValueTask<bool> SealRunInputAsync(
        RunId runId,
        CancellationToken ct = default);
}

/// <summary>
/// Request to invoke a published <c>[SpiderOperation]</c> through the unified runtime (<c>09-OPERATION-API.md</c>).
/// </summary>
/// <param name="TenantId">Calling tenant.</param>
/// <param name="SolutionId">Calling solution.</param>
/// <param name="SpiderId">Target spider.</param>
/// <param name="OperationId">Target operation identifier.</param>
/// <param name="InputUtf8Json">Serialized UTF-8 JSON operation input.</param>
/// <param name="BusinessKey">Optional business correlation key.</param>
/// <param name="IdempotencyKey">Caller idempotency key.</param>
/// <param name="WaitTimeout">Optional bounded synchronous wait timeout.</param>
public sealed record InvocationRequest(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    string OperationId,
    ReadOnlyMemory<byte> InputUtf8Json,
    string? BusinessKey,
    string IdempotencyKey,
    TimeSpan? WaitTimeout = null);

/// <summary>
/// Status projection for an operation invocation mapped to its underlying Run and root Task.
/// </summary>
/// <param name="InvocationId">Correlation invocation identifier.</param>
/// <param name="RunId">Backing Run identifier.</param>
/// <param name="RootTaskId">Backing root Task identifier.</param>
/// <param name="State">Authoritative Task state.</param>
/// <param name="ResultUtf8Json">Serialized UTF-8 JSON result when completed and small enough for inline return.</param>
/// <param name="ErrorMessage">Sanitized error message when failed.</param>
public sealed record InvocationStatus(
    InvocationId InvocationId,
    RunId RunId,
    GlobalTaskId RootTaskId,
    TaskState State,
    ReadOnlyMemory<byte>? ResultUtf8Json = null,
    string? ErrorMessage = null);

/// <summary>
/// Client-facing runtime port used by external APIs, CLI, and embedded callers (<c>09-OPERATION-API.md</c>).
/// </summary>
public interface IRuntimeClient
{
    /// <summary>
    /// Submits an operation invocation with optional bounded synchronous wait.
    /// </summary>
    ValueTask<InvocationStatus> InvokeOperationAsync(
        InvocationRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Queries the status and result of a prior invocation.
    /// </summary>
    ValueTask<InvocationStatus?> GetInvocationAsync(
        InvocationId invocationId,
        CancellationToken ct = default);

    /// <summary>
    /// Queries authoritative Run progress.
    /// </summary>
    ValueTask<RunProgressSnapshot?> GetRunProgressAsync(
        RunId runId,
        CancellationToken ct = default);
}
