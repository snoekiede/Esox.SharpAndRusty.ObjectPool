using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Models;

/// <summary>
/// Strongly typed error categories produced by object pool operations.
/// </summary>
public enum PoolErrorKind
{
    /// <summary>
    /// No available objects exist in the pool (or none matched the requested query).
    /// </summary>
    Exhausted,

    /// <summary>
    /// The pool has reached its configured <c>MaxActiveObjects</c> or <c>MaxPoolSize</c> limit.
    /// </summary>
    CapacityReached,

    /// <summary>
    /// The dynamic object factory failed while creating a new object.
    /// </summary>
    FactoryFailure,

    /// <summary>
    /// A returned object failed validation and was retired.
    /// </summary>
    ValidationFailed,

    /// <summary>
    /// The circuit breaker protecting object creation is currently open.
    /// </summary>
    CircuitBreakerOpen,

    /// <summary>
    /// The pool has been disposed.
    /// </summary>
    Disposed,

    /// <summary>
    /// An asynchronous wait for an object timed out.
    /// </summary>
    Timeout,

    /// <summary>
    /// The supplied lease is invalid, already returned, or belongs to a different pool.
    /// </summary>
    InvalidLease,

    /// <summary>
    /// A factory or acquisition attempted to introduce a reference instance that is already owned by the pool.
    /// </summary>
    DuplicateResource,

    /// <summary>
    /// A warm-up operation is already in progress on the pool.
    /// </summary>
    WarmupInProgress,

    /// <summary>
    /// A user-provided custom eviction predicate threw an exception while evaluating a pooled resource.
    /// The affected resource was conservatively retired.
    /// </summary>
    EvictionFailure
}

/// <summary>
/// Helper and extension methods for attaching and reading strongly typed <see cref="PoolErrorKind"/> values on <see cref="Error"/>.
/// </summary>
public static class PoolErrorExtensions
{
    internal const string PoolErrorKindMetadataKey = "pool_error_kind";

    internal static readonly Error PoolDisposedError = Create(PoolErrorKind.Disposed, "ObjectPool has been disposed.");
    internal static readonly Error DynamicPoolDisposedError = Create(PoolErrorKind.Disposed, "Object has been disposed");
    internal static readonly Error QueryablePoolDisposedError = Create(PoolErrorKind.Disposed, "Pool has been disposed");
    internal static readonly Error NoObjectsAvailableError = Create(PoolErrorKind.Exhausted, Constants.PoolConstants.Messages.NoObjectsAvailable);
    internal static readonly Error NoMatchingObjectsError = Create(PoolErrorKind.Exhausted, Constants.PoolConstants.Messages.NoObjectsInPoolMatchingYourQuery);
    internal static readonly Error CannotCreateObjectExhaustedError = Create(PoolErrorKind.Exhausted, Constants.PoolConstants.Messages.CannotCreateObject);
    internal static readonly Error CircuitBreakerOpenError = Create(PoolErrorKind.CircuitBreakerOpen, "Circuit breaker is open");
    internal static readonly Error InvalidLeaseError = Create(PoolErrorKind.InvalidLease, Constants.PoolConstants.Messages.ObjectNotInPool);
    internal static readonly Error ValidationFailedError = Create(PoolErrorKind.ValidationFailed, Constants.PoolConstants.Messages.ValidationFailed);
    internal static readonly Error PoolAtMaxSizeError = Create(PoolErrorKind.CapacityReached, Constants.PoolConstants.Messages.PoolAtMaxSize);
    internal static readonly Error DuplicateActiveLeaseError = Create(PoolErrorKind.DuplicateResource, "Resource instance is already actively leased.");
    internal static readonly Error DuplicateFactoryResourceError = Create(PoolErrorKind.DuplicateResource, "Factory returned a duplicate reference instance that is already owned by the pool.");
    internal static readonly Error EvictionPredicateFailedError = Create(PoolErrorKind.EvictionFailure, "Custom eviction predicate threw an exception; resource was conservatively retired.");

    /// <summary>
    /// Creates an <see cref="Error"/> tagged with the specified <see cref="PoolErrorKind"/> and matching <see cref="ErrorKind"/>.
    /// </summary>
    public static Error Create(PoolErrorKind poolErrorKind, string message)
    {
        var errorKind = poolErrorKind switch
        {
            PoolErrorKind.Exhausted => ErrorKind.ResourceExhausted,
            PoolErrorKind.CapacityReached => ErrorKind.ResourceExhausted,
            PoolErrorKind.FactoryFailure => ErrorKind.InvalidOperation,
            PoolErrorKind.ValidationFailed => ErrorKind.InvalidInput,
            PoolErrorKind.CircuitBreakerOpen => ErrorKind.InvalidState,
            PoolErrorKind.Disposed => ErrorKind.InvalidState,
            PoolErrorKind.Timeout => ErrorKind.Timeout,
            PoolErrorKind.InvalidLease => ErrorKind.InvalidInput,
            PoolErrorKind.DuplicateResource => ErrorKind.InvalidOperation,
            PoolErrorKind.WarmupInProgress => ErrorKind.InvalidOperation,
            PoolErrorKind.EvictionFailure => ErrorKind.InvalidOperation,
            _ => ErrorKind.Other
        };

        return Error.New(message, errorKind).WithMetadata(PoolErrorKindMetadataKey, poolErrorKind);
    }

    /// <summary>
    /// Attempts to extract the strongly typed <see cref="PoolErrorKind"/> from an <see cref="Error"/>.
    /// </summary>
    public static bool TryGetPoolErrorKind(this Error error, out PoolErrorKind kind)
    {
        return error.TryGetMetadata(PoolErrorKindMetadataKey, out kind);
    }

    /// <summary>
    /// Gets the strongly typed <see cref="PoolErrorKind"/> from an <see cref="Error"/>, or <c>null</c> if not present.
    /// </summary>
    public static PoolErrorKind? GetPoolErrorKind(this Error error)
    {
        return error.TryGetPoolErrorKind(out var kind) ? kind : null;
    }

    /// <summary>
    /// Returns <c>true</c> if the error represents a transient availability condition
    /// (<see cref="PoolErrorKind.Exhausted"/> or <see cref="PoolErrorKind.CapacityReached"/>)
    /// that warrants waiting in asynchronous acquisition.
    /// </summary>
    public static bool IsRetryableInAsyncWait(this Error error)
    {
        return error.TryGetPoolErrorKind(out var kind) &&
               (kind is PoolErrorKind.Exhausted or PoolErrorKind.CapacityReached);
    }
}
