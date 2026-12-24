using Esox.SharpAndRusty.ObjectPool.Eviction;
using Microsoft.Extensions.Logging;

namespace Esox.SharpAndRusty.ObjectPool.Lifecycle;

/// <summary>
/// Reason why a pooled object is being retired from the pool.
/// </summary>
internal enum ObjectRetirementReason
{
    ValidationFailed,
    MaxPoolSizeExceeded,
    Eviction,
    PoolShutdown
}

/// <summary>
/// Centralizes pooled resource retirement across validation failure, max pool size overflow,
/// eviction, and pool shutdown — coordinating lifecycle notifications, eviction untracking,
/// and synchronous/asynchronous disposal.
/// </summary>
internal static class ObjectRetirement
{
    public static void Retire<T>(
        T obj,
        ObjectRetirementReason reason,
        bool shouldDispose = true,
        LifecycleHookManager<T>? lifecycleHooks = null,
        EvictionManager<T>? evictionManager = null,
        EvictionReason evictionReason = EvictionReason.TimeToLive,
        ILogger? logger = null) where T : notnull
    {
        evictionManager?.UntrackObject(obj);

        try
        {
            NotifyPreDisposalHooks(obj, reason, lifecycleHooks, evictionReason, logger);

            if (!shouldDispose)
            {
                return;
            }

            if (lifecycleHooks is not null)
            {
                try
                {
                    lifecycleHooks.ExecuteOnDispose(obj);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    logger?.LogError(ex, "OnDispose lifecycle hook threw during retirement of {Type}; continuing resource disposal.", typeof(T).Name);
                }
            }
        }
        finally
        {
            if (shouldDispose)
            {
                DisposeSync(obj, logger);
            }
        }
    }

    public static async ValueTask RetireAsync<T>(
        T obj,
        ObjectRetirementReason reason,
        bool shouldDispose = true,
        bool useAsyncDisposal = true,
        LifecycleHookManager<T>? lifecycleHooks = null,
        EvictionManager<T>? evictionManager = null,
        EvictionReason evictionReason = EvictionReason.TimeToLive,
        ILogger? logger = null) where T : notnull
    {
        evictionManager?.UntrackObject(obj);

        try
        {
            NotifyPreDisposalHooks(obj, reason, lifecycleHooks, evictionReason, logger);

            if (!shouldDispose)
            {
                return;
            }

            if (lifecycleHooks is not null)
            {
                try
                {
                    await lifecycleHooks.ExecuteOnDisposeAsync(obj).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    logger?.LogError(ex, "OnDisposeAsync lifecycle hook threw during retirement of {Type}; continuing resource disposal.", typeof(T).Name);
                }
            }
        }
        finally
        {
            if (shouldDispose)
            {
                await DisposeAsync(obj, useAsyncDisposal, logger).ConfigureAwait(false);
            }
        }
    }

    private static void NotifyPreDisposalHooks<T>(
        T obj,
        ObjectRetirementReason reason,
        LifecycleHookManager<T>? lifecycleHooks,
        EvictionReason evictionReason,
        ILogger? logger) where T : notnull
    {
        if (lifecycleHooks is null)
        {
            return;
        }

        try
        {
            switch (reason)
            {
                case ObjectRetirementReason.ValidationFailed:
                    lifecycleHooks.ExecuteOnValidationFailed(obj);
                    break;
                case ObjectRetirementReason.Eviction:
                    lifecycleHooks.ExecuteOnEvict(obj, evictionReason);
                    break;
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            logger?.LogError(ex, "Pre-disposal lifecycle hook threw during {Reason} retirement of {Type}; continuing resource disposal.", reason, typeof(T).Name);
        }
    }

    private static void DisposeSync<T>(T obj, ILogger? logger) where T : notnull
    {
        try
        {
            if (obj is IDisposable disposable)
            {
                disposable.Dispose();
            }
            else if (obj is IAsyncDisposable asyncDisposable)
            {
                var valueTask = asyncDisposable.DisposeAsync();
                if (!valueTask.IsCompletedSuccessfully)
                {
                    valueTask.AsTask().GetAwaiter().GetResult();
                }
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            logger?.LogWarning(ex, "Error disposing object of type {Type}", typeof(T).Name);
        }
    }

    private static async ValueTask DisposeAsync<T>(T obj, bool useAsyncDisposal, ILogger? logger) where T : notnull
    {
        try
        {
            if (useAsyncDisposal && obj is IAsyncDisposable asyncDisposable)
            {
                await asyncDisposable.DisposeAsync().ConfigureAwait(false);
            }
            else if (obj is IDisposable disposable)
            {
                disposable.Dispose();
            }
            else if (obj is IAsyncDisposable fallbackAsyncDisposable)
            {
                await fallbackAsyncDisposable.DisposeAsync().ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            logger?.LogWarning(ex, "Error disposing object of type {Type}", typeof(T).Name);
        }
    }
}
