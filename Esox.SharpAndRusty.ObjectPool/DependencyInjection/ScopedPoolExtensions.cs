using Esox.SharpAndRusty.ObjectPool.Models;
using Microsoft.Extensions.DependencyInjection;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Scoping;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;

namespace Esox.SharpAndRusty.ObjectPool.DependencyInjection;

/// <summary>
/// Extension methods for registering scoped object pools in the dependency injection container
/// </summary>
public static class ScopedPoolExtensions
{
    /// <param name="services">The service collection</param>
    extension(IServiceCollection services)
    {
        /// <summary>
        /// Registers a scoped pool manager for multi-tenancy scenarios
        /// </summary>
        /// <typeparam name="T">The type of object in the pools</typeparam>
        /// <param name="factory">Factory function to create objects</param>
        /// <param name="configurePool">Optional pool configuration</param>
        /// <param name="configureScoping">Optional scoping configuration</param>
        /// <returns>The service collection for chaining</returns>
        public IServiceCollection AddScopedObjectPool<T>(Func<IServiceProvider, PoolScope, T> factory,
            Action<PoolConfiguration<T>>? configurePool = null,
            Action<ScopedPoolConfiguration>? configureScoping = null) where T : class
        {
            var poolConfig = new PoolConfiguration<T>();
            configurePool?.Invoke(poolConfig);

            var scopingConfig = new ScopedPoolConfiguration();
            configureScoping?.Invoke(scopingConfig);

            services.TryAddSingleton(scopingConfig);

            services.TryAddSingleton<ScopedPoolManager<T>>(sp =>
            {
                var logger = sp.GetService<ILogger<ScopedPoolManager<T>>>();

                return new ScopedPoolManager<T>(
                    scope => new DynamicObjectPool<T>(
                        () => factory(sp, scope),
                        poolConfig,
                        sp.GetService<ILogger<ObjectPool<T>>>()),
                    scopingConfig,
                    logger);
            });

            return services;
        }

        /// <summary>
        /// Registers a tenant-scoped pool manager using <see cref="ScopeResolutionStrategy.Ambient"/>.
        /// Callers must establish a tenant scope via <see cref="AmbientPoolScope.BeginScope"/> (using
        /// <see cref="PoolScope.FromTenant"/>) or pass an explicit tenant <see cref="PoolScope"/> to
        /// <see cref="ScopedPoolManager{T}.GetPoolForScope"/> / <see cref="ScopedPoolManager{T}.GetObjectForScope"/>.
        /// If a scope without a <see cref="PoolScope.TenantId"/> is used, an <see cref="InvalidOperationException"/>
        /// is thrown immediately rather than silently sharing a default pool across tenants.
        /// In multi-tenant applications, populate tenant identifiers from a trusted application identity
        /// (such as authenticated claims) rather than untrusted raw client input.
        /// </summary>
        public IServiceCollection AddTenantScopedObjectPool<T>(Func<IServiceProvider, string, T> tenantFactory,
            Action<PoolConfiguration<T>>? configurePool = null) where T : class
        {
            ArgumentNullException.ThrowIfNull(tenantFactory);

            var poolConfig = new PoolConfiguration<T>();
            configurePool?.Invoke(poolConfig);

            var scopingConfig = new ScopedPoolConfiguration
            {
                ResolutionStrategy = ScopeResolutionStrategy.Ambient
            };

            services.TryAddSingleton(scopingConfig);

            services.TryAddSingleton<ScopedPoolManager<T>>(sp =>
            {
                var logger = sp.GetService<ILogger<ScopedPoolManager<T>>>();

                return new ScopedPoolManager<T>(
                    scope =>
                    {
                        var tenantId = GetRequiredTenantId(scope);
                        return new DynamicObjectPool<T>(
                            () => tenantFactory(sp, tenantId),
                            poolConfig,
                            sp.GetService<ILogger<ObjectPool<T>>>());
                    },
                    scopingConfig,
                    logger);
            });

            return services;
        }

        /// <summary>
        /// Registers a tenant-scoped pool manager using an explicit <paramref name="tenantIdResolver"/>
        /// (for example reading an authenticated tenant claim from <c>IHttpContextAccessor</c> in ASP.NET Core).
        /// In multi-tenant applications, ensure <paramref name="tenantIdResolver"/> derives the tenant identifier
        /// from a trusted application identity rather than untrusted raw headers.
        /// Throws <see cref="InvalidOperationException"/> if the resolver returns a null or whitespace tenant ID
        /// or if a scope without a <see cref="PoolScope.TenantId"/> is supplied to <see cref="ScopedPoolManager{T}.GetPoolForScope"/>.
        /// </summary>
        public IServiceCollection AddTenantScopedObjectPool<T>(
            Func<IServiceProvider, string, T> tenantFactory,
            Func<IServiceProvider, string> tenantIdResolver,
            Action<PoolConfiguration<T>>? configurePool = null) where T : class
        {
            ArgumentNullException.ThrowIfNull(tenantFactory);
            ArgumentNullException.ThrowIfNull(tenantIdResolver);

            var poolConfig = new PoolConfiguration<T>();
            configurePool?.Invoke(poolConfig);

            services.TryAddSingleton<ScopedPoolManager<T>>(sp =>
            {
                var scopingConfig = new ScopedPoolConfiguration
                {
                    ResolutionStrategy = ScopeResolutionStrategy.Custom,
                    CustomScopeResolver = () =>
                    {
                        var tenantId = tenantIdResolver(sp);
                        if (string.IsNullOrWhiteSpace(tenantId))
                        {
                            throw new InvalidOperationException(
                                "Tenant ID resolver returned a null or empty tenant ID. " +
                                "Refusing to fall back to a shared default scope.");
                        }

                        return PoolScope.FromTenant(tenantId);
                    }
                };

                var logger = sp.GetService<ILogger<ScopedPoolManager<T>>>();

                return new ScopedPoolManager<T>(
                    scope =>
                    {
                        var tenantId = GetRequiredTenantId(scope);
                        return new DynamicObjectPool<T>(
                            () => tenantFactory(sp, tenantId),
                            poolConfig,
                            sp.GetService<ILogger<ObjectPool<T>>>());
                    },
                    scopingConfig,
                    logger);
            });

            return services;
        }

        private static string GetRequiredTenantId(PoolScope scope)
        {
            if (string.IsNullOrWhiteSpace(scope.TenantId))
            {
                throw new InvalidOperationException(
                    $"Cannot create a tenant-scoped pool for scope '{scope.Id}' because TenantId is not set. " +
                    "Establish a tenant scope via AmbientPoolScope.BeginScope(PoolScope.FromTenant(tenantId)), " +
                    "pass PoolScope.FromTenant(tenantId) explicitly, or use the AddTenantScopedObjectPool overload " +
                    "that accepts a tenantIdResolver.");
            }

            return scope.TenantId;
        }

        /// <summary>
        /// Registers a scoped pool manager with ambient scope resolution
        /// </summary>
        public IServiceCollection AddAmbientScopedObjectPool<T>(Func<IServiceProvider, T> factory,
            Action<PoolConfiguration<T>>? configurePool = null) where T : class
        {
            return services.AddScopedObjectPool<T>(
                (sp, scope) => factory(sp),
                configurePool,
                config => config.ResolutionStrategy = ScopeResolutionStrategy.Ambient);
        }

        /// <summary>
        /// Registers a scoped pool manager with custom scope resolution
        /// </summary>
        public IServiceCollection AddCustomScopedObjectPool<T>(Func<IServiceProvider, PoolScope, T> factory,
            Func<PoolScope> scopeResolver,
            Action<PoolConfiguration<T>>? configurePool = null) where T : class
        {
            return services.AddScopedObjectPool(
                factory,
                configurePool,
                config =>
                {
                    config.ResolutionStrategy = ScopeResolutionStrategy.Custom;
                    config.CustomScopeResolver = scopeResolver;
                });
        }
    }
}

/// <summary>
/// Builder extensions for scoped pools
/// </summary>
public static class ScopedPoolBuilderExtensions
{
    /// <param name="builder">The object pool builder</param>
    extension<T>(ObjectPoolBuilder<T> builder) where T : class
    {
        /// <summary>
        /// Not supported. Use <see cref="ScopedPoolExtensions"/> (<c>AddTenantScopedObjectPool&lt;T&gt;()</c>) instead.
        /// </summary>
        [Obsolete("Fluent tenant scoping is not supported. Use IServiceCollection.AddTenantScopedObjectPool<T>() instead.")]
        public ObjectPoolBuilder<T> WithTenantScoping(string tenantHeaderName = "X-Tenant-Id")
        {
            throw new NotSupportedException(
                "Fluent tenant scoping is not supported on ObjectPoolBuilder<T>. " +
                "Use IServiceCollection.AddTenantScopedObjectPool<T>() instead.");
        }

        /// <summary>
        /// Not supported. Use <see cref="ScopedPoolExtensions"/> (<c>AddCustomScopedObjectPool&lt;T&gt;()</c> or <c>AddAmbientScopedObjectPool&lt;T&gt;()</c>) instead.
        /// </summary>
        [Obsolete("Fluent user scoping is not supported. Use IServiceCollection.AddCustomScopedObjectPool<T>() or AddAmbientScopedObjectPool<T>() with PoolScope.FromUser() instead.")]
        public ObjectPoolBuilder<T> WithUserScoping(string userClaimType = "sub")
        {
            throw new NotSupportedException(
                "Fluent user scoping is not supported on ObjectPoolBuilder<T>. " +
                "Use IServiceCollection.AddCustomScopedObjectPool<T>() or AddAmbientScopedObjectPool<T>() with PoolScope.FromUser() instead.");
        }

        /// <summary>
        /// Not supported. Use <see cref="ScopedPoolExtensions"/> (<c>AddCustomScopedObjectPool&lt;T&gt;()</c>) instead.
        /// </summary>
        [Obsolete("Fluent custom scoping is not supported. Use IServiceCollection.AddCustomScopedObjectPool<T>() instead.")]
        public ObjectPoolBuilder<T> WithCustomScoping(Func<PoolScope> scopeResolver)
        {
            throw new NotSupportedException(
                "Fluent custom scoping is not supported on ObjectPoolBuilder<T>. " +
                "Use IServiceCollection.AddCustomScopedObjectPool<T>() instead.");
        }
    }
}

