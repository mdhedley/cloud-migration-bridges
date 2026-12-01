namespace CloudMigrationBridges.Core;

/// <summary>
/// Base Stage 2 wrapper exposing <see cref="NativeClient"/>, <see cref="SchemaMode"/>,
/// and AsyncLocal / bound AuditActor propagation.
/// </summary>
public class BridgeClient<TNative> where TNative : class
{
    public TNative NativeClient { get; }
    public SchemaMode SchemaMode { get; }
    public AuditActor? BoundAuditActor { get; }

    public static AuditActor? CurrentAuditActor => AuditScopeContext.Current;
    public AuditActor? EffectiveAuditActor => AuditScopeContext.Current ?? BoundAuditActor;

    public BridgeClient(
        TNative nativeClient,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
    {
        NativeClient = nativeClient ?? throw new ArgumentNullException(nameof(nativeClient));
        SchemaMode = schemaMode;
        BoundAuditActor = boundAuditActor;
    }

    public BridgeClient(TNative nativeClient, string? rawSchemaMode, AuditActor? boundAuditActor = null)
        : this(nativeClient, SchemaModeExtensions.ParseSchemaMode(rawSchemaMode), boundAuditActor)
    {
    }

    public TExpected Native<TExpected>() where TExpected : class =>
        NativeClient as TExpected
        ?? throw new InvalidCastException(
            $"Native client of type {NativeClient.GetType().FullName} cannot be cast to {typeof(TExpected).FullName}");

    public IDisposable WithAuditActor(AuditActor actor) => AuditScopeContext.Push(actor);

    public TResult WithAuditActor<TResult>(AuditActor actor, Func<TResult> action)
    {
        ArgumentNullException.ThrowIfNull(action);
        using var _ = WithAuditActor(actor);
        return action();
    }

    public void WithAuditActor(AuditActor actor, Action action)
    {
        ArgumentNullException.ThrowIfNull(action);
        using var _ = WithAuditActor(actor);
        action();
    }

    public async Task<TResult> WithAuditActorAsync<TResult>(AuditActor actor, Func<Task<TResult>> action)
    {
        ArgumentNullException.ThrowIfNull(action);
        using var _ = WithAuditActor(actor);
        return await action().ConfigureAwait(false);
    }

    public async Task WithAuditActorAsync(AuditActor actor, Func<Task> action)
    {
        ArgumentNullException.ThrowIfNull(action);
        using var _ = WithAuditActor(actor);
        await action().ConfigureAwait(false);
    }

    public BridgeClient<TNative> ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new BridgeClient<TNative>(NativeClient, SchemaMode, actor);
    }

    public AuditHeaders BuildAuditHeaders(AuditHeaderOptions? options = null)
    {
        var baseOpts = options ?? new AuditHeaderOptions();
        if (baseOpts.Actor is not null)
        {
            return AuditSanitizer.BuildAuditHeaders(baseOpts);
        }
        return AuditSanitizer.BuildAuditHeaders(baseOpts with { Actor = EffectiveAuditActor });
    }
}
