namespace CloudMigrationBridges.Core;

internal sealed class AuditScopeFrame(AuditActor actor, AuditScopeFrame? parent)
{
    private int _disposed;

    public AuditActor Actor { get; } = actor;

    public AuditScopeFrame? Parent { get; } = parent;

    public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    public bool TryMarkDisposed() => Interlocked.Exchange(ref _disposed, 1) == 0;
}

/// <summary>
/// AsyncLocal-backed ambient AuditActor propagation using linked scope frames.
/// Never stores a mutable stack inside AsyncLocal, ensuring sibling Task.Run branches
/// are strictly isolated while flowing cleanly across await continuations.
/// Supports idempotent, out-of-order, and cross-branch disposal without actor resurrection.
/// </summary>
public static class AuditScopeContext
{
    private static readonly AsyncLocal<AuditScopeFrame?> CurrentFrame = new();

    public static AuditActor? Current => PruneDisposed(CurrentFrame.Value)?.Actor;

    public static IDisposable Push(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        var parent = PruneDisposed(CurrentFrame.Value);
        var frame = new AuditScopeFrame(actor, parent);
        CurrentFrame.Value = frame;
        return new ScopeDisposable(frame);
    }

    private static AuditScopeFrame? PruneDisposed(AuditScopeFrame? frame)
    {
        while (frame is not null && frame.IsDisposed)
        {
            frame = frame.Parent;
        }
        return frame;
    }

    private sealed class ScopeDisposable(AuditScopeFrame frame) : IDisposable
    {
        public void Dispose()
        {
            if (!frame.TryMarkDisposed())
            {
                return;
            }
            CurrentFrame.Value = PruneDisposed(CurrentFrame.Value);
        }
    }
}
