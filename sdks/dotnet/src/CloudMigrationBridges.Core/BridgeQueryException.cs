namespace CloudMigrationBridges.Core;

/// <summary>
/// Exception raised when the Wasm query kernel returns a structured StatusErr envelope
/// or when a host-side semantic guard (such as BRIDGE_MAX_RESIDUAL_SCAN_DOCS) triggers.
/// </summary>
public class BridgeQueryException : Exception
{
    public int HttpStatus { get; }
    public string Code { get; }
    public int SubStatus { get; }
    public bool HasSubStatus { get; }
    public string ErrorOrigin { get; }
    public string Kind { get; }
    public string DiagnosticMessage { get; }

    public BridgeQueryException(
        int httpStatus,
        string code,
        int subStatus,
        bool hasSubStatus,
        string errorOrigin,
        string kind,
        string message)
        : base(string.IsNullOrEmpty(message) ? $"{code} ({httpStatus})" : message)
    {
        HttpStatus = httpStatus;
        Code = code ?? string.Empty;
        SubStatus = subStatus;
        HasSubStatus = hasSubStatus;
        ErrorOrigin = errorOrigin ?? string.Empty;
        Kind = kind ?? string.Empty;
        DiagnosticMessage = message ?? string.Empty;
    }

    public bool IsStrictOrigin =>
        string.Equals(ErrorOrigin, "bridge-semantic-strict", StringComparison.Ordinal);
}
