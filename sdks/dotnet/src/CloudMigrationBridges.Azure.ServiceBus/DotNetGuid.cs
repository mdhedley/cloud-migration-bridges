namespace CloudMigrationBridges.Azure.ServiceBus;

/// <summary>
/// Mixed-endian .NET <see cref="Guid"/> wire codec matching AMQP 1.0 delivery-tag
/// layout: Data1 (4B LE), Data2 (2B LE), Data3 (2B LE), Data4 (8B BE).
/// </summary>
public static class DotNetGuidCodec
{
    public static byte[] ToMixedEndianBytes(Guid guid) => guid.ToByteArray();

    public static Guid FromMixedEndianBytes(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length != 16)
        {
            throw new ArgumentException($"Expected 16 bytes for .NET Guid, got {bytes.Length}.", nameof(bytes));
        }
        return new Guid(bytes);
    }
}
