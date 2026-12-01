package io.github.mdhedley.cloudmigrationbridges.azure.servicebus;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.UUID;

/**
 * Mixed-endian .NET {@code System.Guid} 16-byte wire codec matching AMQP 1.0 delivery-tag
 * encoding: Data1 (4B LE), Data2 (2B LE), Data3 (2B LE), Data4 (8B BE).
 */
public final class DotNetGuid {
    private DotNetGuid() {}

    public static byte[] toBytes(UUID uuid) {
        Objects.requireNonNull(uuid, "uuid must not be null");
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        byte[] rfc = buf.array();
        return new byte[] {
            rfc[3], rfc[2], rfc[1], rfc[0],
            rfc[5], rfc[4],
            rfc[7], rfc[6],
            rfc[8], rfc[9], rfc[10], rfc[11], rfc[12], rfc[13], rfc[14], rfc[15]
        };
    }

    public static UUID fromBytes(byte[] raw) {
        Objects.requireNonNull(raw, "raw must not be null");
        if (raw.length != 16) {
            throw new IllegalArgumentException("Expected 16 bytes for .NET Guid, got " + raw.length);
        }
        byte[] rfc = new byte[] {
            raw[3], raw[2], raw[1], raw[0],
            raw[5], raw[4],
            raw[7], raw[6],
            raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15]
        };
        ByteBuffer buf = ByteBuffer.wrap(rfc);
        long msb = buf.getLong();
        long lsb = buf.getLong();
        return new UUID(msb, lsb);
    }
}
