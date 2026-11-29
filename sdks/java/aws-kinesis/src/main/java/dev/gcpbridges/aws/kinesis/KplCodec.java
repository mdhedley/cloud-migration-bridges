package dev.gcpbridges.aws.kinesis;

import dev.gcpbridges.aws.kinesis.KinesisBridgeException.InvalidArgumentException;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** KPL AggregatedRecord (0xF3899AC2 + protobuf + 16B MD5) codec. */
public final class KplCodec {
    public static final byte[] MAGIC = new byte[] {(byte) 0xF3, (byte) 0x89, (byte) 0x9A, (byte) 0xC2};

    public record InnerRecord(String partitionKey, byte[] data, String explicitHashKey) {}

    public record PlainEntry(String partitionKey, byte[] data) {}

    private KplCodec() {}

    public static boolean isAggregated(byte[] raw) {
        return raw != null
                && raw.length >= 4
                && raw[0] == MAGIC[0]
                && raw[1] == MAGIC[1]
                && raw[2] == MAGIC[2]
                && raw[3] == MAGIC[3];
    }

    public static byte[] encode(List<PlainEntry> records) {
        Map<String, Integer> pkIdx = new LinkedHashMap<>();
        ByteArrayOutputStream proto = new ByteArrayOutputStream();
        int nextIdx = 0;
        for (PlainEntry rec : records) {
            if (!pkIdx.containsKey(rec.partitionKey())) {
                pkIdx.put(rec.partitionKey(), nextIdx++);
                writeLenField(proto, 1, rec.partitionKey().getBytes(StandardCharsets.UTF_8));
            }
        }
        for (PlainEntry rec : records) {
            ByteArrayOutputStream inner = new ByteArrayOutputStream();
            writeVarint(inner, (1 << 3));
            writeVarint(inner, pkIdx.get(rec.partitionKey()));
            writeLenField(inner, 3, rec.data());
            writeLenField(proto, 3, inner.toByteArray());
        }
        byte[] protoBytes = proto.toByteArray();
        byte[] md5 = md5(protoBytes);
        byte[] out = new byte[4 + protoBytes.length + 16];
        System.arraycopy(MAGIC, 0, out, 0, 4);
        System.arraycopy(protoBytes, 0, out, 4, protoBytes.length);
        System.arraycopy(md5, 0, out, 4 + protoBytes.length, 16);
        return out;
    }

    public static List<InnerRecord> deaggregate(byte[] raw) {
        if (!isAggregated(raw)) {
            throw new InvalidArgumentException("Not a KPL aggregated record");
        }
        if (raw.length <= 20) {
            throw new InvalidArgumentException("KPL aggregated record too short");
        }
        byte[] proto = Arrays.copyOfRange(raw, 4, raw.length - 16);
        byte[] trailer = Arrays.copyOfRange(raw, raw.length - 16, raw.length);
        if (!MessageDigest.isEqual(md5(proto), trailer)) {
            throw new InvalidArgumentException("KPL aggregated record MD5 checksum mismatch");
        }

        List<String> pkTable = new ArrayList<>();
        List<String> ehkTable = new ArrayList<>();
        List<byte[]> rawRecs = new ArrayList<>();

        int[] pos = new int[] {0};
        while (pos[0] < proto.length) {
            long tag = readVarint(proto, pos);
            int fieldNum = (int) (tag >>> 3);
            int wireType = (int) (tag & 0x07);
            if (fieldNum == 1) {
                if (wireType != 2) {
                    throw new InvalidArgumentException("KPL partition_key_table invalid wire type");
                }
                pkTable.add(new String(readLenBytes(proto, pos), StandardCharsets.UTF_8));
            } else if (fieldNum == 2) {
                if (wireType != 2) {
                    throw new InvalidArgumentException("KPL explicit_hash_key_table invalid wire type");
                }
                ehkTable.add(new String(readLenBytes(proto, pos), StandardCharsets.UTF_8));
            } else if (fieldNum == 3) {
                if (wireType != 2) {
                    throw new InvalidArgumentException("KPL records invalid wire type");
                }
                rawRecs.add(readLenBytes(proto, pos));
            } else {
                skipField(proto, pos, wireType);
            }
        }
        if (rawRecs.isEmpty()) {
            throw new InvalidArgumentException("KPL AggregatedRecord contains zero records");
        }

        List<InnerRecord> out = new ArrayList<>(rawRecs.size());
        for (byte[] rec : rawRecs) {
            int[] rpos = new int[] {0};
            Long pkIdx = null;
            Long ehkIdx = null;
            byte[] data = new byte[0];
            while (rpos[0] < rec.length) {
                long rtag = readVarint(rec, rpos);
                int fnum = (int) (rtag >>> 3);
                int wtype = (int) (rtag & 0x07);
                if (fnum == 1) {
                    if (wtype != 0) {
                        throw new InvalidArgumentException("KPL inner partition_key_index invalid wire type");
                    }
                    pkIdx = readVarint(rec, rpos);
                } else if (fnum == 2) {
                    if (wtype != 0) {
                        throw new InvalidArgumentException("KPL inner explicit_hash_key_index invalid wire type");
                    }
                    ehkIdx = readVarint(rec, rpos);
                } else if (fnum == 3) {
                    if (wtype != 2) {
                        throw new InvalidArgumentException("KPL inner data invalid wire type");
                    }
                    data = readLenBytes(rec, rpos);
                } else {
                    skipField(rec, rpos, wtype);
                }
            }
            if (pkIdx == null || pkIdx < 0 || pkIdx >= pkTable.size()) {
                throw new InvalidArgumentException("KPL partition_key_index out of range");
            }
            String pk = pkTable.get(pkIdx.intValue());
            if (pk.isEmpty()) {
                throw new InvalidArgumentException("KPL inner PartitionKey must be non-empty");
            }
            String ehk = "";
            if (ehkIdx != null) {
                if (ehkIdx < 0 || ehkIdx >= ehkTable.size()) {
                    throw new InvalidArgumentException("KPL explicit_hash_key_index out of range");
                }
                ehk = ehkTable.get(ehkIdx.intValue());
            }
            out.add(new InnerRecord(pk, data, ehk));
        }
        return List.copyOf(out);
    }

    private static byte[] md5(byte[] data) {
        try {
            return MessageDigest.getInstance("MD5").digest(data);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 unavailable", e);
        }
    }

    private static long readVarint(byte[] buf, int[] pos) {
        long res = 0;
        int shift = 0;
        while (pos[0] < buf.length) {
            int b = buf[pos[0]++] & 0xFF;
            res |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return res;
            }
            shift += 7;
            if (shift > 63) {
                throw new InvalidArgumentException("KPL protobuf varint overflow");
            }
        }
        throw new InvalidArgumentException("KPL protobuf truncated varint");
    }

    private static byte[] readLenBytes(byte[] buf, int[] pos) {
        long lenLong = readVarint(buf, pos);
        if (lenLong < 0 || lenLong > buf.length - pos[0]) {
            throw new InvalidArgumentException("KPL protobuf truncated length-delimited field");
        }
        int len = (int) lenLong;
        byte[] out = Arrays.copyOfRange(buf, pos[0], pos[0] + len);
        pos[0] += len;
        return out;
    }

    private static void skipField(byte[] buf, int[] pos, int wireType) {
        switch (wireType) {
            case 0 -> readVarint(buf, pos);
            case 1 -> {
                if (pos[0] + 8 > buf.length) {
                    throw new InvalidArgumentException("KPL protobuf truncated 64-bit field");
                }
                pos[0] += 8;
            }
            case 2 -> readLenBytes(buf, pos);
            case 5 -> {
                if (pos[0] + 4 > buf.length) {
                    throw new InvalidArgumentException("KPL protobuf truncated 32-bit field");
                }
                pos[0] += 4;
            }
            default -> throw new InvalidArgumentException("KPL protobuf unsupported wire type " + wireType);
        }
    }

    private static void writeVarint(ByteArrayOutputStream out, long value) {
        long v = value;
        while (true) {
            int b = (int) (v & 0x7FL);
            v >>>= 7;
            if (v != 0) {
                out.write(b | 0x80);
            } else {
                out.write(b);
                return;
            }
        }
    }

    private static void writeLenField(ByteArrayOutputStream out, int fieldNum, byte[] data) {
        writeVarint(out, ((long) fieldNum << 3) | 2L);
        writeVarint(out, data.length);
        out.write(data, 0, data.length);
    }
}
