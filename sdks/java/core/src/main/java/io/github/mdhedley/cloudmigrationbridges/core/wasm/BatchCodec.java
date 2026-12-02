package io.github.mdhedley.cloudmigrationbridges.core.wasm;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Zero-reflection binary framing codec matching {@code bridges/pkg/querycore/batchcodec}.
 */
public final class BatchCodec {
    public static final byte KIND_NULL = 0x00;
    public static final byte KIND_BOOL = 0x01;
    public static final byte KIND_INT64 = 0x02;
    public static final byte KIND_UINT64 = 0x03;
    public static final byte KIND_FLOAT64 = 0x04;
    public static final byte KIND_STRING = 0x05;
    public static final byte KIND_BYTES = 0x06;
    public static final byte KIND_RAW_JSON = 0x07;
    public static final byte KIND_ARRAY = 0x08;
    public static final byte KIND_OBJECT = 0x09;

    public static final byte STATUS_OK = 0x00;
    public static final byte STATUS_ERR = 0x01;

    private static final byte WIRE_VERSION = 0x01;
    private static final int MAX_NESTING_DEPTH = 128;

    private BatchCodec() {}

    /** Wrapper indicating a raw UTF-8 JSON slice passed via {@code KindRawJSON (0x07)}. */
    public record RawJson(byte[] utf8) {
        public RawJson {
            Objects.requireNonNull(utf8, "utf8 must not be null");
            utf8 = utf8.clone();
        }

        public static RawJson of(String json) {
            return new RawJson(Objects.requireNonNull(json, "json").getBytes(StandardCharsets.UTF_8));
        }

        public String asString() {
            return new String(utf8, StandardCharsets.UTF_8);
        }

        @Override
        public byte[] utf8() {
            return utf8.clone();
        }
    }

    /** Explicit unsigned 64-bit integer wrapper when encoding values in (Long.MAX_VALUE, 2^64-1]. */
    public record Uint64Value(long unsignedBits) {
        public BigInteger toBigInteger() {
            return new BigInteger(Long.toUnsignedString(unsignedBits));
        }
    }

    public enum SelectKind {
        FULL_DOC(0),
        PROJECTED(1),
        SCALAR(2),
        AGGREGATE(3),
        VALUE(4);

        private final int code;

        SelectKind(int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }

        public static SelectKind fromCode(int code) {
            for (SelectKind sk : values()) {
                if (sk.code == code) {
                    return sk;
                }
            }
            return FULL_DOC;
        }
    }

    public record KeyRange(
            String collection,
            String prefixId,
            String startAt,
            String afterId,
            String startAfter,
            String endAt,
            String endBefore,
            long limit,
            boolean descending) {}

    public record FieldFilter(String path, String op, Object value) {}

    public record SortClause(String path, boolean descending) {}

    public record StructuredQuery(
            String collection,
            KeyRange keyRange,
            List<FieldFilter> filters,
            List<SortClause> orderBy,
            long limit,
            long maxScanDocs) {}

    public record PushdownPlan(
            StructuredQuery query,
            KeyRange supplementalXRange,
            boolean hasResidual,
            boolean canPushLimit,
            String fallbackReason) {}

    public record QueryError(
            int httpStatus,
            int subStatus,
            boolean hasSubStatus,
            boolean originStrict,
            String code,
            String kind,
            String message) {}

    public record CompileResult(
            PushdownPlan pushdownPlan,
            boolean hasResidual,
            List<String> referencedFields,
            SelectKind selectKind,
            String astKey,
            List<String> diagnostics,
            QueryError error) {}

    // --- Encoding ---

    private static final class FastByteWriter {
        byte[] buf;
        int pos;

        FastByteWriter(int initialCapacity) {
            this.buf = new byte[initialCapacity];
        }

        void ensure(int extra) {
            int needed = pos + extra;
            if (needed <= buf.length) {
                return;
            }
            int nextCap = buf.length << 1;
            while (nextCap < needed) {
                nextCap <<= 1;
            }
            buf = Arrays.copyOf(buf, nextCap);
        }

        void writeByte(int b) {
            ensure(1);
            buf[pos++] = (byte) b;
        }

        void writeBytes(byte[] raw) {
            if (raw.length == 0) {
                return;
            }
            ensure(raw.length);
            System.arraycopy(raw, 0, buf, pos, raw.length);
            pos += raw.length;
        }

        void writeUvarint(long v) {
            long val = v;
            ensure(10);
            while ((val & ~0x7FL) != 0L) {
                buf[pos++] = (byte) ((val & 0x7FL) | 0x80L);
                val >>>= 7;
            }
            buf[pos++] = (byte) val;
        }

        void writeUint64LE(long v) {
            ensure(8);
            int p = pos;
            buf[p] = (byte) (v & 0xFFL);
            buf[p + 1] = (byte) ((v >>> 8) & 0xFFL);
            buf[p + 2] = (byte) ((v >>> 16) & 0xFFL);
            buf[p + 3] = (byte) ((v >>> 24) & 0xFFL);
            buf[p + 4] = (byte) ((v >>> 32) & 0xFFL);
            buf[p + 5] = (byte) ((v >>> 40) & 0xFFL);
            buf[p + 6] = (byte) ((v >>> 48) & 0xFFL);
            buf[p + 7] = (byte) ((v >>> 56) & 0xFFL);
            pos = p + 8;
        }

        void writeBytesWithLen(byte[] raw) {
            writeUvarint(raw.length);
            writeBytes(raw);
        }

        void writeString(String s) {
            int len = s.length();
            if (len == 0) {
                writeByte(0);
                return;
            }
            boolean ascii = true;
            for (int i = 0; i < len; i++) {
                if (s.charAt(i) >= 0x80) {
                    ascii = false;
                    break;
                }
            }
            if (ascii) {
                writeUvarint(len);
                ensure(len);
                int p = pos;
                for (int i = 0; i < len; i++) {
                    buf[p++] = (byte) s.charAt(i);
                }
                pos = p;
                return;
            }
            writeBytesWithLen(s.getBytes(StandardCharsets.UTF_8));
        }

        byte[] toByteArray() {
            return Arrays.copyOf(buf, pos);
        }
    }

    private static final ThreadLocal<FastByteWriter> THREAD_LOCAL_WRITER =
            ThreadLocal.withInitial(() -> new FastByteWriter(4096));

    @FunctionalInterface
    public interface BufferConsumer<T> {
        T accept(byte[] buf, int length);
    }

    public static <T> T encodeValueAndApply(Object value, BufferConsumer<T> consumer) {
        FastByteWriter out = THREAD_LOCAL_WRITER.get();
        out.pos = 0;
        try {
            appendValue(out, value, 0);
            return consumer.accept(out.buf, out.pos);
        } finally {
            out.pos = 0;
            if (out.buf.length > 262_144) {
                out.buf = new byte[4096];
            }
        }
    }

    public static byte[] encodeValue(Object value) {
        FastByteWriter out = THREAD_LOCAL_WRITER.get();
        out.pos = 0;
        try {
            appendValue(out, value, 0);
            return out.toByteArray();
        } finally {
            out.pos = 0;
            if (out.buf.length > 262_144) {
                out.buf = new byte[4096];
            }
        }
    }

    public static byte[] encodeBatch(List<?> docs) {
        FastByteWriter out = new FastByteWriter(Math.max(64, docs.size() * 64));
        out.writeByte('Q');
        out.writeByte('B');
        out.writeByte(WIRE_VERSION);
        out.writeByte(0x00);
        out.writeUvarint(docs.size());
        for (Object doc : docs) {
            appendValue(out, doc, 0);
        }
        return out.toByteArray();
    }

    private static void appendValue(FastByteWriter out, Object val, int depth) {
        if (depth > MAX_NESTING_DEPTH) {
            throw new IllegalArgumentException("batchcodec max nesting depth exceeded");
        }
        if (val == null) {
            out.writeByte(KIND_NULL);
            return;
        }
        if (val instanceof Boolean b) {
            out.writeByte(KIND_BOOL);
            out.writeByte(b ? 1 : 0);
            return;
        }
        if (val instanceof RawJson rj) {
            out.writeByte(KIND_RAW_JSON);
            out.writeBytesWithLen(rj.utf8);
            return;
        }
        if (val instanceof Uint64Value u64) {
            out.writeByte(KIND_UINT64);
            out.writeUint64LE(u64.unsignedBits());
            return;
        }
        if (val instanceof Byte || val instanceof Short || val instanceof Integer || val instanceof Long) {
            out.writeByte(KIND_INT64);
            out.writeUint64LE(((Number) val).longValue());
            return;
        }
        if (val instanceof BigInteger bi) {
            if (bi.signum() >= 0 && bi.bitLength() <= 63) {
                out.writeByte(KIND_INT64);
                out.writeUint64LE(bi.longValue());
            } else if (bi.signum() < 0 && bi.compareTo(BigInteger.valueOf(Long.MIN_VALUE)) >= 0) {
                out.writeByte(KIND_INT64);
                out.writeUint64LE(bi.longValue());
            } else if (bi.signum() >= 0 && bi.bitLength() <= 64) {
                out.writeByte(KIND_UINT64);
                out.writeUint64LE(bi.longValue());
            } else {
                out.writeByte(KIND_FLOAT64);
                out.writeUint64LE(Double.doubleToRawLongBits(bi.doubleValue()));
            }
            return;
        }
        if (val instanceof BigDecimal bd) {
            out.writeByte(KIND_FLOAT64);
            out.writeUint64LE(Double.doubleToRawLongBits(bd.doubleValue()));
            return;
        }
        if (val instanceof Float || val instanceof Double) {
            out.writeByte(KIND_FLOAT64);
            out.writeUint64LE(Double.doubleToRawLongBits(((Number) val).doubleValue()));
            return;
        }
        if (val instanceof Number num) {
            out.writeByte(KIND_FLOAT64);
            out.writeUint64LE(Double.doubleToRawLongBits(num.doubleValue()));
            return;
        }
        if (val instanceof String s) {
            out.writeByte(KIND_STRING);
            out.writeString(s);
            return;
        }
        if (val instanceof byte[] raw) {
            out.writeByte(KIND_BYTES);
            out.writeBytesWithLen(raw);
            return;
        }
        if (val instanceof Collection<?> col) {
            out.writeByte(KIND_ARRAY);
            out.writeUvarint(col.size());
            for (Object el : col) {
                appendValue(out, el, depth + 1);
            }
            return;
        }
        if (val instanceof Map<?, ?> map) {
            out.writeByte(KIND_OBJECT);
            out.writeUvarint(map.size());
            for (Map.Entry<?, ?> e : map.entrySet()) {
                out.writeString(String.valueOf(e.getKey()));
                appendValue(out, e.getValue(), depth + 1);
            }
            return;
        }
        out.writeByte(KIND_STRING);
        out.writeString(String.valueOf(val));
    }

    // --- Decoding ---

    private static final class Cursor {
        final byte[] src;
        final int end;
        int pos;

        Cursor(byte[] src, int start) {
            this(src, start, src.length);
        }

        Cursor(byte[] src, int start, int end) {
            this.src = src;
            this.pos = start;
            this.end = end;
        }

        int remaining() {
            return end - pos;
        }

        byte readByte() {
            if (pos >= end) {
                throw new IllegalArgumentException("Truncated batchcodec payload at " + pos);
            }
            return src[pos++];
        }

        int readUvarintLen() {
            long val = 0;
            int shift = 0;
            while (true) {
                if (pos >= end) {
                    throw new IllegalArgumentException("Truncated uvarint at " + pos);
                }
                int b = src[pos++] & 0xFF;
                if (shift > 56 || (shift == 56 && b > 0x7F)) {
                    throw new IllegalArgumentException("uvarint overflow");
                }
                val |= (long) (b & 0x7F) << shift;
                if ((b & 0x80) == 0) {
                    if (val < 0 || val > Integer.MAX_VALUE) {
                        throw new IllegalArgumentException("Length exceeds int max: " + val);
                    }
                    return (int) val;
                }
                shift += 7;
            }
        }

        int readInt32LE() {
            if (remaining() < 4) {
                throw new IllegalArgumentException("Truncated int32 at " + pos);
            }
            int v = (src[pos] & 0xFF)
                    | ((src[pos + 1] & 0xFF) << 8)
                    | ((src[pos + 2] & 0xFF) << 16)
                    | ((src[pos + 3] & 0xFF) << 24);
            pos += 4;
            return v;
        }

        long readInt64LE() {
            if (remaining() < 8) {
                throw new IllegalArgumentException("Truncated int64 at " + pos);
            }
            long v = ((long) src[pos] & 0xFFL)
                    | (((long) src[pos + 1] & 0xFFL) << 8)
                    | (((long) src[pos + 2] & 0xFFL) << 16)
                    | (((long) src[pos + 3] & 0xFFL) << 24)
                    | (((long) src[pos + 4] & 0xFFL) << 32)
                    | (((long) src[pos + 5] & 0xFFL) << 40)
                    | (((long) src[pos + 6] & 0xFFL) << 48)
                    | (((long) src[pos + 7] & 0xFFL) << 56);
            pos += 8;
            return v;
        }

        byte[] readBytes() {
            int len = readUvarintLen();
            if (remaining() < len) {
                throw new IllegalArgumentException("Truncated bytes of length " + len + " at " + pos);
            }
            byte[] out = new byte[len];
            System.arraycopy(src, pos, out, 0, len);
            pos += len;
            return out;
        }

        String readString() {
            int len = readUvarintLen();
            if (remaining() < len) {
                throw new IllegalArgumentException("Truncated string of length " + len + " at " + pos);
            }
            String s = new String(src, pos, len, StandardCharsets.UTF_8);
            pos += len;
            return s;
        }
    }

    public static Object decodeValue(byte[] src) {
        return decodeValue(src, 0, src.length);
    }

    public static Object decodeValue(byte[] src, int offset) {
        return decodeValue(src, offset, src.length);
    }

    public static Object decodeValue(byte[] src, int offset, int end) {
        Cursor c = new Cursor(src, offset, end);
        Object val = readValueAt(c, 0);
        if (c.pos != end) {
            throw new IllegalArgumentException("Trailing bytes in batchcodec Value: " + (end - c.pos));
        }
        return val;
    }

    private static Object readValueAt(Cursor c, int depth) {
        if (depth > MAX_NESTING_DEPTH) {
            throw new IllegalArgumentException("batchcodec max nesting depth exceeded");
        }
        byte tag = c.readByte();
        return switch (tag) {
            case KIND_NULL -> null;
            case KIND_BOOL -> c.readByte() != 0;
            case KIND_INT64 -> c.readInt64LE();
            case KIND_UINT64 -> {
                long raw = c.readInt64LE();
                if (raw >= 0) {
                    yield raw;
                }
                yield new BigInteger(Long.toUnsignedString(raw));
            }
            case KIND_FLOAT64 -> Double.longBitsToDouble(c.readInt64LE());
            case KIND_STRING -> c.readString();
            case KIND_BYTES -> c.readBytes();
            case KIND_RAW_JSON -> decodeRawJsonLossless(c.readBytes());
            case KIND_ARRAY -> {
                int cnt = c.readUvarintLen();
                List<Object> list = new ArrayList<>(cnt);
                for (int i = 0; i < cnt; i++) {
                    list.add(readValueAt(c, depth + 1));
                }
                yield list;
            }
            case KIND_OBJECT -> {
                int cnt = c.readUvarintLen();
                Map<String, Object> map = new LinkedHashMap<>(Math.max(4, cnt));
                for (int i = 0; i < cnt; i++) {
                    String key = c.readString();
                    Object val = readValueAt(c, depth + 1);
                    map.put(key, val);
                }
                yield map;
            }
            default -> throw new IllegalArgumentException("Unknown batchcodec Value tag: 0x" + Integer.toHexString(tag & 0xFF));
        };
    }

    public static List<Object> decodeBatch(byte[] src, int offset) {
        return decodeBatch(src, offset, src.length);
    }

    public static List<Object> decodeBatch(byte[] src, int offset, int end) {
        if (end - offset < 5
                || src[offset] != 'Q'
                || src[offset + 1] != 'B'
                || src[offset + 2] != WIRE_VERSION) {
            throw new IllegalArgumentException("Corrupt QB batch frame");
        }
        Cursor c = new Cursor(src, offset + 4, end);
        int cnt = c.readUvarintLen();
        List<Object> docs = new ArrayList<>(cnt);
        for (int i = 0; i < cnt; i++) {
            docs.add(readValueAt(c, 0));
        }
        if (c.pos != end) {
            throw new IllegalArgumentException("Trailing bytes in QB batch: " + (end - c.pos));
        }
        return docs;
    }

    public static int[] decodeMatchedIndices(byte[] src, int offset) {
        return decodeMatchedIndices(src, offset, src.length);
    }

    public static int[] decodeMatchedIndices(byte[] src, int offset, int end) {
        if (end - offset < 8
                || src[offset] != 'Q'
                || src[offset + 1] != 'I'
                || src[offset + 2] != WIRE_VERSION) {
            throw new IllegalArgumentException("Corrupt QI matched-indices frame");
        }
        Cursor c = new Cursor(src, offset + 4, end);
        int cnt = c.readInt32LE();
        if (cnt < 0 || c.remaining() != cnt * 4) {
            throw new IllegalArgumentException("Corrupt QI matched-indices length: " + cnt);
        }
        int[] out = new int[cnt];
        for (int i = 0; i < cnt; i++) {
            out[i] = c.readInt32LE();
        }
        return out;
    }

    public static CompileResult decodeCompileResult(byte[] src, int offset) {
        return decodeCompileResult(src, offset, src.length);
    }

    public static CompileResult decodeCompileResult(byte[] src, int offset, int end) {
        if (end - offset < 7
                || src[offset] != 'Q'
                || src[offset + 1] != 'C'
                || src[offset + 2] != WIRE_VERSION) {
            throw new IllegalArgumentException("Corrupt QC CompileResult frame");
        }
        int flags = src[offset + 4] & 0xFF;
        boolean hasResidual = (flags & (1 << 0)) != 0;
        boolean planHasResidual = (flags & (1 << 1)) != 0;
        boolean canPushLimit = (flags & (1 << 2)) != 0;
        boolean hasSupRange = (flags & (1 << 3)) != 0;
        boolean hasErr = (flags & (1 << 4)) != 0;
        SelectKind selectKind = SelectKind.fromCode(src[offset + 5] & 0xFF);

        Cursor c = new Cursor(src, offset + 6, end);
        String astKey = c.readString();

        int refCnt = c.readUvarintLen();
        List<String> referencedFields = new ArrayList<>(refCnt);
        for (int i = 0; i < refCnt; i++) {
            referencedFields.add(c.readString());
        }

        int diagCnt = c.readUvarintLen();
        List<String> diagnostics = new ArrayList<>(diagCnt);
        for (int i = 0; i < diagCnt; i++) {
            diagnostics.add(c.readString());
        }

        String fallbackReason = c.readString();
        StructuredQuery sq = readStructuredQuery(c);
        KeyRange supRange = hasSupRange ? readKeyRange(c) : null;

        QueryError qerr = null;
        if (hasErr) {
            int httpStatus = c.readInt32LE();
            int subStatus = c.readInt32LE();
            int errFlags = c.readByte() & 0xFF;
            String code = c.readString();
            String kind = c.readString();
            String msg = c.readString();
            qerr = new QueryError(
                    httpStatus,
                    subStatus,
                    (errFlags & (1 << 0)) != 0,
                    (errFlags & (1 << 1)) != 0,
                    code,
                    kind,
                    msg);
        }

        if (c.pos != end) {
            throw new IllegalArgumentException("Trailing bytes in QC CompileResult: " + (end - c.pos));
        }
        PushdownPlan plan = new PushdownPlan(sq, supRange, planHasResidual, canPushLimit, fallbackReason);
        return new CompileResult(
                plan,
                hasResidual,
                List.copyOf(referencedFields),
                selectKind,
                astKey,
                List.copyOf(diagnostics),
                qerr);
    }

    private static KeyRange readKeyRange(Cursor c) {
        String collection = c.readString();
        String prefixId = c.readString();
        String startAt = c.readString();
        String afterId = c.readString();
        String startAfter = c.readString();
        String endAt = c.readString();
        String endBefore = c.readString();
        long limit = c.readInt64LE();
        boolean desc = c.readByte() != 0;
        return new KeyRange(collection, prefixId, startAt, afterId, startAfter, endAt, endBefore, limit, desc);
    }

    private static StructuredQuery readStructuredQuery(Cursor c) {
        String collection = c.readString();
        KeyRange kr = readKeyRange(c);
        int filterCnt = c.readUvarintLen();
        List<FieldFilter> filters = new ArrayList<>(filterCnt);
        for (int i = 0; i < filterCnt; i++) {
            String path = c.readString();
            String op = c.readString();
            Object val = readValueAt(c, 0);
            filters.add(new FieldFilter(path, op, val));
        }
        int sortCnt = c.readUvarintLen();
        List<SortClause> orderBy = new ArrayList<>(sortCnt);
        for (int i = 0; i < sortCnt; i++) {
            String path = c.readString();
            boolean desc = c.readByte() != 0;
            orderBy.add(new SortClause(path, desc));
        }
        long limit = c.readInt64LE();
        long maxScanDocs = c.readInt64LE();
        return new StructuredQuery(collection, kr, List.copyOf(filters), List.copyOf(orderBy), limit, maxScanDocs);
    }

    public static WasmKernelException decodeStatusError(byte[] resp) {
        return decodeStatusError(resp, 0, resp == null ? 0 : resp.length);
    }

    public static WasmKernelException decodeStatusError(byte[] resp, int offset, int length) {
        if (resp == null || length <= 1) {
            return new WasmKernelException(500, "InternalError", 0, false, "", "internal", "Empty Wasm kernel error response");
        }
        Object decoded = decodeValue(resp, offset + 1, offset + length);
        if (!(decoded instanceof Map<?, ?> m)) {
            return new WasmKernelException(500, "InternalError", 0, false, "", "internal", String.valueOf(decoded));
        }
        int httpStatus = m.get("httpStatus") instanceof Number n ? n.intValue() : 500;
        String code = m.get("code") != null ? String.valueOf(m.get("code")) : "InternalError";
        int subStatus = m.get("subStatus") instanceof Number n ? n.intValue() : 0;
        boolean hasSubStatus = Boolean.TRUE.equals(m.get("hasSubStatus"));
        String errorOrigin = m.get("errorOrigin") != null ? String.valueOf(m.get("errorOrigin")) : "";
        String kind = m.get("kind") != null ? String.valueOf(m.get("kind")) : "internal";
        String message = m.get("message") != null ? String.valueOf(m.get("message")) : "";
        return new WasmKernelException(httpStatus, code, subStatus, hasSubStatus, errorOrigin, kind, message);
    }

    /** Lossless UTF-8 JSON parser preserving integers in [MinInt64, MaxInt64] as Long and > MaxInt64 as BigInteger. */
    public static Object decodeRawJsonLossless(byte[] utf8) {
        return new LosslessJsonParser(new String(utf8, StandardCharsets.UTF_8)).parseRoot();
    }

    private static final class LosslessJsonParser {
        private final String src;
        private int pos;

        LosslessJsonParser(String src) {
            this.src = src;
        }

        Object parseRoot() {
            Object v = parseValue();
            skipWs();
            if (pos != src.length()) {
                throw new IllegalArgumentException("Trailing JSON content at " + pos);
            }
            return v;
        }

        private Object parseValue() {
            skipWs();
            if (pos >= src.length()) {
                throw new IllegalArgumentException("Unexpected end of JSON");
            }
            char ch = src.charAt(pos);
            return switch (ch) {
                case '{' -> parseObject();
                case '[' -> parseArray();
                case '"' -> parseString();
                case 't', 'f' -> parseBool();
                case 'n' -> parseNull();
                default -> parseNumber();
            };
        }

        private Map<String, Object> parseObject() {
            expect('{');
            Map<String, Object> out = new LinkedHashMap<>();
            skipWs();
            if (peek('}')) {
                pos++;
                return out;
            }
            while (true) {
                skipWs();
                String k = parseString();
                skipWs();
                expect(':');
                Object v = parseValue();
                out.put(k, v);
                skipWs();
                if (peek(',')) {
                    pos++;
                    continue;
                }
                expect('}');
                return out;
            }
        }

        private List<Object> parseArray() {
            expect('[');
            List<Object> out = new ArrayList<>();
            skipWs();
            if (peek(']')) {
                pos++;
                return out;
            }
            while (true) {
                out.add(parseValue());
                skipWs();
                if (peek(',')) {
                    pos++;
                    continue;
                }
                expect(']');
                return out;
            }
        }

        private String parseString() {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (pos < src.length()) {
                char ch = src.charAt(pos++);
                if (ch == '"') {
                    return sb.toString();
                }
                if (ch == '\\') {
                    if (pos >= src.length()) {
                        throw new IllegalArgumentException("Unterminated escape");
                    }
                    char esc = src.charAt(pos++);
                    switch (esc) {
                        case '"', '\\', '/' -> sb.append(esc);
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 > src.length()) {
                                throw new IllegalArgumentException("Invalid unicode escape");
                            }
                            sb.append((char) Integer.parseInt(src.substring(pos, pos + 4), 16));
                            pos += 4;
                        }
                        default -> throw new IllegalArgumentException("Invalid JSON escape: \\" + esc);
                    }
                } else {
                    sb.append(ch);
                }
            }
            throw new IllegalArgumentException("Unterminated JSON string");
        }

        private Boolean parseBool() {
            if (src.startsWith("true", pos)) {
                pos += 4;
                return Boolean.TRUE;
            }
            if (src.startsWith("false", pos)) {
                pos += 5;
                return Boolean.FALSE;
            }
            throw new IllegalArgumentException("Invalid boolean at " + pos);
        }

        private Object parseNull() {
            if (src.startsWith("null", pos)) {
                pos += 4;
                return null;
            }
            throw new IllegalArgumentException("Invalid null at " + pos);
        }

        private Number parseNumber() {
            int start = pos;
            while (pos < src.length()) {
                char c = src.charAt(pos);
                if ((c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E') {
                    pos++;
                } else {
                    break;
                }
            }
            if (start == pos) {
                throw new IllegalArgumentException("Unexpected char in JSON at " + pos);
            }
            String tok = src.substring(start, pos);
            if (!tok.contains(".") && !tok.contains("e") && !tok.contains("E")) {
                try {
                    return Long.parseLong(tok);
                } catch (NumberFormatException ignored) {
                    return new BigInteger(tok);
                }
            }
            return Double.parseDouble(tok);
        }

        private void skipWs() {
            while (pos < src.length() && Character.isWhitespace(src.charAt(pos))) {
                pos++;
            }
        }

        private boolean peek(char expected) {
            return pos < src.length() && src.charAt(pos) == expected;
        }

        private void expect(char expected) {
            if (pos >= src.length() || src.charAt(pos) != expected) {
                throw new IllegalArgumentException("Expected '" + expected + "' at " + pos);
            }
            pos++;
        }
    }
}
