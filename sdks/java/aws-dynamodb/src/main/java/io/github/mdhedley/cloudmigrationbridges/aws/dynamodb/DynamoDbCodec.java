package io.github.mdhedley.cloudmigrationbridges.aws.dynamodb;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.firestore.Blob;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/** BILINGUAL_NATIVE / STRICT_ENVELOPE codec and ELEN numeric encoder for Java 21. */
public final class DynamoDbCodec {
    public static final int MAX_DYNAMODB_ITEM_BYTES = 400 * 1024;
    public static final String STRICT_RAW_FIELD = "_ddb_raw";
    public static final String STRICT_VER_FIELD = "_ddb_schema_v";
    public static final String DDB_META_FIELD = "_ddb_meta";

    private static final int ELEN_EXP_OFFSET = 500;
    private static final int ELEN_PRECISION = 38;
    private static final int MIN_DYNAMODB_EXP = -130;
    private static final int MAX_DYNAMODB_EXP = 126;
    private static final Pattern NUM_PATTERN = Pattern.compile("^[+-]?(?:\\d+\\.?\\d*|\\.\\d+)(?:[eE][+-]?\\d+)?$");
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Map<String, Object>>> WIRE_ITEM_TYPE = new TypeReference<>() {};
    private static final HexFormat HEX = HexFormat.of();

    private DynamoDbCodec() {}

    public static boolean isPlainSafeKey(String input) {
        if (input == null) {
            return false;
        }
        byte[] bytes = input.getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0 || bytes.length > 256) {
            return false;
        }
        if (".".equals(input) || "..".equals(input) || (input.startsWith("__") && input.endsWith("__"))) {
            return false;
        }
        for (byte raw : bytes) {
            int b = raw & 0xFF;
            boolean isAlnum = (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9');
            if (isAlnum || b == '_' || b == '-' || b == '#' || b == ':' || b == '@' || b == '.') {
                continue;
            }
            return false;
        }
        return true;
    }

    public static String encodeDocKeyComponent(String input) {
        if (isPlainSafeKey(input)) {
            return input;
        }
        String b64 = Base64.getUrlEncoder().withoutPadding().encodeToString(input.getBytes(StandardCharsets.UTF_8));
        return "~b64u~" + b64;
    }

    public static String encodeOrderedStringKey(String input) {
        if (isPlainSafeKey(input)) {
            return input;
        }
        return "~x~" + HEX.formatHex(input.getBytes(StandardCharsets.UTF_8));
    }

    public static String encodeElen(String rawNum) {
        String s = rawNum == null ? "" : rawNum.trim();
        if (s.isEmpty() || !NUM_PATTERN.matcher(s).matches()) {
            throw new DynamoDbBridgeException.ValidationException("Invalid DynamoDB number: " + rawNum);
        }
        BigDecimal bd;
        try {
            bd = new BigDecimal(s);
        } catch (NumberFormatException e) {
            throw new DynamoDbBridgeException.ValidationException("Invalid DynamoDB number: " + rawNum);
        }
        if (bd.compareTo(BigDecimal.ZERO) == 0) {
            return "1";
        }
        boolean neg = bd.signum() < 0;
        if (neg) {
            bd = bd.abs();
        }
        bd = bd.stripTrailingZeros();
        String unscaled = bd.unscaledValue().toString();
        if (unscaled.length() > ELEN_PRECISION) {
            throw new DynamoDbBridgeException.ValidationException("Number exceeds 38 significant digits: " + rawNum);
        }
        int exp = unscaled.length() - bd.scale();
        if (exp < MIN_DYNAMODB_EXP || exp > MAX_DYNAMODB_EXP + 1) {
            throw new DynamoDbBridgeException.ValidationException("Exponent out of DynamoDB range: " + exp);
        }
        int shiftedExp = exp + ELEN_EXP_OFFSET;
        if (shiftedExp < 0 || shiftedExp > 999) {
            throw new DynamoDbBridgeException.ValidationException("Exponent out of ELEN range: " + exp);
        }
        if (!neg) {
            return String.format("2%03d%s", shiftedExp, unscaled);
        }
        StringBuilder compDigits = new StringBuilder(unscaled.length());
        for (int i = 0; i < unscaled.length(); i++) {
            compDigits.append((char) ('0' + ('9' - unscaled.charAt(i))));
        }
        return String.format("0%03d%s~", 999 - shiftedExp, compDigits);
    }

    public static boolean isReservedAttributeName(String name) {
        if (name == null) {
            return false;
        }
        return DDB_META_FIELD.equals(name)
                || STRICT_RAW_FIELD.equals(name)
                || STRICT_VER_FIELD.equals(name)
                || name.startsWith("_bridge_");
    }

    public static int validateItemSize(Map<String, DynamoAttributeValue> item, boolean strictItemLimit) {
        int total = 0;
        for (Map.Entry<String, DynamoAttributeValue> e : item.entrySet()) {
            if (e.getKey().isEmpty()) {
                throw new DynamoDbBridgeException.ValidationException("Attribute name cannot be empty");
            }
            if (isReservedAttributeName(e.getKey())) {
                throw new DynamoDbBridgeException.ValidationException(
                        "Attribute name '" + e.getKey() + "' is reserved for internal bridge metadata");
            }
            total += e.getKey().getBytes(StandardCharsets.UTF_8).length + avByteSize(e.getValue());
        }
        if (strictItemLimit && total > MAX_DYNAMODB_ITEM_BYTES) {
            throw new DynamoDbBridgeException.ValidationException(
                    "Item size " + total + " exceeds maximum allowed " + MAX_DYNAMODB_ITEM_BYTES + " bytes");
        }
        return total;
    }

    private static int avByteSize(DynamoAttributeValue av) {
        return switch (av.type()) {
            case S -> av.s().getBytes(StandardCharsets.UTF_8).length;
            case N -> av.n().getBytes(StandardCharsets.UTF_8).length;
            case B -> av.b().length;
            case BOOL, NULL -> 1;
            case L -> {
                int sum = 3;
                for (DynamoAttributeValue el : av.l()) sum += 1 + avByteSize(el);
                yield sum;
            }
            case M -> {
                int sum = 3;
                for (Map.Entry<String, DynamoAttributeValue> e : av.m().entrySet()) {
                    sum += e.getKey().getBytes(StandardCharsets.UTF_8).length + avByteSize(e.getValue());
                }
                yield sum;
            }
            case SS -> av.ss().stream().mapToInt(s -> s.getBytes(StandardCharsets.UTF_8).length).sum();
            case NS -> av.ns().stream().mapToInt(n -> n.getBytes(StandardCharsets.UTF_8).length).sum();
            case BS -> av.bs().stream().mapToInt(b -> b.length).sum();
        };
    }

    private static final class MetaCollector {
        final Map<String, String> sets = new LinkedHashMap<>();
        final Map<String, String> bigNums = new LinkedHashMap<>();
        final Map<String, List<String>> nsExact = new LinkedHashMap<>();
    }

    private static final class MetaReader {
        final Map<String, String> sets = new LinkedHashMap<>();
        final Map<String, String> bigNums = new LinkedHashMap<>();
        final Map<String, List<String>> nsExact = new LinkedHashMap<>();
    }

    public static Map<String, Object> itemToDocumentFields(
            Map<String, DynamoAttributeValue> item, SchemaMode schemaMode, boolean strictItemLimit) {
        validateItemSize(item, strictItemLimit);
        if (schemaMode == SchemaMode.STRICT_ENVELOPE) {
            Map<String, Object> fields = new LinkedHashMap<>();
            Map<String, Map<String, Object>> sortedWire = new TreeMap<>();
            item.forEach((k, v) -> sortedWire.put(k, v.toWireMap()));
            try {
                fields.put(STRICT_RAW_FIELD, MAPPER.writeValueAsString(sortedWire));
            } catch (Exception e) {
                throw new DynamoDbBridgeException.ValidationException("Failed to serialize strict envelope: " + e.getMessage());
            }
            fields.put(STRICT_VER_FIELD, 1L);
            for (String k : new String[]{"PK", "SK"}) {
                DynamoAttributeValue av = item.get(k);
                if (av != null) {
                    if (av.type() == DynamoAttributeValue.Type.S) {
                        fields.put(k, av.s());
                    } else if (av.type() == DynamoAttributeValue.Type.N) {
                        fields.put(k, av.n());
                    }
                }
            }
            return fields;
        }

        Map<String, Object> fields = new LinkedHashMap<>();
        MetaCollector meta = new MetaCollector();
        for (Map.Entry<String, DynamoAttributeValue> e : item.entrySet()) {
            fields.put(e.getKey(), toNative(e.getKey(), e.getValue(), meta));
        }
        Map<String, Object> metaMap = new LinkedHashMap<>();
        if (!meta.sets.isEmpty()) metaMap.put("sets", meta.sets);
        if (!meta.bigNums.isEmpty()) metaMap.put("big_nums", meta.bigNums);
        if (!meta.nsExact.isEmpty()) metaMap.put("ns_exact", meta.nsExact);
        if (!metaMap.isEmpty()) {
            fields.put(DDB_META_FIELD, metaMap);
        }
        return fields;
    }

    public static Map<String, DynamoAttributeValue> documentFieldsToItem(Map<String, Object> fields) {
        Object strictRaw = fields.get(STRICT_RAW_FIELD);
        if (strictRaw instanceof String rawJson) {
            try {
                Map<String, Map<String, Object>> parsed = MAPPER.readValue(rawJson, WIRE_ITEM_TYPE);
                Map<String, DynamoAttributeValue> out = new LinkedHashMap<>();
                parsed.forEach((k, v) -> out.put(k, DynamoAttributeValue.fromWireMap(v)));
                return out;
            } catch (Exception e) {
                throw new DynamoDbBridgeException.ValidationException("Corrupt strict envelope: " + e.getMessage());
            }
        }
        MetaReader meta = new MetaReader();
        Object metaObj = fields.get(DDB_META_FIELD);
        if (metaObj instanceof Map<?, ?> metaMap) {
            if (metaMap.get("sets") instanceof Map<?, ?> rawSets) {
                rawSets.forEach((k, v) -> {
                    if (v != null) meta.sets.put(String.valueOf(k), String.valueOf(v));
                });
            }
            if (metaMap.get("big_nums") instanceof Map<?, ?> rawBig) {
                rawBig.forEach((k, v) -> {
                    if (v != null) meta.bigNums.put(String.valueOf(k), String.valueOf(v));
                });
            }
            if (metaMap.get("ns_exact") instanceof Map<?, ?> rawNs) {
                rawNs.forEach((k, v) -> {
                    if (v instanceof List<?> l) {
                        List<String> list = new ArrayList<>(l.size());
                        for (Object el : l) {
                            list.add(String.valueOf(el));
                        }
                        meta.nsExact.put(String.valueOf(k), list);
                    }
                });
            }
        }
        Map<String, DynamoAttributeValue> out = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : fields.entrySet()) {
            String k = e.getKey();
            if (DDB_META_FIELD.equals(k)
                    || STRICT_RAW_FIELD.equals(k)
                    || STRICT_VER_FIELD.equals(k)
                    || k.startsWith("_bridge_")) {
                continue;
            }
            out.put(k, fromNative(k, e.getValue(), meta));
        }
        return out;
    }

    private static Object encodeNativeNumber(String raw) {
        if (!raw.contains(".") && !raw.contains("e") && !raw.contains("E")) {
            try {
                long l = Long.parseLong(raw);
                if (Long.toString(l).equals(raw)) {
                    return l;
                }
            } catch (NumberFormatException ignored) {
                // fall through
            }
        }
        if (raw.contains(".") && !raw.contains("e") && !raw.contains("E") && raw.length() <= 15) {
            try {
                double d = Double.parseDouble(raw);
                if (Double.isFinite(d)) {
                    String plain = BigDecimal.valueOf(d).stripTrailingZeros().toPlainString();
                    if (plain.equals(raw)) {
                        return d;
                    }
                }
            } catch (NumberFormatException ignored) {
                // fall through
            }
        }
        return null;
    }

    private static Object toNative(String path, DynamoAttributeValue av, MetaCollector meta) {
        return switch (av.type()) {
            case S -> av.s();
            case N -> {
                String raw = av.n();
                Object nativeNum = encodeNativeNumber(raw);
                if (nativeNum != null) {
                    yield nativeNum;
                }
                meta.bigNums.put(path, raw);
                yield raw;
            }
            case B -> Blob.fromBytes(av.b());
            case BOOL -> av.bool();
            case NULL -> null;
            case L -> {
                List<Object> list = new ArrayList<>(av.l().size());
                List<DynamoAttributeValue> src = av.l();
                for (int i = 0; i < src.size(); i++) {
                    list.add(toNative(path + "[" + i + "]", src.get(i), meta));
                }
                yield list;
            }
            case M -> {
                Map<String, Object> map = new LinkedHashMap<>();
                for (Map.Entry<String, DynamoAttributeValue> e : av.m().entrySet()) {
                    map.put(e.getKey(), toNative(path + "." + e.getKey(), e.getValue(), meta));
                }
                yield map;
            }
            case SS -> {
                meta.sets.put(path, "SS");
                yield av.ss().stream().distinct().sorted().toList();
            }
            case NS -> {
                meta.sets.put(path, "NS");
                List<String> dedup = av.ns().stream().distinct().toList();
                meta.nsExact.put(path, dedup);
                List<Object> out = new ArrayList<>(dedup.size());
                for (String raw : dedup) {
                    Object nativeNum = encodeNativeNumber(raw);
                    out.add(nativeNum != null ? nativeNum : raw);
                }
                yield out;
            }
            case BS -> {
                meta.sets.put(path, "BS");
                yield av.bs().stream().map(Blob::fromBytes).toList();
            }
        };
    }

    private static DynamoAttributeValue fromNative(String path, Object val, MetaReader meta) {
        String setType = meta.sets.get(path);
        if ("SS".equals(setType) && val instanceof List<?> l) {
            return DynamoAttributeValue.fromSs(l.stream().map(String::valueOf).sorted().toList());
        }
        if ("NS".equals(setType)) {
            List<String> exact = meta.nsExact.get(path);
            if (exact != null && !exact.isEmpty()) {
                return DynamoAttributeValue.fromNs(exact);
            }
            if (val instanceof List<?> l) {
                return DynamoAttributeValue.fromNs(l.stream().map(DynamoDbCodec::formatNumber).toList());
            }
        }
        if ("BS".equals(setType) && val instanceof List<?> l) {
            return DynamoAttributeValue.fromBs(l.stream().map(DynamoDbCodec::extractBytes).toList());
        }
        String bigNum = meta.bigNums.get(path);
        if (bigNum != null) {
            return DynamoAttributeValue.fromN(bigNum);
        }
        if (val == null) return DynamoAttributeValue.fromNul(true);
        if (val instanceof Boolean b) return DynamoAttributeValue.fromBool(b);
        if (val instanceof Number n) return DynamoAttributeValue.fromN(formatNumber(n));
        if (val instanceof Blob blob) return DynamoAttributeValue.fromB(blob.toBytes());
        if (val instanceof byte[] raw) return DynamoAttributeValue.fromB(raw);
        if (val instanceof String s) return DynamoAttributeValue.fromS(s);
        if (val instanceof List<?> l) {
            List<DynamoAttributeValue> out = new ArrayList<>(l.size());
            for (int i = 0; i < l.size(); i++) {
                out.add(fromNative(path + "[" + i + "]", l.get(i), meta));
            }
            return DynamoAttributeValue.fromL(out);
        }
        if (val instanceof Map<?, ?> m) {
            Map<String, DynamoAttributeValue> out = new LinkedHashMap<>();
            m.forEach((k, v) -> {
                String key = String.valueOf(k);
                out.put(key, fromNative(path + "." + key, v, meta));
            });
            return DynamoAttributeValue.fromM(out);
        }
        return DynamoAttributeValue.fromS(String.valueOf(val));
    }

    private static String formatNumber(Object n) {
        if (n instanceof Double d) {
            if (d == Math.rint(d) && Math.abs(d) < Long.MAX_VALUE) {
                return Long.toString(d.longValue());
            }
            return Double.toString(d);
        }
        return String.valueOf(n);
    }

    private static byte[] extractBytes(Object o) {
        if (o instanceof Blob blob) return blob.toBytes();
        if (o instanceof byte[] raw) return raw;
        return new byte[0];
    }
}
