package io.github.mdhedley.cloudmigrationbridges.aws.dynamodb;

import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Represents any of the 10 DynamoDB AttributeValue types cleanly in Java 21. */
public final class DynamoAttributeValue {
    public enum Type {
        S, N, B, BOOL, NULL, L, M, SS, NS, BS
    }

    private final Type type;
    private final String s;
    private final String n;
    private final byte[] b;
    private final Boolean bool;
    private final Boolean nul;
    private final List<DynamoAttributeValue> l;
    private final Map<String, DynamoAttributeValue> m;
    private final List<String> ss;
    private final List<String> ns;
    private final List<byte[]> bs;

    private DynamoAttributeValue(
            Type type,
            String s,
            String n,
            byte[] b,
            Boolean bool,
            Boolean nul,
            List<DynamoAttributeValue> l,
            Map<String, DynamoAttributeValue> m,
            List<String> ss,
            List<String> ns,
            List<byte[]> bs) {
        this.type = type;
        this.s = s;
        this.n = n;
        this.b = b;
        this.bool = bool;
        this.nul = nul;
        this.l = l;
        this.m = m;
        this.ss = ss;
        this.ns = ns;
        this.bs = bs;
    }

    public static DynamoAttributeValue fromS(String s) {
        return new DynamoAttributeValue(Type.S, Objects.requireNonNull(s), null, null, null, null, null, null, null, null, null);
    }

    public static DynamoAttributeValue fromN(String n) {
        return new DynamoAttributeValue(Type.N, null, Objects.requireNonNull(n), null, null, null, null, null, null, null, null);
    }

    public static DynamoAttributeValue fromB(byte[] b) {
        byte[] cp = Objects.requireNonNull(b).clone();
        return new DynamoAttributeValue(Type.B, null, null, cp, null, null, null, null, null, null, null);
    }

    public static DynamoAttributeValue fromBool(boolean bool) {
        return new DynamoAttributeValue(Type.BOOL, null, null, null, bool, null, null, null, null, null, null);
    }

    public static DynamoAttributeValue fromNul(boolean nul) {
        if (!nul) {
            throw new DynamoDbBridgeException.ValidationException("NULL attribute value cannot be false");
        }
        return new DynamoAttributeValue(Type.NULL, null, null, null, null, Boolean.TRUE, null, null, null, null, null);
    }

    public static DynamoAttributeValue fromL(List<DynamoAttributeValue> list) {
        return new DynamoAttributeValue(Type.L, null, null, null, null, null, List.copyOf(list), null, null, null, null);
    }

    public static DynamoAttributeValue fromM(Map<String, DynamoAttributeValue> map) {
        return new DynamoAttributeValue(Type.M, null, null, null, null, null, null, Map.copyOf(map), null, null, null);
    }

    public static DynamoAttributeValue fromSs(List<String> ss) {
        if (ss.isEmpty()) {
            throw new DynamoDbBridgeException.ValidationException("An AttributeValue of type SS cannot be empty");
        }
        return new DynamoAttributeValue(Type.SS, null, null, null, null, null, null, null, List.copyOf(ss), null, null);
    }

    public static DynamoAttributeValue fromNs(List<String> ns) {
        if (ns.isEmpty()) {
            throw new DynamoDbBridgeException.ValidationException("An AttributeValue of type NS cannot be empty");
        }
        return new DynamoAttributeValue(Type.NS, null, null, null, null, null, null, null, null, List.copyOf(ns), null);
    }

    public static DynamoAttributeValue fromBs(List<byte[]> bs) {
        if (bs.isEmpty()) {
            throw new DynamoDbBridgeException.ValidationException("An AttributeValue of type BS cannot be empty");
        }
        List<byte[]> cp = bs.stream().map(byte[]::clone).toList();
        return new DynamoAttributeValue(Type.BS, null, null, null, null, null, null, null, null, null, cp);
    }

    public Type type() { return type; }
    public String s() { return s; }
    public String n() { return n; }
    public byte[] b() { return b == null ? null : b.clone(); }
    public Boolean bool() { return bool; }
    public Boolean nul() { return nul; }
    public List<DynamoAttributeValue> l() { return l; }
    public Map<String, DynamoAttributeValue> m() { return m; }
    public List<String> ss() { return ss; }
    public List<String> ns() { return ns; }
    public List<byte[]> bs() { return bs == null ? null : bs.stream().map(byte[]::clone).toList(); }

    public Map<String, Object> toWireMap() {
        Map<String, Object> out = new LinkedHashMap<>();
        switch (type) {
            case S -> out.put("S", s);
            case N -> out.put("N", n);
            case B -> out.put("B", Base64.getEncoder().encodeToString(b));
            case BOOL -> out.put("BOOL", bool);
            case NULL -> out.put("NULL", nul);
            case L -> out.put("L", l.stream().map(DynamoAttributeValue::toWireMap).toList());
            case M -> {
                Map<String, Object> mm = new LinkedHashMap<>();
                m.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(e -> mm.put(e.getKey(), e.getValue().toWireMap()));
                out.put("M", mm);
            }
            case SS -> out.put("SS", ss);
            case NS -> out.put("NS", ns);
            case BS -> out.put("BS", bs.stream().map(v -> Base64.getEncoder().encodeToString(v)).toList());
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    public static DynamoAttributeValue fromWireMap(Map<String, Object> raw) {
        if (raw.containsKey("S")) return fromS(String.valueOf(raw.get("S")));
        if (raw.containsKey("N")) return fromN(String.valueOf(raw.get("N")));
        if (raw.containsKey("B")) return fromB(Base64.getDecoder().decode(String.valueOf(raw.get("B"))));
        if (raw.containsKey("BOOL")) return fromBool(Boolean.TRUE.equals(raw.get("BOOL")));
        if (raw.containsKey("NULL")) return fromNul(Boolean.TRUE.equals(raw.get("NULL")));
        if (raw.containsKey("L")) {
            List<Object> list = (List<Object>) raw.get("L");
            return fromL(list.stream().map(o -> fromWireMap((Map<String, Object>) o)).toList());
        }
        if (raw.containsKey("M")) {
            Map<String, Object> map = (Map<String, Object>) raw.get("M");
            Map<String, DynamoAttributeValue> out = new LinkedHashMap<>();
            map.forEach((k, v) -> out.put(k, fromWireMap((Map<String, Object>) v)));
            return fromM(out);
        }
        if (raw.containsKey("SS")) return fromSs(((List<Object>) raw.get("SS")).stream().map(String::valueOf).toList());
        if (raw.containsKey("NS")) return fromNs(((List<Object>) raw.get("NS")).stream().map(String::valueOf).toList());
        if (raw.containsKey("BS")) {
            List<Object> bsRaw = (List<Object>) raw.get("BS");
            return fromBs(bsRaw.stream().map(o -> Base64.getDecoder().decode(String.valueOf(o))).toList());
        }
        throw new DynamoDbBridgeException.ValidationException("Unsupported AttributeValue map: " + raw.keySet());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof DynamoAttributeValue other) || type != other.type) return false;
        return switch (type) {
            case S -> Objects.equals(s, other.s);
            case N -> Objects.equals(n, other.n);
            case B -> Arrays.equals(b, other.b);
            case BOOL -> Objects.equals(bool, other.bool);
            case NULL -> Objects.equals(nul, other.nul);
            case L -> Objects.equals(l, other.l);
            case M -> Objects.equals(m, other.m);
            case SS -> Objects.equals(ss, other.ss);
            case NS -> Objects.equals(ns, other.ns);
            case BS -> bs.size() == other.bs.size() && java.util.stream.IntStream.range(0, bs.size()).allMatch(i -> Arrays.equals(bs.get(i), other.bs.get(i)));
        };
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, s, n, Arrays.hashCode(b), bool, nul, l, m, ss, ns);
    }
}
