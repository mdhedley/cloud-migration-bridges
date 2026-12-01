package io.github.mdhedley.cloudmigrationbridges.azure.cosmos;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.Timestamp;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Stage 1 &lt;-&gt; Stage 2 Cosmos NoSQL &amp; Azure Table codec (BILINGUAL_NATIVE &amp; STRICT_ENVELOPE).
 */
public final class CosmosCodec {
    public static final int MAX_COSMOS_ITEM_BYTES = 2 * 1024 * 1024;
    public static final int FIRESTORE_NATIVE_LIMIT_BYTES = 1048576;
    public static final String OVERFLOW_COLLECTION = "_cosmos_overflow";
    public static final int OVERFLOW_CHUNK_SIZE = 700 * 1024;
    public static final String OVERFLOW_COUNT_FIELD = "_cosmos_overflow_chunks";
    public static final String OVERFLOW_SIZE_FIELD = "_cosmos_overflow_bytes";
    public static final int MAX_PATCH_OPS = 10;
    public static final String STRICT_RAW_FIELD = "_cosmos_raw";
    public static final String STRICT_PK_FIELD = "_cosmos_pk";
    public static final String STRICT_VER_FIELD = "_cosmos_schema_v";
    public static final String EXPIRE_AT_FIELD = "_bridge_expire_at";
    private static final Set<String> SYSTEM_FIELDS = Set.of("_rid", "_self", "_etag", "_ts", "_attachments");
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<LinkedHashMap<String, Object>> MAP_TYPE = new TypeReference<>() {};
    private static final HexFormat HEX = HexFormat.of();
    private static final Pattern COND_PATTERN =
            Pattern.compile("^\\s*from\\s+(\\w+)\\s+where\\s+(.+)$", Pattern.CASE_INSENSITIVE);

    private CosmosCodec() {}

    public record OverflowChunk(String id, Map<String, Object> fields) {}

    public record EncodedDocument(Map<String, Object> fields, List<OverflowChunk> overflowChunks) {}

    @FunctionalInterface
    public interface ChunkFetcher {
        Map<String, Object> fetch(String chunkId);
    }

    public record PatchOp(String op, String path, String from, Object value) {
        public static PatchOp of(String op, String path, Object value) {
            return new PatchOp(op, path, null, value);
        }

        public static PatchOp move(String from, String path) {
            return new PatchOp("move", path, from, null);
        }
    }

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

    public static String encodeDocKeyComponent(String value) {
        String s = value == null ? "" : value;
        if (isPlainSafeKey(s)) {
            return s;
        }
        return "~b64u~" + Base64.getUrlEncoder().withoutPadding().encodeToString(s.getBytes(StandardCharsets.UTF_8));
    }

    public static String encodeOrderedStringKey(String value) {
        String s = value == null ? "" : value;
        if (isPlainSafeKey(s)) {
            return s;
        }
        return "~x~" + HEX.formatHex(s.getBytes(StandardCharsets.UTF_8));
    }

    public static String cosmosDocId(Object partitionKey, String itemId) {
        String pk = partitionKey == null ? "__undefined__" : String.valueOf(partitionKey);
        return encodeDocKeyComponent(pk) + "#~#" + encodeDocKeyComponent(itemId);
    }

    public static String tableDocId(String partitionKey, String rowKey) {
        return encodeDocKeyComponent(partitionKey) + "#~#" + encodeOrderedStringKey(rowKey);
    }

    public static String overflowChunkId(String containerId, String docId, int index) {
        return String.format("%s__%s__%04d", containerId, docId, index);
    }

    private static String urlPathEscape(String value) {
        return URLEncoder.encode(value == null ? "" : value, StandardCharsets.UTF_8)
                .replace("+", "%20")
                .replace("*", "%2A")
                .replace("%7E", "~");
    }

    public static String formatCosmosEtag(long tsNs) {
        return String.format("\"%020d\"", tsNs);
    }

    public static long parseCosmosEtag(String etag) {
        if (etag == null) {
            throw new CosmosBridgeException.PreconditionFailedException("Null ETag");
        }
        String clean = etag.trim();
        if (clean.startsWith("W/")) {
            clean = clean.substring(2).trim();
        }
        if (clean.startsWith("\"") && clean.endsWith("\"") && clean.length() >= 2) {
            clean = clean.substring(1, clean.length() - 1);
        }
        try {
            long val = Long.parseLong(clean);
            if (val <= 0) {
                throw new NumberFormatException("non-positive");
            }
            return val;
        } catch (NumberFormatException e) {
            throw new CosmosBridgeException.PreconditionFailedException("Invalid Cosmos ETag: " + etag);
        }
    }

    public static String formatAzureTableEtag(long gen) {
        return String.format("\"0x%016X\"", gen);
    }

    public static String deterministicRid(String... parts) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(String.join("\0", parts).getBytes(StandardCharsets.UTF_8));
            byte[] slice = new byte[9];
            System.arraycopy(digest, 0, slice, 0, 9);
            return Base64.getUrlEncoder().withoutPadding().encodeToString(slice);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public static Map<String, Object> stripSystemFields(Map<String, Object> doc) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : doc.entrySet()) {
            if (!SYSTEM_FIELDS.contains(entry.getKey())) {
                out.put(entry.getKey(), deepClone(entry.getValue()));
            }
        }
        return out;
    }

    public static boolean isDocExpired(Map<String, Object> fields) {
        if (fields == null) {
            return false;
        }
        Object raw = fields.get(EXPIRE_AT_FIELD);
        if (raw == null) {
            return false;
        }
        Instant now = Instant.now();
        if (raw instanceof Timestamp ts) {
            return !now.isBefore(Instant.ofEpochSecond(ts.getSeconds(), ts.getNanos()));
        }
        if (raw instanceof Instant inst) {
            return !now.isBefore(inst);
        }
        if (raw instanceof Date d) {
            return !now.isBefore(d.toInstant());
        }
        return false;
    }

    public static EncodedDocument encodeCosmosDocumentWithOverflow(
            Map<String, Object> doc,
            Object partitionKey,
            String containerId,
            String docId,
            SchemaMode schemaMode,
            String overflowMode,
            boolean strictLimit) {
        Object rawId = doc.get("id");
        if (!(rawId instanceof String id) || id.trim().isEmpty()) {
            throw new CosmosBridgeException.BadRequestException("Document must contain a non-empty string 'id'");
        }
        Map<String, Object> cleaned = stripSystemFields(doc);
        byte[] rawBytes;
        try {
            rawBytes = MAPPER.writeValueAsBytes(cleaned);
        } catch (IOException e) {
            throw new CosmosBridgeException.BadRequestException("Failed to serialize document JSON: " + e.getMessage());
        }
        if (strictLimit && rawBytes.length > MAX_COSMOS_ITEM_BYTES) {
            throw new CosmosBridgeException.PayloadTooLargeException("Request size exceeds 2 MiB Cosmos item limit");
        }

        Timestamp expireAt = computeExpireAt(cleaned);
        String pkStr = partitionKey == null ? "__undefined__" : String.valueOf(partitionKey);
        List<OverflowChunk> overflowChunks = new ArrayList<>();
        Map<String, Object> fields;

        if (rawBytes.length > FIRESTORE_NATIVE_LIMIT_BYTES) {
            if ("REJECT_413".equalsIgnoreCase(overflowMode)) {
                throw new CosmosBridgeException.PayloadTooLargeException("Request size exceeds 1 MiB under REJECT_413");
            }
            int numChunks = (rawBytes.length + OVERFLOW_CHUNK_SIZE - 1) / OVERFLOW_CHUNK_SIZE;
            fields = new LinkedHashMap<>();
            fields.put("id", id);
            fields.put(OVERFLOW_COUNT_FIELD, (long) numChunks);
            fields.put(OVERFLOW_SIZE_FIELD, (long) rawBytes.length);
            fields.put(STRICT_PK_FIELD, pkStr);
            if (cleaned.containsKey("ttl")) {
                fields.put("ttl", cleaned.get("ttl"));
            }
            for (int i = 0; i < numChunks; i++) {
                int start = i * OVERFLOW_CHUNK_SIZE;
                int end = Math.min(start + OVERFLOW_CHUNK_SIZE, rawBytes.length);
                byte[] slice = new byte[end - start];
                System.arraycopy(rawBytes, start, slice, 0, slice.length);
                Map<String, Object> cfields = new LinkedHashMap<>();
                cfields.put("chunk", Base64.getEncoder().encodeToString(slice));
                if (expireAt != null) {
                    cfields.put(EXPIRE_AT_FIELD, expireAt);
                }
                overflowChunks.add(new OverflowChunk(overflowChunkId(containerId, docId, i), cfields));
            }
        } else if (schemaMode == SchemaMode.STRICT_ENVELOPE) {
            fields = new LinkedHashMap<>();
            fields.put("id", id);
            fields.put(STRICT_RAW_FIELD, new String(rawBytes, StandardCharsets.UTF_8));
            fields.put(STRICT_PK_FIELD, pkStr);
            fields.put(STRICT_VER_FIELD, 1L);
            if (cleaned.containsKey("ttl")) {
                fields.put("ttl", cleaned.get("ttl"));
            }
        } else {
            fields = cleaned;
        }
        if (expireAt != null) {
            fields.put(EXPIRE_AT_FIELD, expireAt);
        } else {
            fields.remove(EXPIRE_AT_FIELD);
        }
        return new EncodedDocument(fields, overflowChunks);
    }

    public static Map<String, Object> itemToDocumentFields(
            Map<String, Object> doc,
            Object partitionKey,
            SchemaMode schemaMode,
            String overflowMode,
            boolean strictLimit) {
        return encodeCosmosDocumentWithOverflow(doc, partitionKey, "", "", schemaMode, overflowMode, strictLimit)
                .fields();
    }

    public static Map<String, Object> documentFieldsToCosmosItem(
            Map<String, Object> fields, String databaseId, String containerId, String docId, long updateTimeNs) {
        return documentFieldsToCosmosItem(fields, databaseId, containerId, docId, updateTimeNs, null);
    }

    public static Map<String, Object> documentFieldsToCosmosItem(
            Map<String, Object> fields,
            String databaseId,
            String containerId,
            String docId,
            long updateTimeNs,
            ChunkFetcher chunkFetcher) {
        Map<String, Object> base;
        Object nChunksObj = fields.get(OVERFLOW_COUNT_FIELD);
        if (nChunksObj instanceof Number nNum && nNum.longValue() > 0) {
            if (chunkFetcher == null) {
                throw new CosmosBridgeException.BadRequestException("Overflow document requires chunk fetcher");
            }
            int nChunks = nNum.intValue();
            List<byte[]> parts = new ArrayList<>(nChunks);
            int total = 0;
            for (int i = 0; i < nChunks; i++) {
                String cid = overflowChunkId(containerId, docId, i);
                Map<String, Object> cdoc = chunkFetcher.fetch(cid);
                if (cdoc == null || !(cdoc.get("chunk") instanceof String b64)) {
                    throw new CosmosBridgeException.BadRequestException("Missing overflow chunk: " + cid);
                }
                byte[] decoded = Base64.getDecoder().decode(b64);
                parts.add(decoded);
                total += decoded.length;
            }
            byte[] joined = new byte[total];
            int pos = 0;
            for (byte[] part : parts) {
                System.arraycopy(part, 0, joined, pos, part.length);
                pos += part.length;
            }
            try {
                base = MAPPER.readValue(joined, MAP_TYPE);
            } catch (IOException e) {
                throw new IllegalStateException("Corrupt overflow payload", e);
            }
        } else {
            Object raw = fields.get(STRICT_RAW_FIELD);
            if (raw instanceof String s) {
                try {
                    base = MAPPER.readValue(s, MAP_TYPE);
                } catch (IOException e) {
                    throw new IllegalStateException("Corrupt STRICT_ENVELOPE payload", e);
                }
            } else {
                base = new LinkedHashMap<>();
                for (Map.Entry<String, Object> entry : fields.entrySet()) {
                    if (!EXPIRE_AT_FIELD.equals(entry.getKey())) {
                        base.put(entry.getKey(), deepClone(entry.getValue()));
                    }
                }
            }
        }
        String itemId = base.get("id") != null ? String.valueOf(base.get("id")) : String.valueOf(fields.get("id"));
        base.put("id", itemId);
        base.put("_rid", deterministicRid("doc", databaseId, containerId, docId));
        base.put(
                "_self",
                "dbs/" + urlPathEscape(databaseId)
                        + "/colls/" + urlPathEscape(containerId)
                        + "/docs/" + urlPathEscape(itemId) + "/");
        base.put("_etag", formatCosmosEtag(updateTimeNs));
        base.put("_ts", updateTimeNs / 1_000_000_000L);
        base.put("_attachments", "attachments/");
        return base;
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> applyPatch(
            Map<String, Object> doc, List<PatchOp> operations, String condition) {
        if (operations == null || operations.isEmpty()) {
            throw new CosmosBridgeException.BadRequestException("Patch requires at least 1 operation");
        }
        if (operations.size() > MAX_PATCH_OPS) {
            throw new CosmosBridgeException.BadRequestException("Patch exceeds maximum of " + MAX_PATCH_OPS + " operations");
        }
        if (condition != null && !condition.isBlank() && !evalCondition(condition, doc)) {
            throw new CosmosBridgeException.PreconditionFailedException("Patch condition evaluated to false");
        }

        Map<String, Object> cur = (Map<String, Object>) deepClone(doc);
        for (PatchOp op : operations) {
            String[] segs = parsePatchPointer(op.path());
            String kind = op.op().toLowerCase();
            switch (kind) {
                case "add" -> applyAdd(cur, segs, deepClone(op.value()));
                case "set" -> applySet(cur, segs, deepClone(op.value()), false);
                case "replace" -> applySet(cur, segs, deepClone(op.value()), true);
                case "remove" -> applyRemove(cur, segs);
                case "incr" -> {
                    if (!(op.value() instanceof Number delta)) {
                        throw new CosmosBridgeException.BadRequestException("Patch incr value must be numeric");
                    }
                    ParentLeaf pl = resolveParent(cur, segs);
                    if (!(pl.parent instanceof Map<?, ?>)) {
                        throw new CosmosBridgeException.BadRequestException("Patch incr parent must be an object");
                    }
                    Map<String, Object> pm = (Map<String, Object>) pl.parent;
                    Object prev = pm.getOrDefault(pl.leaf, 0L);
                    if (!(prev instanceof Number pNum)) {
                        throw new CosmosBridgeException.BadRequestException("Target field is not numeric");
                    }
                    if ((prev instanceof Long || prev instanceof Integer) && (delta instanceof Long || delta instanceof Integer)) {
                        pm.put(pl.leaf, pNum.longValue() + delta.longValue());
                    } else {
                        pm.put(pl.leaf, pNum.doubleValue() + delta.doubleValue());
                    }
                }
                case "move" -> {
                    String[] fromSegs = parsePatchPointer(op.from());
                    Object moved = applyRemove(cur, fromSegs);
                    applyAdd(cur, segs, deepClone(moved));
                }
                default -> throw new CosmosBridgeException.BadRequestException("Unsupported patch op: " + op.op());
            }
        }
        return cur;
    }

    private static String[] parsePatchPointer(String path) {
        if (path == null || !path.startsWith("/") || "/".equals(path)) {
            throw new CosmosBridgeException.BadRequestException("Invalid patch path: " + path);
        }
        String[] rawSegs = path.substring(1).split("/");
        String[] segs = new String[rawSegs.length];
        for (int i = 0; i < rawSegs.length; i++) {
            segs[i] = rawSegs[i].replace("~1", "/").replace("~0", "~");
        }
        return segs;
    }

    @SuppressWarnings("unchecked")
    private static void applyAdd(Map<String, Object> cur, String[] segs, Object val) {
        if (segs.length >= 2 && "-".equals(segs[segs.length - 1])) {
            String[] pSegs = new String[segs.length - 1];
            System.arraycopy(segs, 0, pSegs, 0, pSegs.length);
            ParentLeaf pl = resolveParent(cur, pSegs);
            if (!(pl.parent instanceof Map<?, ?>)) {
                throw new CosmosBridgeException.BadRequestException("Array parent must be an object");
            }
            Map<String, Object> pm = (Map<String, Object>) pl.parent;
            Object existing = pm.get(pl.leaf);
            if (existing == null) {
                List<Object> arr = new ArrayList<>();
                arr.add(val);
                pm.put(pl.leaf, arr);
            } else if (existing instanceof List<?> list) {
                List<Object> mutable = new ArrayList<>(list);
                mutable.add(val);
                pm.put(pl.leaf, mutable);
            } else {
                throw new CosmosBridgeException.BadRequestException("Target field is not an array");
            }
            return;
        }
        ParentLeaf pl = resolveParent(cur, segs);
        if (pl.parent instanceof List<?> list) {
            List<Object> mutable = (List<Object>) list;
            int idx = parseArrayIndex(pl.leaf);
            if (idx < 0 || idx > mutable.size()) {
                throw new CosmosBridgeException.BadRequestException("Array index out of bounds: " + pl.leaf);
            }
            mutable.add(idx, val);
        } else if (pl.parent instanceof Map<?, ?>) {
            ((Map<String, Object>) pl.parent).put(pl.leaf, val);
        } else {
            throw new CosmosBridgeException.BadRequestException("Parent is not an object or array");
        }
    }

    @SuppressWarnings("unchecked")
    private static void applySet(Map<String, Object> cur, String[] segs, Object val, boolean mustExist) {
        ParentLeaf pl = resolveParent(cur, segs);
        if (pl.parent instanceof List<?> list) {
            List<Object> mutable = (List<Object>) list;
            int idx = parseArrayIndex(pl.leaf);
            if (idx < 0 || idx >= mutable.size()) {
                throw new CosmosBridgeException.BadRequestException("Array index out of bounds: " + pl.leaf);
            }
            mutable.set(idx, val);
        } else if (pl.parent instanceof Map<?, ?>) {
            Map<String, Object> pm = (Map<String, Object>) pl.parent;
            if (mustExist && !pm.containsKey(pl.leaf)) {
                throw new CosmosBridgeException.BadRequestException("Path does not exist for replace: " + pl.leaf);
            }
            pm.put(pl.leaf, val);
        } else {
            throw new CosmosBridgeException.BadRequestException("Parent is not an object or array");
        }
    }

    @SuppressWarnings("unchecked")
    private static Object applyRemove(Map<String, Object> cur, String[] segs) {
        ParentLeaf pl = resolveParent(cur, segs);
        if (pl.parent instanceof List<?> list) {
            List<Object> mutable = (List<Object>) list;
            int idx = parseArrayIndex(pl.leaf);
            if (idx < 0 || idx >= mutable.size()) {
                throw new CosmosBridgeException.BadRequestException("Array index out of bounds: " + pl.leaf);
            }
            return mutable.remove(idx);
        }
        if (pl.parent instanceof Map<?, ?>) {
            Map<String, Object> pm = (Map<String, Object>) pl.parent;
            if (!pm.containsKey(pl.leaf)) {
                throw new CosmosBridgeException.BadRequestException("Path does not exist for remove: " + pl.leaf);
            }
            return pm.remove(pl.leaf);
        }
        throw new CosmosBridgeException.BadRequestException("Parent is not an object or array");
    }

    private static int parseArrayIndex(String s) {
        try {
            return Integer.parseInt(s);
        } catch (NumberFormatException e) {
            throw new CosmosBridgeException.BadRequestException("Invalid array index: " + s);
        }
    }

    private record ParentLeaf(Object parent, String leaf) {}

    @SuppressWarnings("unchecked")
    private static ParentLeaf resolveParent(Map<String, Object> root, String[] segs) {
        Object cur = root;
        for (int i = 0; i < segs.length - 1; i++) {
            if (cur instanceof Map<?, ?> m) {
                cur = ((Map<String, Object>) m).get(segs[i]);
            } else if (cur instanceof List<?> list) {
                int idx = parseArrayIndex(segs[i]);
                if (idx < 0 || idx >= list.size()) {
                    throw new CosmosBridgeException.BadRequestException("Array index out of bounds: " + segs[i]);
                }
                cur = list.get(idx);
            } else {
                throw new CosmosBridgeException.BadRequestException("Cannot traverse segment " + segs[i]);
            }
            if (cur == null) {
                throw new CosmosBridgeException.BadRequestException("Missing path segment " + segs[i]);
            }
        }
        return new ParentLeaf(cur, segs[segs.length - 1]);
    }

    private static boolean evalCondition(String condition, Map<String, Object> doc) {
        Matcher m = COND_PATTERN.matcher(condition);
        String alias = m.matches() ? m.group(1) : "c";
        String expr = m.matches() ? m.group(2) : condition;
        return CosmosSqlEngine.evalPredicate(expr, Map.of(alias, doc), Map.of());
    }

    private static Timestamp computeExpireAt(Map<String, Object> doc) {
        Object rawTtl = doc.get("ttl");
        if (rawTtl == null) {
            return null;
        }
        if (!(rawTtl instanceof Number num)
                || !Double.isFinite(num.doubleValue())
                || Math.rint(num.doubleValue()) != num.doubleValue()) {
            throw new CosmosBridgeException.BadRequestException("Document 'ttl' field must be an integer");
        }
        long ttl = num.longValue();
        if (ttl == -1L) {
            return null;
        }
        if (ttl <= 0L) {
            throw new CosmosBridgeException.BadRequestException("Document 'ttl' must be -1 or positive");
        }
        Instant exp = Instant.now().plusSeconds(ttl);
        return Timestamp.ofTimeSecondsAndNanos(exp.getEpochSecond(), exp.getNano());
    }

    @SuppressWarnings("unchecked")
    public static Object deepClone(Object v) {
        if (v instanceof Map<?, ?> m) {
            Map<String, Object> copy = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : m.entrySet()) {
                copy.put(String.valueOf(entry.getKey()), deepClone(entry.getValue()));
            }
            return copy;
        }
        if (v instanceof List<?> l) {
            List<Object> copy = new ArrayList<>(l.size());
            for (Object item : l) {
                copy.add(deepClone(item));
            }
            return copy;
        }
        return v;
    }
}
