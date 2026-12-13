package io.github.mdhedley.cloudmigrationbridges.azure.cosmos;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.Timestamp;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.BatchCodec;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelClient;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelException;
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

    private static String encodeRidBytes(byte[] raw) {
        // Azure Cosmos ResourceId strings use standard padded Base64 with '/' replaced by '-'.
        return Base64.getEncoder().encodeToString(raw).replace('/', '-');
    }

    private static byte[] sha256(String input) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] ridDbBytes(String db) {
        byte[] h = sha256("db\0" + db);
        byte[] b = new byte[4];
        System.arraycopy(h, 0, b, 0, 4);
        b[0] = (byte) ((b[0] & 0xFF) | 1);
        b[3] = (byte) ((b[3] & 0xFF) & 0x7F);
        return b;
    }

    private static byte[] ridCollBytes(String db, String coll) {
        byte[] h = sha256("coll\0" + db + "\0" + coll);
        byte[] b = new byte[4];
        System.arraycopy(h, 0, b, 0, 4);
        b[0] = (byte) ((b[0] & 0xFF) | 0x81);
        return b;
    }

    private static byte[] ridDocBytes(String db, String coll, String docId) {
        byte[] h = sha256("doc\0" + db + "\0" + coll + "\0" + docId);
        byte[] b = new byte[8];
        System.arraycopy(h, 0, b, 0, 8);
        b[0] = (byte) ((b[0] & 0xFF) | 1);
        b[7] = (byte) ((b[7] & 0xFF) & 0x0F);
        return b;
    }

    public static String deterministicRid(String... parts) {
        if (parts.length >= 2 && "db".equals(parts[0])) {
            return encodeRidBytes(ridDbBytes(parts[1]));
        }
        if (parts.length >= 3 && "coll".equals(parts[0])) {
            byte[] raw = new byte[8];
            System.arraycopy(ridDbBytes(parts[1]), 0, raw, 0, 4);
            System.arraycopy(ridCollBytes(parts[1], parts[2]), 0, raw, 4, 4);
            return encodeRidBytes(raw);
        }
        if (parts.length >= 4 && "doc".equals(parts[0])) {
            byte[] raw = new byte[16];
            System.arraycopy(ridDbBytes(parts[1]), 0, raw, 0, 4);
            System.arraycopy(ridCollBytes(parts[1], parts[2]), 0, raw, 4, 4);
            System.arraycopy(ridDocBytes(parts[1], parts[2], parts[3]), 0, raw, 8, 8);
            return encodeRidBytes(raw);
        }
        byte[] digest = sha256(String.join("\0", parts));
        byte[] raw = new byte[16];
        System.arraycopy(digest, 0, raw, 0, 16);
        raw[0] = (byte) ((raw[0] & 0xFF) | 1);
        raw[3] = (byte) ((raw[3] & 0xFF) & 0x7F);
        raw[4] = (byte) ((raw[4] & 0xFF) | 0x81);
        raw[8] = (byte) ((raw[8] & 0xFF) | 1);
        raw[15] = (byte) ((raw[15] & 0xFF) & 0x0F);
        return encodeRidBytes(raw);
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

    public static Map<String, Object> applyPatch(
            Map<String, Object> doc, List<PatchOp> operations, String condition) {
        List<Map<String, Object>> opMaps = new ArrayList<>(operations == null ? 0 : operations.size());
        if (operations != null) {
            for (PatchOp op : operations) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("op", op.op());
                m.put("path", op.path());
                if (op.from() != null) {
                    m.put("from", op.from());
                }
                if (op.value() != null || !"remove".equalsIgnoreCase(op.op()) && !"move".equalsIgnoreCase(op.op())) {
                    m.put("value", op.value());
                }
                opMaps.add(m);
            }
        }
        try {
            return WasmKernelClient.shared().evalCosmosPatch(doc, opMaps, condition);
        } catch (WasmKernelException ex) {
            throw mapKernelException(ex);
        }
    }

    public static List<Object> executeCosmosSql(
            String query, List<Map<String, Object>> docs, Map<String, Object> params) {
        return executeCosmosSql(query, docs, params, "", null, SchemaMode.BILINGUAL_NATIVE, -1);
    }

    public static List<Object> executeCosmosSql(
            String query,
            List<Map<String, Object>> docs,
            Map<String, Object> params,
            String containerId,
            Object partitionKey,
            SchemaMode schemaMode,
            int maxScanDocsOverride) {
        try {
            Map<String, Object> compileReq = new LinkedHashMap<>();
            compileReq.put("dialect", "cosmos-sql");
            compileReq.put("query", query == null ? "" : query);
            compileReq.put("params", params == null ? Map.of() : params);
            if (containerId != null && !containerId.isEmpty()) {
                compileReq.put("containerId", containerId);
            }
            if (partitionKey != null) {
                compileReq.put("partitionKey", String.valueOf(partitionKey));
                compileReq.put("hasPartitionKey", true);
            }
            if (schemaMode != null) {
                compileReq.put("schemaMode", schemaMode.wireValue());
            }
            compileReq.put(
                    "maxScanDocs",
                    maxScanDocsOverride >= 0
                            ? (long) maxScanDocsOverride
                            : (long) WasmKernelClient.resolveMaxResidualScanDocs());

            BatchCodec.CompileResult plan = WasmKernelClient.shared().compileQuery(compileReq);

            Map<String, Object> evalReq = new LinkedHashMap<>();
            evalReq.put("query", query == null ? "" : query);
            evalReq.put("params", params == null ? Map.of() : params);
            if (schemaMode != null) {
                evalReq.put("schemaMode", schemaMode.wireValue());
            }
            return WasmKernelClient.shared()
                    .evalProjectedResidualScan("cosmos-sql", evalReq, plan, docs, d -> d, maxScanDocsOverride);
        } catch (WasmKernelException ex) {
            throw mapKernelException(ex);
        }
    }

    public static CosmosBridgeException mapKernelException(WasmKernelException ex) {
        return switch (ex.httpStatus()) {
            case 404 -> new CosmosBridgeException.NotFoundException(ex.getMessage(), ex.subStatus());
            case 409 -> new CosmosBridgeException.ConflictException(ex.getMessage());
            case 412 -> new CosmosBridgeException.PreconditionFailedException(ex.getMessage());
            case 413 -> new CosmosBridgeException.PayloadTooLargeException(ex.getMessage());
            case 400 -> new CosmosBridgeException.BadRequestException(
                    ex.getMessage(), ex.subStatus(), ex.errorOrigin());
            default -> new CosmosBridgeException(
                    ex.httpStatus(), ex.code(), ex.subStatus(), ex.errorOrigin(), ex.getMessage());
        };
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
