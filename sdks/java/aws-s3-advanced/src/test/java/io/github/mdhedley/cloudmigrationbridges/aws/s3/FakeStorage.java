package io.github.mdhedley.cloudmigrationbridges.aws.s3;

import com.google.api.gax.paging.Page;
import com.google.api.services.storage.model.StorageObject;
import com.google.cloud.NoCredentials;
import com.google.cloud.Policy;
import com.google.cloud.ReadChannel;
import com.google.cloud.RestorableState;
import com.google.cloud.WriteChannel;
import com.google.cloud.storage.Acl;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.CopyWriter;
import com.google.cloud.storage.HmacKey;
import com.google.cloud.storage.HttpCopyWriter;
import com.google.cloud.storage.HttpStorageOptions;
import com.google.cloud.storage.Notification;
import com.google.cloud.storage.NotificationInfo;
import com.google.cloud.storage.PostPolicyV4;
import com.google.cloud.storage.ServiceAccount;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageClass;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.spi.v1.StorageRpc;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** Stateful in-memory {@link Storage} implementation for testing {@link S3BridgeClient}. */
final class FakeStorage implements Storage {
    static final class StoredObject {
        final String bucket;
        final String name;
        final byte[] data;
        final String contentType;
        final Map<String, String> metadata;
        final StorageClass storageClass;
        final String etag;
        final long generation;

        StoredObject(
                String bucket,
                String name,
                byte[] data,
                String contentType,
                Map<String, String> metadata,
                StorageClass storageClass,
                String etag,
                long generation) {
            this.bucket = bucket;
            this.name = name;
            this.data = data;
            this.contentType = contentType;
            this.metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
            this.storageClass = storageClass == null ? StorageClass.STANDARD : storageClass;
            this.etag = etag;
            this.generation = generation;
        }
    }

    record ComposeCall(String targetBucket, String targetName, List<String> sources) {}

    private final Map<String, Map<String, String>> buckets = new ConcurrentHashMap<>();
    private final Map<String, Map<String, StoredObject>> objects = new ConcurrentHashMap<>();
    private final AtomicLong generationSeq = new AtomicLong(100L);
    private final List<ComposeCall> composeCalls = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, StorageException> injectedDeleteErrors = new ConcurrentHashMap<>();
    private final Map<String, StorageException> injectedGetBucketErrors = new ConcurrentHashMap<>();
    private final HttpStorageOptions httpOptions = StorageOptions.http()
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .build();
    private volatile StorageException nextPutError;
    private volatile StorageException nextGetError;
    private volatile StorageException nextListError;

    FakeStorage createBucket(String name, Map<String, String> labels) {
        buckets.put(name, labels == null ? Map.of() : new LinkedHashMap<>(labels));
        objects.computeIfAbsent(name, k -> new ConcurrentHashMap<>());
        return this;
    }

    void injectDeleteError(String key, StorageException ex) {
        injectedDeleteErrors.put(key, ex);
    }

    void injectGetBucketError(String bucket, StorageException ex) {
        injectedGetBucketErrors.put(bucket, ex);
    }

    void injectNextPutError(StorageException ex) {
        this.nextPutError = ex;
    }

    void injectNextGetError(StorageException ex) {
        this.nextGetError = ex;
    }

    void injectNextListError(StorageException ex) {
        this.nextListError = ex;
    }

    StoredObject rawObject(String bucket, String key) {
        return objects.getOrDefault(bucket, Map.of()).get(key);
    }

    Set<String> listAllKeysRaw(String bucket) {
        return new LinkedHashSet<>(objects.getOrDefault(bucket, Map.of()).keySet());
    }

    List<ComposeCall> composeCalls() {
        synchronized (composeCalls) {
            return List.copyOf(composeCalls);
        }
    }

    private static boolean hasDoesNotExist(BlobTargetOption... options) {
        BlobTargetOption dne = BlobTargetOption.doesNotExist();
        for (BlobTargetOption opt : options) {
            if (dne.equals(opt)) {
                return true;
            }
        }
        return false;
    }

    private Map<String, StoredObject> requireBucketMap(String bucket) {
        Map<String, StoredObject> map = objects.get(bucket);
        if (map == null) {
            throw new StorageException(404, "Bucket not found: " + bucket);
        }
        return map;
    }

    @Override
    public Blob create(BlobInfo blobInfo, byte[] content, BlobTargetOption... options) {
        StorageException err = nextPutError;
        nextPutError = null;
        if (err != null) {
            throw err;
        }
        String bucket = blobInfo.getBucket();
        String name = blobInfo.getName();
        Map<String, StoredObject> map = requireBucketMap(bucket);
        if (hasDoesNotExist(options) && map.containsKey(name)) {
            throw new StorageException(412, "Precondition failed: object already exists");
        }
        byte[] storedBytes = content == null ? new byte[0] : content;
        long gen = generationSeq.incrementAndGet();
        StoredObject stored = new StoredObject(
                bucket,
                name,
                storedBytes,
                blobInfo.getContentType(),
                blobInfo.getMetadata(),
                blobInfo.getStorageClass(),
                md5Hex(storedBytes),
                gen);
        map.put(name, stored);
        return toBlob(stored, false);
    }

    @Override
    public Blob create(BlobInfo blobInfo, BlobTargetOption... options) {
        return create(blobInfo, new byte[0], options);
    }

    @Override
    public Blob create(BlobInfo blobInfo, byte[] content, int offset, int length, BlobTargetOption... options) {
        return create(blobInfo, Arrays.copyOfRange(content, offset, offset + length), options);
    }

    @Override
    public Bucket get(String bucket, BucketGetOption... options) {
        StorageException injected = injectedGetBucketErrors.remove(bucket);
        if (injected != null) {
            throw injected;
        }
        Map<String, String> labels = buckets.get(bucket);
        if (labels == null) {
            return null;
        }
        return toBucket(bucket, labels);
    }

    @Override
    public Blob get(BlobId blobId, BlobGetOption... options) {
        StorageException err = nextGetError;
        nextGetError = null;
        if (err != null) {
            throw err;
        }
        StoredObject stored = rawObject(blobId.getBucket(), blobId.getName());
        return stored == null ? null : toBlob(stored, false);
    }

    @Override
    public Blob get(BlobId blobId) {
        return get(blobId, new BlobGetOption[0]);
    }

    @Override
    public Blob get(String bucket, String blob, BlobGetOption... options) {
        return get(BlobId.of(bucket, blob), options);
    }

    @Override
    public byte[] readAllBytes(BlobId blobId, BlobSourceOption... options) {
        StorageException err = nextGetError;
        nextGetError = null;
        if (err != null) {
            throw err;
        }
        StoredObject stored = rawObject(blobId.getBucket(), blobId.getName());
        if (stored == null) {
            throw new StorageException(404, "No such object: " + blobId.getName());
        }
        return stored.data.clone();
    }

    @Override
    public byte[] readAllBytes(String bucket, String blob, BlobSourceOption... options) {
        return readAllBytes(BlobId.of(bucket, blob), options);
    }

    @Override
    public ReadChannel reader(BlobId blobId, BlobSourceOption... options) {
        StorageException err = nextGetError;
        nextGetError = null;
        if (err != null) {
            throw err;
        }
        StoredObject stored = rawObject(blobId.getBucket(), blobId.getName());
        if (stored == null) {
            throw new StorageException(404, "No such object: " + blobId.getName());
        }
        return new FakeReadChannel(stored.data);
    }

    @Override
    public ReadChannel reader(String bucket, String blob, BlobSourceOption... options) {
        return reader(BlobId.of(bucket, blob), options);
    }

    @Override
    public boolean delete(BlobId blobId, BlobSourceOption... options) {
        StorageException injected = injectedDeleteErrors.remove(blobId.getName());
        if (injected != null) {
            throw injected;
        }
        Map<String, StoredObject> map = objects.get(blobId.getBucket());
        if (map == null) {
            return false;
        }
        return map.remove(blobId.getName()) != null;
    }

    @Override
    public boolean delete(BlobId blobId) {
        return delete(blobId, new BlobSourceOption[0]);
    }

    @Override
    public boolean delete(String bucket, String blob, BlobSourceOption... options) {
        return delete(BlobId.of(bucket, blob), options);
    }

    @Override
    public Page<Blob> list(String bucket, BlobListOption... options) {
        StorageException err = nextListError;
        nextListError = null;
        if (err != null) {
            throw err;
        }
        Map<String, StoredObject> map = requireBucketMap(bucket);
        String prefix = extractOptString(options, "Prefix");
        String delimiter = extractOptString(options, "Delimiter");

        List<String> sortedKeys = new ArrayList<>(map.keySet());
        Collections.sort(sortedKeys);
        List<Blob> items = new ArrayList<>();
        Set<String> seenPrefixes = new LinkedHashSet<>();
        for (String key : sortedKeys) {
            if (prefix != null && !key.startsWith(prefix)) {
                continue;
            }
            if (delimiter != null && !delimiter.isEmpty()) {
                int start = prefix == null ? 0 : prefix.length();
                int idx = key.indexOf(delimiter, start);
                if (idx >= 0) {
                    String commonPrefix = key.substring(0, idx + delimiter.length());
                    if (seenPrefixes.add(commonPrefix)) {
                        StoredObject dirPlaceholder = new StoredObject(
                                bucket, commonPrefix, new byte[0], null, Map.of(), StorageClass.STANDARD, "", 0L);
                        items.add(toBlob(dirPlaceholder, true));
                    }
                    continue;
                }
            }
            items.add(toBlob(map.get(key), false));
        }
        return new SimplePage<>(items);
    }

    @Override
    public Page<Bucket> list(BucketListOption... options) {
        String prefix = extractOptString(options, "Prefix");
        List<String> names = new ArrayList<>(buckets.keySet());
        Collections.sort(names);
        List<Bucket> out = new ArrayList<>();
        for (String name : names) {
            if (prefix == null || name.startsWith(prefix)) {
                out.add(toBucket(name, buckets.get(name)));
            }
        }
        return new SimplePage<>(out);
    }

    @Override
    public Blob compose(ComposeRequest composeRequest) {
        BlobInfo target = composeRequest.getTarget();
        String bucket = target.getBucket();
        Map<String, StoredObject> map = requireBucketMap(bucket);
        List<String> srcNames = new ArrayList<>();
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        for (ComposeRequest.SourceBlob src : composeRequest.getSourceBlobs()) {
            srcNames.add(src.getName());
            StoredObject obj = map.get(src.getName());
            if (obj == null) {
                throw new StorageException(404, "Missing compose source: " + src.getName());
            }
            baos.writeBytes(obj.data);
        }
        composeCalls.add(new ComposeCall(bucket, target.getName(), List.copyOf(srcNames)));
        byte[] composedBytes = baos.toByteArray();
        long gen = generationSeq.incrementAndGet();
        StoredObject stored = new StoredObject(
                bucket,
                target.getName(),
                composedBytes,
                target.getContentType(),
                target.getMetadata(),
                target.getStorageClass(),
                md5Hex(composedBytes),
                gen);
        map.put(target.getName(), stored);
        return toBlob(stored, false);
    }

    @Override
    public CopyWriter copy(CopyRequest copyRequest) {
        BlobId srcId = copyRequest.getSource();
        StoredObject src = rawObject(srcId.getBucket(), srcId.getName());
        if (src == null) {
            throw new StorageException(404, "No such object: " + srcId.getName());
        }
        BlobInfo targetInfo = copyRequest.getTarget();
        Map<String, StoredObject> targetMap = requireBucketMap(targetInfo.getBucket());
        StorageClass newSc = targetInfo.getStorageClass() != null
                ? targetInfo.getStorageClass()
                : src.storageClass;
        Map<String, String> newMeta = copyRequest.overrideInfo() && targetInfo.getMetadata() != null
                ? targetInfo.getMetadata()
                : src.metadata;
        long gen = generationSeq.incrementAndGet();
        StoredObject copied = new StoredObject(
                targetInfo.getBucket(),
                targetInfo.getName(),
                src.data.clone(),
                src.contentType,
                newMeta,
                newSc,
                src.etag,
                gen);
        targetMap.put(targetInfo.getName(), copied);
        return newCopyWriter(copied);
    }

    @Override
    public StorageOptions getOptions() {
        return httpOptions;
    }

    @Override
    public void close() {}

    // --- Reflection helpers for package-private GCS SDK constructors ---

    private Blob toBlob(StoredObject obj, boolean isDirectory) {
        try {
            BlobInfo.Builder builder = BlobInfo.newBuilder(BlobId.of(obj.bucket, obj.name, obj.generation))
                    .setContentType(obj.contentType)
                    .setMetadata(obj.metadata)
                    .setStorageClass(obj.storageClass);
            Class<?> implClass = builder.getClass();
            Method setSize = implClass.getDeclaredMethod("setSize", Long.class);
            setSize.setAccessible(true);
            setSize.invoke(builder, (long) obj.data.length);
            Method setEtag = implClass.getDeclaredMethod("setEtag", String.class);
            setEtag.setAccessible(true);
            setEtag.invoke(builder, obj.etag);
            if (isDirectory) {
                Method setIsDir = implClass.getDeclaredMethod("setIsDirectory", boolean.class);
                setIsDir.setAccessible(true);
                setIsDir.invoke(builder, true);
            }
            Constructor<Blob> ctor = Blob.class.getDeclaredConstructor(Storage.class, implClass);
            ctor.setAccessible(true);
            return ctor.newInstance(this, builder);
        } catch (ReflectiveOperationException ex) {
            throw new IllegalStateException("Failed to construct Blob in FakeStorage", ex);
        }
    }

    private Bucket toBucket(String name, Map<String, String> labels) {
        try {
            BucketInfo.Builder builder = BucketInfo.newBuilder(name).setLabels(labels);
            Constructor<Bucket> ctor = Bucket.class.getDeclaredConstructor(Storage.class, builder.getClass());
            ctor.setAccessible(true);
            return ctor.newInstance(this, builder);
        } catch (ReflectiveOperationException ex) {
            throw new IllegalStateException("Failed to construct Bucket in FakeStorage", ex);
        }
    }

    private CopyWriter newCopyWriter(StoredObject obj) {
        try {
            StorageObject pb = new StorageObject()
                    .setBucket(obj.bucket)
                    .setName(obj.name)
                    .setSize(java.math.BigInteger.valueOf(obj.data.length))
                    .setStorageClass(obj.storageClass.toString())
                    .setEtag(obj.etag)
                    .setGeneration(obj.generation)
                    .setMetadata(new HashMap<>(obj.metadata));
            StorageRpc.RewriteResponse resp =
                    new StorageRpc.RewriteResponse(null, pb, obj.data.length, true, null, obj.data.length);
            Class<?> retrierClass = Class.forName("com.google.cloud.storage.Retrying$Retrier");
            Class<?> metricsClass = Class.forName("com.google.cloud.storage.StorageMetricsContext");
            Constructor<HttpCopyWriter> ctor = HttpCopyWriter.class.getDeclaredConstructor(
                    HttpStorageOptions.class, StorageRpc.RewriteResponse.class, retrierClass, metricsClass);
            ctor.setAccessible(true);
            return ctor.newInstance(httpOptions, resp, null, null);
        } catch (ReflectiveOperationException ex) {
            throw new IllegalStateException("Failed to construct HttpCopyWriter in FakeStorage", ex);
        }
    }

    private static String extractOptString(Object[] options, String simpleClassName) {
        if (options == null) {
            return null;
        }
        try {
            Method getOpt = Class.forName("com.google.cloud.storage.UnifiedOpts$OptionShim")
                    .getDeclaredMethod("getOpt");
            getOpt.setAccessible(true);
            Field valField = Class.forName("com.google.cloud.storage.UnifiedOpts$RpcOptVal")
                    .getDeclaredField("val");
            valField.setAccessible(true);
            for (Object option : options) {
                Object inner = getOpt.invoke(option);
                if (inner != null && inner.getClass().getSimpleName().equals(simpleClassName)) {
                    Object val = valField.get(inner);
                    return val == null ? null : val.toString();
                }
            }
        } catch (ReflectiveOperationException ex) {
            throw new IllegalStateException("Failed to inspect GCS option", ex);
        }
        return null;
    }

    private static String md5Hex(byte[] data) {
        try {
            byte[] digest = MessageDigest.getInstance("MD5").digest(data);
            StringBuilder sb = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                sb.append(Character.forDigit((b >>> 4) & 0xF, 16));
                sb.append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }

    private static final class SimplePage<T> implements Page<T> {
        private final List<T> items;

        SimplePage(List<T> items) {
            this.items = List.copyOf(items);
        }

        @Override
        public boolean hasNextPage() {
            return false;
        }

        @Override
        public String getNextPageToken() {
            return null;
        }

        @Override
        public Page<T> getNextPage() {
            return null;
        }

        @Override
        public Iterable<T> iterateAll() {
            return items;
        }

        @Override
        public Iterable<T> getValues() {
            return items;
        }
    }

    private static final class FakeReadChannel implements ReadChannel {
        private final byte[] data;
        private int pos = 0;
        private long limit = -1L;
        private boolean open = true;

        FakeReadChannel(byte[] data) {
            this.data = data;
        }

        @Override
        public void seek(long position) throws IOException {
            if (position < 0L) {
                throw new IOException("Negative seek position");
            }
            if (position >= data.length) {
                throw new StorageException(416, "Requested range not satisfiable");
            }
            this.pos = (int) position;
        }

        @Override
        public ReadChannel limit(long limit) {
            this.limit = limit;
            return this;
        }

        @Override
        public long limit() {
            return limit;
        }

        @Override
        public int read(ByteBuffer dst) throws IOException {
            if (!open) {
                throw new IOException("Channel closed");
            }
            long endExclusive = limit >= 0L ? Math.min(limit, (long) data.length) : (long) data.length;
            if (pos >= endExclusive) {
                return -1;
            }
            int len = (int) Math.min(dst.remaining(), endExclusive - pos);
            dst.put(data, pos, len);
            pos += len;
            return len;
        }

        @Override
        public boolean isOpen() {
            return open;
        }

        @Override
        public void close() {
            open = false;
        }

        @Override
        public void setChunkSize(int chunkSize) {}

        @Override
        public RestorableState<ReadChannel> capture() {
            return null;
        }
    }

    // --- Unsupported Storage interface methods not exercised by S3BridgeClient ---

    @Override public Bucket create(BucketInfo bucketInfo, BucketTargetOption... options) { throw new UnsupportedOperationException(); }
    @Override @Deprecated public Blob create(BlobInfo blobInfo, InputStream content, BlobWriteOption... options) { throw new UnsupportedOperationException(); }
    @Override public Blob createFrom(BlobInfo blobInfo, Path path, BlobWriteOption... options) { throw new UnsupportedOperationException(); }
    @Override public Blob createFrom(BlobInfo blobInfo, Path path, int bufferSize, BlobWriteOption... options) { throw new UnsupportedOperationException(); }
    @Override public Blob createFrom(BlobInfo blobInfo, InputStream content, BlobWriteOption... options) { throw new UnsupportedOperationException(); }
    @Override public Blob createFrom(BlobInfo blobInfo, InputStream content, int bufferSize, BlobWriteOption... options) { throw new UnsupportedOperationException(); }
    @Override public Bucket lockRetentionPolicy(BucketInfo bucket, BucketTargetOption... options) { throw new UnsupportedOperationException(); }
    @Override public Blob restore(BlobId blob, BlobRestoreOption... options) { throw new UnsupportedOperationException(); }
    @Override public Bucket update(BucketInfo bucketInfo, BucketTargetOption... options) { throw new UnsupportedOperationException(); }
    @Override public Blob update(BlobInfo blobInfo, BlobTargetOption... options) { throw new UnsupportedOperationException(); }
    @Override public Blob update(BlobInfo blobInfo) { throw new UnsupportedOperationException(); }
    @Override public boolean delete(String bucket, BucketSourceOption... options) { throw new UnsupportedOperationException(); }
    @Override public StorageBatch batch() { throw new UnsupportedOperationException(); }
    @Override public void downloadTo(BlobId blob, Path path, BlobSourceOption... options) { throw new UnsupportedOperationException(); }
    @Override public void downloadTo(BlobId blob, OutputStream outputStream, BlobSourceOption... options) { throw new UnsupportedOperationException(); }
    @Override public WriteChannel writer(BlobInfo blobInfo, BlobWriteOption... options) { throw new UnsupportedOperationException(); }
    @Override public WriteChannel writer(URL signedURL) { throw new UnsupportedOperationException(); }
    @Override public URL signUrl(BlobInfo blobInfo, long duration, TimeUnit unit, SignUrlOption... options) { throw new UnsupportedOperationException(); }
    @Override public PostPolicyV4 generateSignedPostPolicyV4(BlobInfo blobInfo, long duration, TimeUnit unit, PostPolicyV4.PostFieldsV4 fields, PostPolicyV4.PostConditionsV4 conditions, PostPolicyV4Option... options) { throw new UnsupportedOperationException(); }
    @Override public PostPolicyV4 generateSignedPostPolicyV4(BlobInfo blobInfo, long duration, TimeUnit unit, PostPolicyV4.PostConditionsV4 conditions, PostPolicyV4Option... options) { throw new UnsupportedOperationException(); }
    @Override public PostPolicyV4 generateSignedPostPolicyV4(BlobInfo blobInfo, long duration, TimeUnit unit, PostPolicyV4.PostFieldsV4 fields, PostPolicyV4Option... options) { throw new UnsupportedOperationException(); }
    @Override public PostPolicyV4 generateSignedPostPolicyV4(BlobInfo blobInfo, long duration, TimeUnit unit, PostPolicyV4Option... options) { throw new UnsupportedOperationException(); }
    @Override public List<Blob> get(BlobId... blobIds) { throw new UnsupportedOperationException(); }
    @Override public List<Blob> get(Iterable<BlobId> blobIds) { throw new UnsupportedOperationException(); }
    @Override public List<Blob> update(BlobInfo... blobInfos) { throw new UnsupportedOperationException(); }
    @Override public List<Blob> update(Iterable<BlobInfo> blobInfos) { throw new UnsupportedOperationException(); }
    @Override public List<Boolean> delete(BlobId... blobIds) { throw new UnsupportedOperationException(); }
    @Override public List<Boolean> delete(Iterable<BlobId> blobIds) { throw new UnsupportedOperationException(); }
    @Override public Acl getAcl(BlobId blob, Acl.Entity entity) { throw new UnsupportedOperationException(); }
    @Override public boolean deleteAcl(BlobId blob, Acl.Entity entity) { throw new UnsupportedOperationException(); }
    @Override public Acl createAcl(BlobId blob, Acl acl) { throw new UnsupportedOperationException(); }
    @Override public Acl updateAcl(BlobId blob, Acl acl) { throw new UnsupportedOperationException(); }
    @Override public List<Acl> listAcls(BlobId blob) { throw new UnsupportedOperationException(); }
    @Override public Acl getDefaultAcl(String bucket, Acl.Entity entity) { throw new UnsupportedOperationException(); }
    @Override public boolean deleteDefaultAcl(String bucket, Acl.Entity entity) { throw new UnsupportedOperationException(); }
    @Override public Acl createDefaultAcl(String bucket, Acl acl) { throw new UnsupportedOperationException(); }
    @Override public Acl updateDefaultAcl(String bucket, Acl acl) { throw new UnsupportedOperationException(); }
    @Override public List<Acl> listDefaultAcls(String bucket) { throw new UnsupportedOperationException(); }
    @Override public Acl getAcl(String bucket, Acl.Entity entity, BucketSourceOption... options) { throw new UnsupportedOperationException(); }
    @Override public Acl getAcl(String bucket, Acl.Entity entity) { throw new UnsupportedOperationException(); }
    @Override public boolean deleteAcl(String bucket, Acl.Entity entity, BucketSourceOption... options) { throw new UnsupportedOperationException(); }
    @Override public boolean deleteAcl(String bucket, Acl.Entity entity) { throw new UnsupportedOperationException(); }
    @Override public Acl createAcl(String bucket, Acl acl, BucketSourceOption... options) { throw new UnsupportedOperationException(); }
    @Override public Acl createAcl(String bucket, Acl acl) { throw new UnsupportedOperationException(); }
    @Override public Acl updateAcl(String bucket, Acl acl, BucketSourceOption... options) { throw new UnsupportedOperationException(); }
    @Override public Acl updateAcl(String bucket, Acl acl) { throw new UnsupportedOperationException(); }
    @Override public List<Acl> listAcls(String bucket, BucketSourceOption... options) { throw new UnsupportedOperationException(); }
    @Override public List<Acl> listAcls(String bucket) { throw new UnsupportedOperationException(); }
    @Override public HmacKey createHmacKey(ServiceAccount serviceAccount, CreateHmacKeyOption... options) { throw new UnsupportedOperationException(); }
    @Override public Page<HmacKey.HmacKeyMetadata> listHmacKeys(ListHmacKeysOption... options) { throw new UnsupportedOperationException(); }
    @Override public HmacKey.HmacKeyMetadata getHmacKey(String accessId, GetHmacKeyOption... options) { throw new UnsupportedOperationException(); }
    @Override public void deleteHmacKey(HmacKey.HmacKeyMetadata hmacKeyMetadata, DeleteHmacKeyOption... options) { throw new UnsupportedOperationException(); }
    @Override public HmacKey.HmacKeyMetadata updateHmacKeyState(HmacKey.HmacKeyMetadata hmacKeyMetadata, HmacKey.HmacKeyState state, UpdateHmacKeyOption... options) { throw new UnsupportedOperationException(); }
    @Override public Policy getIamPolicy(String bucket, BucketSourceOption... options) { throw new UnsupportedOperationException(); }
    @Override public Policy setIamPolicy(String bucket, Policy policy, BucketSourceOption... options) { throw new UnsupportedOperationException(); }
    @Override public List<Boolean> testIamPermissions(String bucket, List<String> permissions, BucketSourceOption... options) { throw new UnsupportedOperationException(); }
    @Override public ServiceAccount getServiceAccount(String projectId) { throw new UnsupportedOperationException(); }
    @Override public Notification createNotification(String bucket, NotificationInfo notificationInfo) { throw new UnsupportedOperationException(); }
    @Override public Notification getNotification(String bucket, String notification) { throw new UnsupportedOperationException(); }
    @Override public List<Notification> listNotifications(String bucket) { throw new UnsupportedOperationException(); }
    @Override public boolean deleteNotification(String bucket, String notification) { throw new UnsupportedOperationException(); }
    @Override public Blob moveBlob(MoveBlobRequest moveBlobRequest) { throw new UnsupportedOperationException(); }
}
