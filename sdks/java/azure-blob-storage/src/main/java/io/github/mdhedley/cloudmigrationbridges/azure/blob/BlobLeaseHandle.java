package io.github.mdhedley.cloudmigrationbridges.azure.blob;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** In-process Azure Blob lease handle supporting acquire, renew, change, and release. */
public final class BlobLeaseHandle {
    private final String container;
    private final String blobName;
    private String leaseId;
    private boolean active;
    private long expiresAtNanos;

    public BlobLeaseHandle(String container, String blobName) {
        this(container, blobName, UUID.randomUUID().toString());
    }

    public BlobLeaseHandle(String container, String blobName, String leaseId) {
        this.container = Objects.requireNonNull(container, "container must not be null");
        this.blobName = Objects.requireNonNull(blobName, "blobName must not be null");
        this.leaseId = (leaseId == null || leaseId.isBlank()) ? UUID.randomUUID().toString() : leaseId;
        this.active = false;
        this.expiresAtNanos = 0L;
    }

    public String container() {
        return container;
    }

    public String blobName() {
        return blobName;
    }

    public String leaseId() {
        return leaseId;
    }

    public boolean isActive() {
        if (!active) {
            return false;
        }
        if (expiresAtNanos == Long.MAX_VALUE) {
            return true;
        }
        if (System.nanoTime() >= expiresAtNanos) {
            active = false;
            return false;
        }
        return true;
    }

    public String acquire(int leaseDurationSeconds) {
        validateDuration(leaseDurationSeconds);
        if (isActive()) {
            throw new AzureBlobBridgeException("LeaseAlreadyPresent", "Lease already present", 409);
        }
        this.active = true;
        this.expiresAtNanos = computeExpiry(leaseDurationSeconds);
        return this.leaseId;
    }

    public void renew(int leaseDurationSeconds) {
        validateDuration(leaseDurationSeconds);
        if (!isActive()) {
            throw new AzureBlobBridgeException("LeaseNotPresentWithLeaseOperation", "No active lease", 409);
        }
        this.expiresAtNanos = computeExpiry(leaseDurationSeconds);
    }

    public String change(String proposedLeaseId) {
        if (proposedLeaseId == null || proposedLeaseId.isBlank()) {
            throw new AzureBlobBridgeException("InvalidHeaderValue", "proposedLeaseId must not be blank", 400);
        }
        if (!isActive()) {
            throw new AzureBlobBridgeException("LeaseNotPresentWithLeaseOperation", "No active lease", 409);
        }
        this.leaseId = proposedLeaseId;
        return this.leaseId;
    }

    public void release() {
        if (!isActive()) {
            throw new AzureBlobBridgeException("LeaseNotPresentWithLeaseOperation", "No active lease", 409);
        }
        this.active = false;
    }

    private static void validateDuration(int leaseDurationSeconds) {
        if (leaseDurationSeconds != -1 && (leaseDurationSeconds < 15 || leaseDurationSeconds > 60)) {
            throw new AzureBlobBridgeException(
                    "InvalidHeaderValue", "leaseDurationSeconds must be -1 or between 15 and 60", 400);
        }
    }

    private static long computeExpiry(int leaseDurationSeconds) {
        return leaseDurationSeconds == -1
                ? Long.MAX_VALUE
                : System.nanoTime() + TimeUnit.SECONDS.toNanos(leaseDurationSeconds);
    }
}
