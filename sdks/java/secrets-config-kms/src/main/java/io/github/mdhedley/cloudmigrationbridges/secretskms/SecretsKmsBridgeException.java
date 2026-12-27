package io.github.mdhedley.cloudmigrationbridges.secretskms;

import com.google.api.gax.rpc.AlreadyExistsException;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.InvalidArgumentException;
import com.google.api.gax.rpc.NotFoundException;
import com.google.api.gax.rpc.PermissionDeniedException;
import com.google.api.gax.rpc.StatusCode;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/** Typed domain exception for Stage 2 Secrets Manager, SSM, KMS, Key Vault &amp; App Config operations. */
public class SecretsKmsBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final String code;
    private final int statusCode;

    public SecretsKmsBridgeException(String code, String message, int statusCode) {
        super(code + ": " + message);
        this.code = code;
        this.statusCode = statusCode;
    }

    public SecretsKmsBridgeException(String code, String message, int statusCode, Throwable cause) {
        super(code + ": " + message, cause);
        this.code = code;
        this.statusCode = statusCode;
    }

    public String code() {
        return code;
    }

    public int statusCode() {
        return statusCode;
    }

    /**
     * Maps GAX/gRPC exceptions into {@link SecretsKmsBridgeException} for domain protocol errors,
     * while preserving {@link PermissionDeniedException} propagation directly.
     */
    public static RuntimeException mapGaxException(Throwable t, String service) {
        if (t instanceof SecretsKmsBridgeException sbe) {
            return sbe;
        }
        if (t instanceof PermissionDeniedException pde) {
            return pde;
        }
        String svc = service == null ? "secretsmanager" : service;
        if (t instanceof NotFoundException nfe) {
            return mapNotFound(nfe.getMessage(), svc, nfe);
        }
        if (t instanceof AlreadyExistsException aee) {
            return mapAlreadyExists(aee.getMessage(), svc, aee);
        }
        if (t instanceof InvalidArgumentException iae && "kms".equals(svc)) {
            return new SecretsKmsBridgeException("InvalidCiphertextException", iae.getMessage(), 400, iae);
        }
        if (t instanceof ApiException api) {
            StatusCode.Code grpcCode = api.getStatusCode().getCode();
            return switch (grpcCode) {
                case NOT_FOUND -> mapNotFound(api.getMessage(), svc, api);
                case ALREADY_EXISTS -> mapAlreadyExists(api.getMessage(), svc, api);
                case INVALID_ARGUMENT -> "kms".equals(svc)
                        ? new SecretsKmsBridgeException("InvalidCiphertextException", api.getMessage(), 400, api)
                        : api;
                default -> api;
            };
        }
        if (t instanceof StatusRuntimeException sre) {
            Status.Code grpcCode = sre.getStatus().getCode();
            String msg = sre.getMessage() == null ? grpcCode.name() : sre.getMessage();
            return switch (grpcCode) {
                case NOT_FOUND -> mapNotFound(msg, svc, sre);
                case ALREADY_EXISTS -> mapAlreadyExists(msg, svc, sre);
                case INVALID_ARGUMENT -> "kms".equals(svc)
                        ? new SecretsKmsBridgeException("InvalidCiphertextException", msg, 400, sre)
                        : sre;
                default -> sre;
            };
        }
        if (t instanceof RuntimeException re) {
            return re;
        }
        return new RuntimeException(t);
    }

    private static SecretsKmsBridgeException mapNotFound(String message, String service, Throwable cause) {
        String msg = message == null ? "Resource not found" : message;
        return switch (service) {
            case "ssm" -> new SecretsKmsBridgeException("ParameterNotFound", msg, 404, cause);
            case "keyvault" -> new SecretsKmsBridgeException("SecretNotFound", msg, 404, cause);
            case "keyvault_key" -> new SecretsKmsBridgeException("KeyNotFound", msg, 404, cause);
            case "appconfig" -> new SecretsKmsBridgeException("NotFound", msg, 404, cause);
            default -> new SecretsKmsBridgeException("ResourceNotFoundException", msg, 400, cause);
        };
    }

    private static SecretsKmsBridgeException mapAlreadyExists(String message, String service, Throwable cause) {
        String msg = message == null ? "Resource already exists" : message;
        return switch (service) {
            case "ssm" -> new SecretsKmsBridgeException("ParameterAlreadyExists", msg, 400, cause);
            case "secretsmanager" -> new SecretsKmsBridgeException("ResourceExistsException", msg, 400, cause);
            default -> new SecretsKmsBridgeException("AlreadyExists", msg, 409, cause);
        };
    }
}
