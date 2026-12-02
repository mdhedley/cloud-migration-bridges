package auth

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"
)

const (
	EnvAuthMode                    = "AUTH_MODE"
	EnvListenAddr                  = "BRIDGE_LISTEN_ADDR"
	EnvAllowNonLoopbackPassthrough = "BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH"
	EnvWorkforceIdentityPoolID     = "WORKFORCE_IDENTITY_POOL_ID"
	EnvWorkloadIdentityPoolID      = "WORKLOAD_IDENTITY_POOL_ID"
	EnvOIDCJWKSURI                 = "OIDC_JWKS_URI"
	EnvOIDCIssuer                  = "OIDC_ISSUER"
	EnvOIDCAudience                = "OIDC_AUDIENCE"
	EnvSTSSessionKMSKeyID          = "STS_SESSION_KMS_KEY_ID"
	EnvGCPSTSEndpoint              = "GCP_STS_ENDPOINT"
	EnvIAMCredentialsEndpoint      = "GCP_IAM_CREDENTIALS_ENDPOINT"
)

// AuthMode selects one of the three canonical bridge authentication modes.
type AuthMode string

const (
	// AuthModeFederatedPrincipal is the default production mode enforcing
	// cryptographic per-principal authentication and federation.
	AuthModeFederatedPrincipal AuthMode = "FEDERATED_PRINCIPAL"
	// AuthModeVerifiedHMACMapping verifies legacy static AWS/Azure HMAC keys
	// and impersonates mapped GCP service accounts.
	AuthModeVerifiedHMACMapping AuthMode = "VERIFIED_HMAC_MAPPING"
	// AuthModeWorkloadPassthrough permits unauthenticated loopback sidecar
	// calls using the pod's workload ADC identity.
	AuthModeWorkloadPassthrough AuthMode = "WORKLOAD_PASSTHROUGH"
)

// Valid reports whether m is one of the three canonical AuthMode values.
func (m AuthMode) Valid() bool {
	switch m {
	case AuthModeFederatedPrincipal, AuthModeVerifiedHMACMapping, AuthModeWorkloadPassthrough:
		return true
	default:
		return false
	}
}

// ParseAuthMode parses raw case-insensitively. Empty input defaults to
// AuthModeFederatedPrincipal; unknown values fail closed with ErrInvalidAuthMode.
func ParseAuthMode(raw string) (AuthMode, error) {
	trimmed := strings.ToUpper(strings.TrimSpace(raw))
	if trimmed == "" {
		return AuthModeFederatedPrincipal, nil
	}
	m := AuthMode(trimmed)
	if !m.Valid() {
		return "", fmt.Errorf("%w: %q (expected %s, %s, or %s)",
			ErrInvalidAuthMode, raw, AuthModeFederatedPrincipal, AuthModeVerifiedHMACMapping, AuthModeWorkloadPassthrough)
	}
	return m, nil
}

// Config captures parsed authentication mode and identity provider configuration.
type Config struct {
	Mode                        AuthMode
	ListenAddr                  string
	AllowNonLoopbackPassthrough bool
	WorkforceIdentityPoolID     string
	WorkloadIdentityPoolID      string
	OIDCJWKSURI                 string
	OIDCIssuer                  string
	OIDCAudiences               []string
	STSSessionKMSKeyID          string
	GCPSTSEndpoint              string
	IAMCredentialsEndpoint      string
}

// ConfigFromEnv parses auth configuration from the process environment.
func ConfigFromEnv() (Config, error) {
	return ConfigFromLookup(os.LookupEnv)
}

// ConfigFromLookup parses auth configuration via lookup and enforces the
// strict WORKLOAD_PASSTHROUGH loopback listen-address guard.
func ConfigFromLookup(lookup func(string) (string, bool)) (Config, error) {
	cfg := Config{
		Mode: AuthModeFederatedPrincipal,
	}
	if lookup == nil {
		return cfg, nil
	}

	if raw, ok := lookup(EnvAuthMode); ok && strings.TrimSpace(raw) != "" {
		m, err := ParseAuthMode(raw)
		if err != nil {
			return Config{}, err
		}
		cfg.Mode = m
	}
	if raw, ok := lookup(EnvListenAddr); ok {
		cfg.ListenAddr = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvAllowNonLoopbackPassthrough); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("auth: invalid boolean for %s=%q: %w", EnvAllowNonLoopbackPassthrough, raw, err)
		}
		cfg.AllowNonLoopbackPassthrough = v
	}
	if raw, ok := lookup(EnvWorkforceIdentityPoolID); ok {
		cfg.WorkforceIdentityPoolID = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvWorkloadIdentityPoolID); ok {
		cfg.WorkloadIdentityPoolID = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvOIDCJWKSURI); ok {
		cfg.OIDCJWKSURI = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvOIDCIssuer); ok {
		cfg.OIDCIssuer = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvOIDCAudience); ok && strings.TrimSpace(raw) != "" {
		for _, part := range strings.Split(raw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				cfg.OIDCAudiences = append(cfg.OIDCAudiences, p)
			}
		}
	}
	if raw, ok := lookup(EnvSTSSessionKMSKeyID); ok {
		cfg.STSSessionKMSKeyID = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvGCPSTSEndpoint); ok {
		cfg.GCPSTSEndpoint = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvIAMCredentialsEndpoint); ok {
		cfg.IAMCredentialsEndpoint = strings.TrimSpace(raw)
	}

	if cfg.ListenAddr != "" || cfg.Mode == AuthModeWorkloadPassthrough {
		if err := ValidateListenAddr(cfg.Mode, cfg.ListenAddr, cfg.AllowNonLoopbackPassthrough); err != nil {
			return Config{}, err
		}
	}
	return cfg, nil
}

// IsLoopbackListenAddr reports whether listenAddr binds strictly to a loopback
// interface (127.0.0.0/8, ::1, ::ffff:127.0.0.0/104, or exact "localhost").
// Empty addresses, wildcard binds (":8081", "0.0.0.0:8081", "[::]:8081"),
// private/public IPs, zoned IPv6 addresses, and arbitrary hostnames return false.
func IsLoopbackListenAddr(listenAddr string) (bool, error) {
	addr := strings.TrimSpace(listenAddr)
	if addr == "" {
		return false, nil
	}

	var host string
	if h, port, err := net.SplitHostPort(addr); err == nil {
		if port != "" {
			if err := validatePort(port); err != nil {
				return false, err
			}
		}
		host = h
	} else {
		// Might be a bare host (e.g. "127.0.0.1", "::1", "localhost", "0.0.0.0").
		if strings.HasPrefix(addr, "[") {
			if !strings.HasSuffix(addr, "]") {
				return false, fmt.Errorf("%w: %q", ErrInvalidListenAddr, listenAddr)
			}
			host = addr[1 : len(addr)-1]
			if _, parseErr := netip.ParseAddr(host); parseErr != nil {
				return false, fmt.Errorf("%w: %q", ErrInvalidListenAddr, listenAddr)
			}
		} else if strings.Count(addr, ":") >= 2 {
			// Bare IPv6 address must parse cleanly; rejects "127.0.0.1:8081:9999".
			if _, parseErr := netip.ParseAddr(addr); parseErr != nil {
				return false, fmt.Errorf("%w: %q", ErrInvalidListenAddr, listenAddr)
			}
			host = addr
		} else if strings.Contains(addr, ":") {
			return false, fmt.Errorf("%w: %q", ErrInvalidListenAddr, listenAddr)
		} else {
			host = addr
		}
	}

	if host == "" {
		// Wildcard bind (e.g. ":8081").
		return false, nil
	}
	if strings.EqualFold(host, "localhost") {
		return true, nil
	}

	ip, err := netip.ParseAddr(host)
	if err != nil {
		// Non-IP hostname other than exact "localhost" is never treated as loopback.
		return false, nil
	}
	if ip.Zone() != "" {
		return false, nil
	}
	return ip.Unmap().IsLoopback(), nil
}

func validatePort(port string) error {
	if strings.Contains(port, ":") {
		return fmt.Errorf("%w: invalid port %q", ErrInvalidListenAddr, port)
	}
	if n, err := strconv.Atoi(port); err == nil {
		if n < 0 || n > 65535 {
			return fmt.Errorf("%w: port out of range %q", ErrInvalidListenAddr, port)
		}
		return nil
	}
	// Allow valid alphanumeric/hyphen service port names, reject whitespace/control.
	for i := 0; i < len(port); i++ {
		c := port[i]
		isValid := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-'
		if !isValid {
			return fmt.Errorf("%w: invalid port %q", ErrInvalidListenAddr, port)
		}
	}
	return nil
}

// ValidateListenAddr enforces the fatal startup guard refusing
// AUTH_MODE=WORKLOAD_PASSTHROUGH on non-loopback listen addresses unless
// allowNonLoopback (BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true) is set.
func ValidateListenAddr(mode AuthMode, listenAddr string, allowNonLoopback bool) error {
	if mode != "" && !mode.Valid() {
		return fmt.Errorf("%w: %q", ErrInvalidAuthMode, mode)
	}
	isLoopback, err := IsLoopbackListenAddr(listenAddr)
	if err != nil {
		return err
	}
	if mode == AuthModeWorkloadPassthrough && !isLoopback && !allowNonLoopback {
		return fmt.Errorf(
			"%w: listen_addr=%q; bind to 127.0.0.1:<port> or [::1]:<port> for sidecar loopback, switch to AUTH_MODE=FEDERATED_PRINCIPAL, or explicitly set %s=true",
			ErrNonLoopbackPassthrough, listenAddr, EnvAllowNonLoopbackPassthrough,
		)
	}
	return nil
}

// IsLoopbackRequest reports whether r originated strictly from a loopback
// RemoteAddr without any non-loopback X-Forwarded-For hop. Spoofable Host
// headers are ignored.
func IsLoopbackRequest(r *http.Request) bool {
	if r == nil || strings.TrimSpace(r.RemoteAddr) == "" {
		return false
	}
	for _, rawXFF := range r.Header.Values("X-Forwarded-For") {
		for _, part := range strings.Split(rawXFF, ",") {
			trimmed := strings.TrimSpace(part)
			if trimmed == "" {
				continue
			}
			if !isLoopbackIPOnly(trimmed) {
				return false
			}
		}
	}
	return isLoopbackHostOrAddr(r.RemoteAddr)
}

func isLoopbackIPOnly(raw string) bool {
	host := strings.TrimSpace(raw)
	if host == "" {
		return false
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	} else if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || ip.Zone() != "" {
		return false
	}
	return ip.Unmap().IsLoopback()
}

func isLoopbackHostOrAddr(addr string) bool {
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" {
		return false
	}
	host := trimmed
	if h, _, err := net.SplitHostPort(trimmed); err == nil {
		host = h
	} else if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
		host = trimmed[1 : len(trimmed)-1]
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || ip.Zone() != "" {
		return false
	}
	return ip.Unmap().IsLoopback()
}
