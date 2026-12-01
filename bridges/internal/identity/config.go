package identity

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

const (
	DefaultListenAddr               = "127.0.0.1:8094"
	DefaultIdentityToolkitEndpoint  = "https://identitytoolkit.googleapis.com"
	DefaultSecureTokenEndpoint      = "https://securetoken.googleapis.com"
	DefaultClaimsOverflowMaxBytes   = 950
	HardClaimsOverflowCeilingBytes  = 1000
	DefaultClaimsOverflowCollection = "_bridge_idp_claims"
	DefaultE2EPoolID                = "us-east-1_E2EPool01"
	DefaultE2EClientID              = "e2e-client-id"
	DefaultE2EUser                  = "alice@corp.com"
	DefaultE2EPassword              = "E2e-Pass-1234!"

	EnvIdentityToolkitEndpoint  = "IDENTITY_TOOLKIT_ENDPOINT"
	EnvSecureTokenEndpoint      = "SECURE_TOKEN_ENDPOINT"
	EnvOIDCPublicIssuerBase     = "OIDC_PUBLIC_ISSUER_BASE"
	EnvEntraAuthorityEndpoint   = "ENTRA_AUTHORITY_ENDPOINT"
	EnvClaimsOverflowMaxBytes   = "CLAIMS_OVERFLOW_MAX_BYTES"
	EnvClaimsOverflowCollection = "CLAIMS_OVERFLOW_COLLECTION"
	EnvAllowSRPChallenge        = "BRIDGE_ALLOW_SRP_CHALLENGE"
	EnvSeedE2ETopology          = "BRIDGE_SEED_E2E_TOPOLOGY"
	EnvE2ECognitoUser           = "E2E_COGNITO_USER"
	EnvE2ECognitoPassword       = "E2E_COGNITO_PASSWORD"
	EnvE2ECognitoPoolID         = "E2E_COGNITO_POOL_ID"
	EnvE2ECognitoClientID       = "E2E_COGNITO_CLIENT_ID"
	EnvBootstrapUsersJSON       = "BOOTSTRAP_USERS_JSON"
	EnvRSAPrivateKeyPEM         = "RSA_PRIVATE_KEY_PEM"
	EnvMigrationHookURL         = "MIGRATION_HOOK_URL"
	EnvMigrationHookSecret      = "MIGRATION_HOOK_SECRET"
	EnvFirestoreDatabaseID      = "FIRESTORE_DATABASE_ID"
)

// BootstrapUser configures a pre-seeded user record for dev/E2E topologies.
type BootstrapUser struct {
	Username      string            `json:"username"`
	Email         string            `json:"email"`
	Password      string            `json:"password"`
	Sub           string            `json:"sub,omitempty"`
	DisplayName   string            `json:"displayName,omitempty"`
	TenantID      string            `json:"tenantId,omitempty"`
	PhoneNumber   string            `json:"phoneNumber,omitempty"`
	Groups        []string          `json:"groups,omitempty"`
	Attributes    map[string]string `json:"attributes,omitempty"`
	EmailVerified *bool             `json:"emailVerified,omitempty"`
	Disabled      bool              `json:"disabled,omitempty"`
}

// Config holds runtime configuration for the identity-cognito-entra bridge.
type Config struct {
	ProjectID                string
	HasExplicitProjectID     bool
	StoreDriver              string
	Region                   string
	ListenAddr               string
	IdentityToolkitEndpoint  string
	SecureTokenEndpoint      string
	TargetingMockGCP         bool
	OIDCPublicIssuerBase     string
	EntraAuthorityEndpoint   string
	ClaimsOverflowMaxBytes   int
	ClaimsOverflowCollection string
	FirestoreEmulatorHost    string
	FirestoreDatabaseID      string
	AllowSRPChallenge        bool
	AutoProvisionDev         bool
	SeedE2ETopology          bool
	DefaultPoolID            string
	DefaultClientID          string
	RSAPrivateKeyPEM         string
	MigrationHookURL         string
	MigrationHookSecret      string
	BootstrapUsers           []BootstrapUser
	SchemaMode               codec.SchemaMode
}

// LoadConfig builds Config from bridgecore.Config and process environment variables.
func LoadConfig(base bridgecore.Config) (Config, error) {
	return LoadConfigFromLookup(base, os.LookupEnv)
}

// LoadConfigFromLookup builds Config using lookup (testable without mutating env).
func LoadConfigFromLookup(base bridgecore.Config, lookup func(string) (string, bool)) (Config, error) {
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}

	hasExplicitProjectID := strings.TrimSpace(base.GCPProjectID) != ""
	projectID := strings.TrimSpace(base.GCPProjectID)
	if projectID == "" {
		projectID = "demo-project"
	}
	storeDriver := ""
	if raw, ok := lookup("BRIDGE_STORE_DRIVER"); ok {
		storeDriver = strings.ToLower(strings.TrimSpace(raw))
	}
	region := strings.TrimSpace(base.GCPRegion)
	if region == "" {
		region = "us-central1"
	}
	listenAddr := strings.TrimSpace(base.ListenAddr)
	if listenAddr == "" {
		listenAddr = DefaultListenAddr
	}

	mockEndpoint, hasMockGCP := base.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP)

	idEndpoint := ""
	if raw, ok := lookup(EnvIdentityToolkitEndpoint); ok {
		idEndpoint = strings.TrimSpace(raw)
	}
	if idEndpoint == "" && hasMockGCP {
		idEndpoint = mockEndpoint
	}
	if idEndpoint == "" {
		idEndpoint = DefaultIdentityToolkitEndpoint
	}
	idEndpoint = normalizeHTTPURL(idEndpoint)

	targetingMockGCP := hasMockGCP && (idEndpoint == normalizeHTTPURL(mockEndpoint))

	stEndpoint := ""
	if raw, ok := lookup(EnvSecureTokenEndpoint); ok {
		stEndpoint = strings.TrimSpace(raw)
	}
	if stEndpoint == "" && hasMockGCP {
		stEndpoint = mockEndpoint
	}
	if stEndpoint == "" {
		stEndpoint = DefaultSecureTokenEndpoint
	}
	stEndpoint = normalizeHTTPURL(stEndpoint)

	issuerBase := ""
	if raw, ok := lookup(EnvOIDCPublicIssuerBase); ok {
		issuerBase = strings.TrimSpace(raw)
	}
	if issuerBase == "" {
		issuerBase = defaultIssuerBaseFromListen(listenAddr)
	}
	issuerBase = normalizeHTTPURL(issuerBase)

	entraAuthority := issuerBase
	if raw, ok := lookup(EnvEntraAuthorityEndpoint); ok && strings.TrimSpace(raw) != "" {
		entraAuthority = normalizeHTTPURL(raw)
	}

	maxBytes := DefaultClaimsOverflowMaxBytes
	if raw, ok := lookup(EnvClaimsOverflowMaxBytes); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || v <= 0 || v > HardClaimsOverflowCeilingBytes {
			return Config{}, fmt.Errorf("identity: %s must be an integer in [1, %d], got %q", EnvClaimsOverflowMaxBytes, HardClaimsOverflowCeilingBytes, raw)
		}
		maxBytes = v
	}

	overflowColl := DefaultClaimsOverflowCollection
	if raw, ok := lookup(EnvClaimsOverflowCollection); ok && strings.TrimSpace(raw) != "" {
		overflowColl = strings.TrimSpace(raw)
	}

	allowSRP := false
	if raw, ok := lookup(EnvAllowSRPChallenge); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("identity: invalid %s=%q: %w", EnvAllowSRPChallenge, raw, err)
		}
		allowSRP = v
	}

	seedE2E := false
	if raw, ok := lookup(EnvSeedE2ETopology); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("identity: invalid %s=%q: %w", EnvSeedE2ETopology, raw, err)
		}
		seedE2E = v
	}

	defaultPoolID := DefaultE2EPoolID
	if raw, ok := lookup(EnvE2ECognitoPoolID); ok && strings.TrimSpace(raw) != "" {
		defaultPoolID = strings.TrimSpace(raw)
	}
	defaultClientID := DefaultE2EClientID
	if raw, ok := lookup(EnvE2ECognitoClientID); ok && strings.TrimSpace(raw) != "" {
		defaultClientID = strings.TrimSpace(raw)
	}

	var bootstrapUsers []BootstrapUser
	if raw, ok := lookup(EnvBootstrapUsersJSON); ok && strings.TrimSpace(raw) != "" {
		if err := json.Unmarshal([]byte(raw), &bootstrapUsers); err != nil {
			return Config{}, fmt.Errorf("identity: invalid %s JSON: %w", EnvBootstrapUsersJSON, err)
		}
	}

	e2eUser, hasE2EUser := lookup(EnvE2ECognitoUser)
	e2ePass, hasE2EPass := lookup(EnvE2ECognitoPassword)
	e2eUser = strings.TrimSpace(e2eUser)
	e2ePass = strings.TrimSpace(e2ePass)
	if base.CPGuard.AutoProvisionDev || seedE2E || (hasE2EUser && e2eUser != "") {
		if e2eUser == "" {
			e2eUser = DefaultE2EUser
		}
		if e2ePass == "" && !hasE2EPass {
			e2ePass = DefaultE2EPassword
		}
		if e2ePass != "" && !hasBootstrapUser(bootstrapUsers, e2eUser) {
			verified := true
			bootstrapUsers = append(bootstrapUsers, BootstrapUser{
				Username:      e2eUser,
				Email:         e2eUser,
				Password:      e2ePass,
				DisplayName:   "Alice Corp",
				EmailVerified: &verified,
			})
		}
	}

	rsaPEM := ""
	if raw, ok := lookup(EnvRSAPrivateKeyPEM); ok {
		rsaPEM = strings.TrimSpace(raw)
	}
	hookURL := ""
	if raw, ok := lookup(EnvMigrationHookURL); ok {
		hookURL = strings.TrimSpace(raw)
	}
	hookSecret := ""
	if raw, ok := lookup(EnvMigrationHookSecret); ok {
		hookSecret = strings.TrimSpace(raw)
	}

	fsEmulator := strings.TrimSpace(base.Emulators.Firestore)
	if fsEmulator == "" {
		if raw, ok := lookup(gcpclient.EnvFirestoreEmulator); ok {
			fsEmulator = strings.TrimSpace(raw)
		}
	}
	fsDB := "(default)"
	if raw, ok := lookup(EnvFirestoreDatabaseID); ok && strings.TrimSpace(raw) != "" {
		fsDB = strings.TrimSpace(raw)
	}

	schemaMode := base.SchemaMode
	if schemaMode == "" {
		schemaMode = codec.SchemaModeBilingualNative
	}

	return Config{
		ProjectID:                projectID,
		HasExplicitProjectID:     hasExplicitProjectID,
		StoreDriver:              storeDriver,
		Region:                   region,
		ListenAddr:               listenAddr,
		IdentityToolkitEndpoint:  idEndpoint,
		SecureTokenEndpoint:      stEndpoint,
		TargetingMockGCP:         targetingMockGCP,
		OIDCPublicIssuerBase:     issuerBase,
		EntraAuthorityEndpoint:   entraAuthority,
		ClaimsOverflowMaxBytes:   maxBytes,
		ClaimsOverflowCollection: overflowColl,
		FirestoreEmulatorHost:    fsEmulator,
		FirestoreDatabaseID:      fsDB,
		AllowSRPChallenge:        allowSRP,
		AutoProvisionDev:         base.CPGuard.AutoProvisionDev,
		SeedE2ETopology:          seedE2E,
		DefaultPoolID:            defaultPoolID,
		DefaultClientID:          defaultClientID,
		RSAPrivateKeyPEM:         rsaPEM,
		MigrationHookURL:         hookURL,
		MigrationHookSecret:      hookSecret,
		BootstrapUsers:           bootstrapUsers,
		SchemaMode:               schemaMode,
	}, nil
}

func hasBootstrapUser(users []BootstrapUser, identifier string) bool {
	for _, u := range users {
		if strings.EqualFold(strings.TrimSpace(u.Email), identifier) ||
			strings.EqualFold(strings.TrimSpace(u.Username), identifier) {
			return true
		}
	}
	return false
}

func defaultIssuerBaseFromListen(addr string) string {
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" {
		return "http://" + DefaultListenAddr
	}
	if strings.HasPrefix(trimmed, ":") {
		return "http://127.0.0.1" + trimmed
	}
	if strings.HasPrefix(trimmed, "0.0.0.0:") {
		return "http://127.0.0.1:" + strings.TrimPrefix(trimmed, "0.0.0.0:")
	}
	return "http://" + trimmed
}

func normalizeHTTPURL(raw string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return ""
	}
	if !strings.HasPrefix(trimmed, "http://") && !strings.HasPrefix(trimmed, "https://") {
		return "https://" + trimmed
	}
	return trimmed
}

type hmacKeyEnvEntry struct {
	KeyID                string `json:"keyId"`
	Secret               string `json:"secret"`
	TargetServiceAccount string `json:"targetServiceAccount,omitempty"`
	PrincipalLabel       string `json:"principalLabel,omitempty"`
	Cloud                string `json:"cloud,omitempty"`
}

func inferHMACCloud(keyID, declared string) auth.Cloud {
	switch strings.ToLower(strings.TrimSpace(declared)) {
	case "aws":
		return auth.CloudAWS
	case "azure":
		return auth.CloudAzure
	}
	if strings.HasPrefix(keyID, "AKIA") || strings.HasPrefix(keyID, "ASIA") {
		return auth.CloudAWS
	}
	return auth.CloudAzure
}

// SecretProviderFromEnv loads AWS SigV4 (AKIA/ASIA) HMAC verification secrets
// from process environment variables.
func SecretProviderFromEnv() (auth.SecretVerifierProvider, error) {
	return SecretProviderFromLookup(os.LookupEnv)
}

// SecretProviderFromLookup loads HMAC verification secrets using lookup.
func SecretProviderFromLookup(lookup func(string) (string, bool)) (auth.SecretVerifierProvider, error) {
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	var records []*auth.HMACKeyRecord

	if rawVal, ok := lookup("BRIDGE_HMAC_KEYS_JSON"); ok {
		if raw := strings.TrimSpace(rawVal); raw != "" {
			var list []hmacKeyEnvEntry
			var byID map[string]hmacKeyEnvEntry
			var strMap map[string]string
			switch {
			case json.Unmarshal([]byte(raw), &list) == nil:
				for _, item := range list {
					kid := strings.TrimSpace(item.KeyID)
					if kid != "" && item.Secret != "" {
						records = append(records, &auth.HMACKeyRecord{
							KeyID:                kid,
							Secret:               []byte(item.Secret),
							TargetServiceAccount: item.TargetServiceAccount,
							PrincipalLabel:       item.PrincipalLabel,
							Cloud:                inferHMACCloud(kid, item.Cloud),
						})
					}
				}
			case json.Unmarshal([]byte(raw), &byID) == nil:
				for k, item := range byID {
					kid := strings.TrimSpace(item.KeyID)
					if kid == "" {
						kid = strings.TrimSpace(k)
					}
					if kid != "" && item.Secret != "" {
						records = append(records, &auth.HMACKeyRecord{
							KeyID:                kid,
							Secret:               []byte(item.Secret),
							TargetServiceAccount: item.TargetServiceAccount,
							PrincipalLabel:       item.PrincipalLabel,
							Cloud:                inferHMACCloud(kid, item.Cloud),
						})
					}
				}
			default:
				if err := json.Unmarshal([]byte(raw), &strMap); err != nil {
					return nil, fmt.Errorf("identity: invalid BRIDGE_HMAC_KEYS_JSON: %w", err)
				}
				for k, sec := range strMap {
					kid := strings.TrimSpace(k)
					if kid != "" && sec != "" {
						records = append(records, &auth.HMACKeyRecord{
							KeyID:  kid,
							Secret: []byte(sec),
							Cloud:  inferHMACCloud(kid, ""),
						})
					}
				}
			}
		}
	}

	if rawAKID, ok1 := lookup("AWS_ACCESS_KEY_ID"); ok1 {
		if rawSec, ok2 := lookup("AWS_SECRET_ACCESS_KEY"); ok2 {
			akid := strings.TrimSpace(rawAKID)
			secret := strings.TrimSpace(rawSec)
			if akid != "" && secret != "" {
				records = append(records, &auth.HMACKeyRecord{
					KeyID:  akid,
					Secret: []byte(secret),
					Cloud:  auth.CloudAWS,
				})
			}
		}
	}

	if len(records) == 0 {
		return nil, nil
	}
	static := auth.NewStaticSecretProvider(records...)
	cached, err := auth.NewCachedSecretProvider(static, 60*time.Second, nil)
	if err != nil {
		_ = static.Close()
		return nil, err
	}
	return cached, nil
}
