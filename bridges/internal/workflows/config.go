package workflows

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

const (
	EnvWorkflowsEndpoint      = "WORKFLOWS_ENDPOINT"
	EnvWorkflowsAdminEndpoint = "WORKFLOWS_ADMIN_ENDPOINT"
	EnvCloudTasksEndpoint     = "CLOUD_TASKS_ENDPOINT"
	EnvWorkflowCatalogJSON    = "SFN_WORKFLOW_CATALOG_JSON"
	EnvTaskTokenSecret        = "SFN_TASK_TOKEN_SECRET"
	EnvTaskTokenTTL           = "SFN_TASK_TOKEN_TTL"
	EnvIdempotencyTTL         = "SFN_IDEMPOTENCY_TTL"
	EnvSyncExecutionTimeout   = "SFN_SYNC_EXECUTION_TIMEOUT"

	DefaultTaskTokenTTL         = 365 * 24 * time.Hour
	DefaultIdempotencyTTL       = 90 * 24 * time.Hour
	DefaultSyncExecutionTimeout = 5 * time.Minute
)

// CatalogWorkflow describes an optional pre-configured Step Functions state machine.
type CatalogWorkflow struct {
	StateMachineARN string `json:"stateMachineArn"`
	Name            string `json:"name"`
	Definition      string `json:"definition,omitempty"`
	RoleARN         string `json:"roleArn,omitempty"`
	Type            string `json:"type,omitempty"`
	GCPWorkflowName string `json:"gcpWorkflowName,omitempty"`
}

// Config holds runtime configuration for the workflows-stepfunctions bridge.
type Config struct {
	ProjectID              string
	Region                 string
	AWSAccountID           string
	DefaultAWSRegion       string
	WorkflowsEndpoint      string
	WorkflowsAdminEndpoint string
	CloudTasksEndpoint     string
	TargetingMockGCP       bool
	TaskTokenSecret        []byte
	TaskTokenTTL           time.Duration
	IdempotencyTTL         time.Duration
	SyncExecutionTimeout   time.Duration
	WorkflowCatalog        map[string]CatalogWorkflow
	SchemaMode             codec.SchemaMode
}

// WorkflowTarget represents a resolved AWS ARN / Azure workflow mapped to Cloud Workflows.
type WorkflowTarget struct {
	StateMachineARN string
	WorkflowName    string
	ProjectID       string
	Region          string
	AWSRegion       string
	AWSAccountID    string
	GCPWorkflowPath string // projects/{p}/locations/{l}/workflows/{wfName}
}

// ExecutionRef represents a parsed Step Functions execution ARN.
type ExecutionRef struct {
	ExecutionARN    string
	StateMachineARN string
	WorkflowName    string
	ExecutionName   string
	AWSRegion       string
	AWSAccountID    string
	IsExpress       bool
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

	projectID := strings.TrimSpace(base.GCPProjectID)
	if projectID == "" {
		projectID = "demo-project"
	}
	region := strings.TrimSpace(base.GCPRegion)
	if region == "" {
		region = "us-central1"
	}
	awsAcct := strings.TrimSpace(base.STS.AWSAccountID)
	if awsAcct == "" {
		awsAcct = "000000000000"
	}

	mockEndpoint, hasMockGCP := base.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP)

	wfEndpoint := ""
	if raw, ok := lookup(EnvWorkflowsEndpoint); ok {
		wfEndpoint = strings.TrimSpace(raw)
	}
	if wfEndpoint == "" && hasMockGCP {
		wfEndpoint = mockEndpoint
	}
	if wfEndpoint == "" {
		wfEndpoint = "https://workflowexecutions.googleapis.com"
	}
	wfEndpoint = normalizeHTTPURL(wfEndpoint)

	targetingMockGCP := hasMockGCP && (wfEndpoint == normalizeHTTPURL(mockEndpoint))

	wfAdminEndpoint := ""
	if raw, ok := lookup(EnvWorkflowsAdminEndpoint); ok {
		wfAdminEndpoint = strings.TrimSpace(raw)
	}
	if wfAdminEndpoint == "" && targetingMockGCP {
		wfAdminEndpoint = wfEndpoint
	}
	if wfAdminEndpoint == "" && hasMockGCP {
		wfAdminEndpoint = mockEndpoint
	}
	if wfAdminEndpoint == "" {
		wfAdminEndpoint = "https://workflows.googleapis.com"
	}
	wfAdminEndpoint = normalizeHTTPURL(wfAdminEndpoint)

	tasksEndpoint := ""
	if raw, ok := lookup(EnvCloudTasksEndpoint); ok {
		tasksEndpoint = strings.TrimSpace(raw)
	}
	if tasksEndpoint == "" && hasMockGCP {
		tasksEndpoint = mockEndpoint
	}
	if tasksEndpoint == "" {
		tasksEndpoint = "https://cloudtasks.googleapis.com"
	}
	tasksEndpoint = normalizeHTTPURL(tasksEndpoint)

	var secret []byte
	if raw, ok := lookup(EnvTaskTokenSecret); ok && strings.TrimSpace(raw) != "" {
		secret = []byte(strings.TrimSpace(raw))
		if len(secret) < 32 {
			return Config{}, fmt.Errorf("workflows: %s must be at least 32 bytes", EnvTaskTokenSecret)
		}
	} else {
		isLoopback := true
		if strings.TrimSpace(base.ListenAddr) != "" {
			okLoop, lerr := auth.IsLoopbackListenAddr(base.ListenAddr)
			if lerr != nil || !okLoop {
				isLoopback = false
			}
		}
		if !isLoopback {
			return Config{}, fmt.Errorf("workflows: %s (>= 32 bytes) is required on non-loopback listen address %q", EnvTaskTokenSecret, base.ListenAddr)
		}
		secret = make([]byte, 32)
		if _, err := rand.Read(secret); err != nil {
			return Config{}, fmt.Errorf("workflows: generate task token secret: %w", err)
		}
	}

	taskTokenTTL := DefaultTaskTokenTTL
	if raw, ok := lookup(EnvTaskTokenTTL); ok && strings.TrimSpace(raw) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("workflows: invalid %s=%q", EnvTaskTokenTTL, raw)
		}
		taskTokenTTL = d
	}

	idempTTL := DefaultIdempotencyTTL
	if raw, ok := lookup(EnvIdempotencyTTL); ok && strings.TrimSpace(raw) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("workflows: invalid %s=%q", EnvIdempotencyTTL, raw)
		}
		idempTTL = d
	}

	syncTimeout := DefaultSyncExecutionTimeout
	if raw, ok := lookup(EnvSyncExecutionTimeout); ok && strings.TrimSpace(raw) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("workflows: invalid %s=%q", EnvSyncExecutionTimeout, raw)
		}
		syncTimeout = d
	}

	catalog := make(map[string]CatalogWorkflow)
	if raw, ok := lookup(EnvWorkflowCatalogJSON); ok && strings.TrimSpace(raw) != "" {
		var list []CatalogWorkflow
		var byARN map[string]CatalogWorkflow
		switch {
		case json.Unmarshal([]byte(raw), &list) == nil:
			for _, item := range list {
				if item.Name == "" && item.StateMachineARN == "" {
					continue
				}
				if item.StateMachineARN != "" {
					catalog[item.StateMachineARN] = item
				}
				if item.Name != "" {
					catalog[item.Name] = item
				}
			}
		case json.Unmarshal([]byte(raw), &byARN) == nil:
			for k, item := range byARN {
				if item.StateMachineARN == "" && strings.HasPrefix(k, "arn:") {
					item.StateMachineARN = k
				}
				if item.Name == "" {
					item.Name = extractNameFromARNOrKey(k)
				}
				catalog[k] = item
			}
		default:
			return Config{}, fmt.Errorf("workflows: invalid %s JSON", EnvWorkflowCatalogJSON)
		}
	}

	schemaMode := base.SchemaMode
	if schemaMode == "" {
		schemaMode = codec.SchemaModeBilingualNative
	}

	return Config{
		ProjectID:              projectID,
		Region:                 region,
		AWSAccountID:           awsAcct,
		DefaultAWSRegion:       "us-east-1",
		WorkflowsEndpoint:      wfEndpoint,
		WorkflowsAdminEndpoint: wfAdminEndpoint,
		CloudTasksEndpoint:     tasksEndpoint,
		TargetingMockGCP:       targetingMockGCP,
		TaskTokenSecret:        secret,
		TaskTokenTTL:           taskTokenTTL,
		IdempotencyTTL:         idempTTL,
		SyncExecutionTimeout:   syncTimeout,
		WorkflowCatalog:        catalog,
		SchemaMode:             schemaMode,
	}, nil
}

// ResolveStateMachine deterministically maps a stateMachineArn or workflow name
// into a Cloud Workflows resource target without requiring prior registration.
func (c Config) ResolveStateMachine(rawARNOrName string) (WorkflowTarget, error) {
	trimmed := strings.TrimSpace(rawARNOrName)
	if trimmed == "" {
		return WorkflowTarget{}, invalidArgErr("InvalidArn", "stateMachineArn is required")
	}
	if err := validateSafeIdentifier(trimmed, "stateMachineArn"); err != nil {
		return WorkflowTarget{}, err
	}

	if cat, ok := c.WorkflowCatalog[trimmed]; ok {
		wfName := cat.GCPWorkflowName
		if wfName == "" {
			wfName = cat.Name
		}
		if wfName == "" {
			wfName = extractNameFromARNOrKey(trimmed)
		}
		smARN := cat.StateMachineARN
		if smARN == "" {
			smARN = fmt.Sprintf("arn:aws:states:%s:%s:stateMachine:%s", c.DefaultAWSRegion, c.AWSAccountID, wfName)
		}
		return WorkflowTarget{
			StateMachineARN: smARN,
			WorkflowName:    wfName,
			ProjectID:       c.ProjectID,
			Region:          c.Region,
			AWSRegion:       c.DefaultAWSRegion,
			AWSAccountID:    c.AWSAccountID,
			GCPWorkflowPath: fmt.Sprintf("projects/%s/locations/%s/workflows/%s", c.ProjectID, c.Region, wfName),
		}, nil
	}

	if strings.HasPrefix(trimmed, "arn:") {
		// Expected: arn:aws:states:{region}:{account}:stateMachine:{wfName}[:{qualifier}]
		parts := strings.Split(trimmed, ":")
		if len(parts) < 7 || parts[1] != "aws" || parts[2] != "states" || parts[5] != "stateMachine" || strings.TrimSpace(parts[6]) == "" {
			return WorkflowTarget{}, invalidArgErr("InvalidArn", "invalid Step Functions stateMachineArn: "+trimmed)
		}
		awsRegion := parts[3]
		if awsRegion == "" {
			awsRegion = c.DefaultAWSRegion
		}
		awsAcct := parts[4]
		if awsAcct == "" {
			awsAcct = c.AWSAccountID
		}
		wfName := parts[6]
		if err := validateWorkflowSegment(wfName); err != nil {
			return WorkflowTarget{}, err
		}
		return WorkflowTarget{
			StateMachineARN: trimmed,
			WorkflowName:    wfName,
			ProjectID:       c.ProjectID,
			Region:          c.Region,
			AWSRegion:       awsRegion,
			AWSAccountID:    awsAcct,
			GCPWorkflowPath: fmt.Sprintf("projects/%s/locations/%s/workflows/%s", c.ProjectID, c.Region, wfName),
		}, nil
	}

	if err := validateWorkflowSegment(trimmed); err != nil {
		return WorkflowTarget{}, err
	}
	smARN := fmt.Sprintf("arn:aws:states:%s:%s:stateMachine:%s", c.DefaultAWSRegion, c.AWSAccountID, trimmed)
	return WorkflowTarget{
		StateMachineARN: smARN,
		WorkflowName:    trimmed,
		ProjectID:       c.ProjectID,
		Region:          c.Region,
		AWSRegion:       c.DefaultAWSRegion,
		AWSAccountID:    c.AWSAccountID,
		GCPWorkflowPath: fmt.Sprintf("projects/%s/locations/%s/workflows/%s", c.ProjectID, c.Region, trimmed),
	}, nil
}

// ParseExecutionARN parses arn:aws:states:{region}:{acct}:execution:{wfName}:{execName}
// (or :express:{wfName}:{execName}:{id}).
func (c Config) ParseExecutionARN(execARN string) (ExecutionRef, error) {
	trimmed := strings.TrimSpace(execARN)
	if trimmed == "" {
		return ExecutionRef{}, invalidArgErr("InvalidArn", "executionArn is required")
	}
	if err := validateSafeIdentifier(trimmed, "executionArn"); err != nil {
		return ExecutionRef{}, err
	}
	parts := strings.Split(trimmed, ":")
	if len(parts) < 8 || parts[1] != "aws" || parts[2] != "states" {
		return ExecutionRef{}, invalidArgErr("InvalidArn", "invalid Step Functions executionArn: "+trimmed)
	}
	kind := parts[5]
	if kind != "execution" && kind != "express" {
		return ExecutionRef{}, invalidArgErr("InvalidArn", "invalid Step Functions executionArn: "+trimmed)
	}
	awsRegion := parts[3]
	if awsRegion == "" {
		awsRegion = c.DefaultAWSRegion
	}
	awsAcct := parts[4]
	if awsAcct == "" {
		awsAcct = c.AWSAccountID
	}
	wfName := parts[6]
	execName := parts[7]
	if wfName == "" || execName == "" {
		return ExecutionRef{}, invalidArgErr("InvalidArn", "invalid Step Functions executionArn: "+trimmed)
	}
	return ExecutionRef{
		ExecutionARN:    trimmed,
		StateMachineARN: fmt.Sprintf("arn:aws:states:%s:%s:stateMachine:%s", awsRegion, awsAcct, wfName),
		WorkflowName:    wfName,
		ExecutionName:   execName,
		AWSRegion:       awsRegion,
		AWSAccountID:    awsAcct,
		IsExpress:       kind == "express",
	}, nil
}

// BuildExecutionARN constructs a canonical Step Functions execution ARN.
func BuildExecutionARN(target WorkflowTarget, execName string, express bool) string {
	kind := "execution"
	if express {
		kind = "express"
	}
	return fmt.Sprintf("arn:aws:states:%s:%s:%s:%s:%s", target.AWSRegion, target.AWSAccountID, kind, target.WorkflowName, execName)
}

func extractNameFromARNOrKey(s string) string {
	if idx := strings.LastIndexByte(s, ':'); idx >= 0 && idx+1 < len(s) {
		return s[idx+1:]
	}
	if idx := strings.LastIndexByte(s, '/'); idx >= 0 && idx+1 < len(s) {
		return s[idx+1:]
	}
	return s
}

func validateSafeIdentifier(val, field string) error {
	for i := 0; i < len(val); i++ {
		if val[i] < 0x20 || val[i] == 0x7f {
			return invalidArgErr("InvalidExecutionInput", field+" contains control characters")
		}
	}
	if strings.Contains(val, "..") || strings.ContainsAny(val, "?#\\") {
		return invalidArgErr("InvalidArn", field+" contains illegal path characters")
	}
	return nil
}

func validateWorkflowSegment(name string) error {
	if name == "" || strings.ContainsAny(name, "/\\?# ") {
		return invalidArgErr("InvalidArn", "invalid workflow name")
	}
	return nil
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

func invalidArgErr(code, msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Code:       code,
		HTTPStatus: http.StatusBadRequest,
		Message:    msg,
		ExtraHeaders: map[string]string{
			"X-Bridge-Error-Origin": "bridge-validation",
		},
	}
}

type hmacKeyEnvEntry struct {
	KeyID                string `json:"keyId"`
	Secret               string `json:"secret"`
	TargetServiceAccount string `json:"targetServiceAccount,omitempty"`
	PrincipalLabel       string `json:"principalLabel,omitempty"`
	Cloud                string `json:"cloud,omitempty"`
}

func inferHMACCloud(keyID, cloud string) auth.Cloud {
	switch strings.ToLower(strings.TrimSpace(cloud)) {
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

// SecretProviderFromEnv loads AWS SigV4 (AKIA/ASIA) and Azure Logic Apps HMAC
// verification secrets from process environment variables.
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
					return nil, fmt.Errorf("workflows: invalid BRIDGE_HMAC_KEYS_JSON: %w", err)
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

	if rawKey, ok := lookup("AZURE_LOGICAPPS_API_KEY"); ok {
		if key := strings.TrimSpace(rawKey); key != "" && key != "unused-workload-identity-placeholder" {
			records = append(records, &auth.HMACKeyRecord{
				KeyID:  "api-key",
				Secret: []byte(key),
				Cloud:  auth.CloudAzure,
			})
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

// EpochSeconds converts time.Time to AWS Step Functions epoch-float seconds.
func EpochSeconds(t time.Time) float64 {
	return float64(t.UnixNano()) / float64(time.Second)
}

// ParseTimestampEpoch parses RFC3339 timestamps into epoch float seconds, falling back to now.
func ParseTimestampEpoch(raw string, fallback time.Time) float64 {
	if strings.TrimSpace(raw) == "" {
		return EpochSeconds(fallback)
	}
	if parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(raw)); err == nil {
		return EpochSeconds(parsed)
	}
	if parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(raw)); err == nil {
		return EpochSeconds(parsed)
	}
	return EpochSeconds(fallback)
}

func formatInt64(v int64) string {
	return strconv.FormatInt(v, 10)
}
