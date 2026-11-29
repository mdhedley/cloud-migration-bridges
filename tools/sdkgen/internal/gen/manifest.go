package gen

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// OperationEntry mirrors an operation entry in manifests/*.manifest.json.
type OperationEntry struct {
	Operation   string `json:"operation"`
	SubService  string `json:"subService"`
	Plane       string `json:"plane"`
	Status      string `json:"status"`
	GCPMapping  string `json:"gcpMapping"`
	Notes       string `json:"notes,omitempty"`
	Remediation string `json:"remediation,omitempty"`
}

// Category0Target represents either a string or structured object in manifests.
type Category0Target struct {
	TargetService string `json:"targetService"`
	MinSDKVersion string `json:"minSdkVersion,omitempty"`
	GuidePath     string `json:"guidePath"`
}

// UnmarshalJSON accepts either a string or an object {targetService, minSdkVersion, guidePath}.
func (c *Category0Target) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	if strings.HasPrefix(trimmed, "\"") {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		c.TargetService = s
		return nil
	}
	type alias Category0Target
	var obj alias
	if err := json.Unmarshal(data, &obj); err != nil {
		return err
	}
	*c = Category0Target(obj)
	return nil
}

// Manifest mirrors the subset of manifests/*.manifest.json consumed by sdkgen.
type Manifest struct {
	BridgeID         string           `json:"bridgeId"`
	DisplayName      string           `json:"displayName"`
	TerraformModules []string         `json:"terraformModules"`
	Tier             string           `json:"tier"`
	SourceCloud      string           `json:"sourceCloud"`
	SourceService    string           `json:"sourceService"`
	LifecycleStatus  string           `json:"lifecycleStatus,omitempty"`
	Category0Target  *Category0Target `json:"category0Target,omitempty"`
	Operations       []OperationEntry `json:"operations"`
}

// TierBSpec describes a Tier-B Stage 2 target package across all 5 languages.
type TierBSpec struct {
	Slug            string
	ManifestID      string
	TerraformModule string
	SubServices     []string // empty means all operations from the manifest
	Pascal          string
	PyDist          string
	PyModPath       string
	PyModImport     string
	PyUnderscore    string
	TsPkg           string
	JavaArtifact    string
	JavaPkgPath     string
	JavaPkgName     string
	DotNetProj      string
	GoDir           string
	GoPkg           string
}

// CanonicalTierBSpecs returns the deterministic ordered list of all 8 Tier-B Stage 2 bridges.
func CanonicalTierBSpecs() []TierBSpec {
	return []TierBSpec{
		{
			Slug:            "aws-eventbridge",
			ManifestID:      "aws-eventbridge-kinesis",
			TerraformModule: "//terraform/modules/aws-eventbridge",
			SubServices:     []string{"EventBridge"},
			Pascal:          "AwsEventBridge",
			PyDist:          "gcp-migration-bridges-aws-eventbridge",
			PyModPath:       "aws/eventbridge",
			PyModImport:     "gcp_migration_bridges.aws.eventbridge",
			PyUnderscore:    "aws_eventbridge",
			TsPkg:           "@gcp-migration-bridges/aws-eventbridge",
			JavaArtifact:    "dev.gcpbridges:aws-eventbridge",
			JavaPkgPath:     "dev/gcpbridges/aws/eventbridge",
			JavaPkgName:     "dev.gcpbridges.aws.eventbridge",
			DotNetProj:      "GcpMigrationBridges.Aws.EventBridge",
			GoDir:           "awseventbridge",
			GoPkg:           "awseventbridge",
		},
		{
			Slug:            "azure-eventgrid",
			ManifestID:      "azure-eventgrid-eventhubs",
			TerraformModule: "//terraform/modules/azure-eventgrid",
			SubServices:     []string{"EventGrid", "EventGridNamespaces"},
			Pascal:          "AzureEventGrid",
			PyDist:          "gcp-migration-bridges-azure-eventgrid",
			PyModPath:       "azure/eventgrid",
			PyModImport:     "gcp_migration_bridges.azure.eventgrid",
			PyUnderscore:    "azure_eventgrid",
			TsPkg:           "@gcp-migration-bridges/azure-eventgrid",
			JavaArtifact:    "dev.gcpbridges:azure-eventgrid",
			JavaPkgPath:     "dev/gcpbridges/azure/eventgrid",
			JavaPkgName:     "dev.gcpbridges.azure.eventgrid",
			DotNetProj:      "GcpMigrationBridges.Azure.EventGrid",
			GoDir:           "azeventgrid",
			GoPkg:           "azeventgrid",
		},
		{
			Slug:            "aws-kinesis",
			ManifestID:      "aws-eventbridge-kinesis",
			TerraformModule: "//terraform/modules/aws-kinesis",
			SubServices:     []string{"Kinesis"},
			Pascal:          "AwsKinesis",
			PyDist:          "gcp-migration-bridges-aws-kinesis",
			PyModPath:       "aws/kinesis",
			PyModImport:     "gcp_migration_bridges.aws.kinesis",
			PyUnderscore:    "aws_kinesis",
			TsPkg:           "@gcp-migration-bridges/aws-kinesis",
			JavaArtifact:    "dev.gcpbridges:aws-kinesis",
			JavaPkgPath:     "dev/gcpbridges/aws/kinesis",
			JavaPkgName:     "dev.gcpbridges.aws.kinesis",
			DotNetProj:      "GcpMigrationBridges.Aws.Kinesis",
			GoDir:           "awskinesis",
			GoPkg:           "awskinesis",
		},
		{
			Slug:            "azure-eventhubs",
			ManifestID:      "azure-eventgrid-eventhubs",
			TerraformModule: "//terraform/modules/azure-eventhubs",
			SubServices:     []string{"EventHubs"},
			Pascal:          "AzureEventHubs",
			PyDist:          "gcp-migration-bridges-azure-eventhubs",
			PyModPath:       "azure/eventhubs",
			PyModImport:     "gcp_migration_bridges.azure.eventhubs",
			PyUnderscore:    "azure_eventhubs",
			TsPkg:           "@gcp-migration-bridges/azure-eventhubs",
			JavaArtifact:    "dev.gcpbridges:azure-eventhubs",
			JavaPkgPath:     "dev/gcpbridges/azure/eventhubs",
			JavaPkgName:     "dev.gcpbridges.azure.eventhubs",
			DotNetProj:      "GcpMigrationBridges.Azure.EventHubs",
			GoDir:           "azeventhubs",
			GoPkg:           "azeventhubs",
		},
		{
			Slug:            "serverless-runtime-shims",
			ManifestID:      "secrets-kms-serverless",
			TerraformModule: "//terraform/modules/serverless-runtime-shims",
			SubServices:     []string{"AWSLambdaShim", "AzureFunctionsShim"},
			Pascal:          "ServerlessRuntimeShims",
			PyDist:          "gcp-migration-bridges-serverless-runtime-shims",
			PyModPath:       "serverless",
			PyModImport:     "gcp_migration_bridges.serverless",
			PyUnderscore:    "serverless_runtime_shims",
			TsPkg:           "@gcp-migration-bridges/serverless-runtime-shims",
			JavaArtifact:    "dev.gcpbridges:serverless-runtime-shims",
			JavaPkgPath:     "dev/gcpbridges/serverless",
			JavaPkgName:     "dev.gcpbridges.serverless",
			DotNetProj:      "GcpMigrationBridges.Serverless",
			GoDir:           "serverless",
			GoPkg:           "serverless",
		},
		{
			Slug:            "genai-bedrock-aoai",
			ManifestID:      "genai-bedrock-aoai",
			TerraformModule: "//terraform/modules/genai-bedrock-aoai",
			SubServices:     nil,
			Pascal:          "GenaiBedrockAoai",
			PyDist:          "gcp-migration-bridges-genai-bedrock-aoai",
			PyModPath:       "genai_bedrock_aoai",
			PyModImport:     "gcp_migration_bridges.genai_bedrock_aoai",
			PyUnderscore:    "genai_bedrock_aoai",
			TsPkg:           "@gcp-migration-bridges/genai-bedrock-aoai",
			JavaArtifact:    "dev.gcpbridges:genai-bedrock-aoai",
			JavaPkgPath:     "dev/gcpbridges/genai",
			JavaPkgName:     "dev.gcpbridges.genai",
			DotNetProj:      "GcpMigrationBridges.Genai.Bedrock.Aoai",
			GoDir:           "genaibedrockaoai",
			GoPkg:           "genaibedrockaoai",
		},
		{
			Slug:            "workflows-stepfunctions",
			ManifestID:      "workflows-stepfunctions",
			TerraformModule: "//terraform/modules/workflows-stepfunctions",
			SubServices:     nil,
			Pascal:          "WorkflowsStepfunctions",
			PyDist:          "gcp-migration-bridges-workflows-stepfunctions",
			PyModPath:       "workflows_stepfunctions",
			PyModImport:     "gcp_migration_bridges.workflows_stepfunctions",
			PyUnderscore:    "workflows_stepfunctions",
			TsPkg:           "@gcp-migration-bridges/workflows-stepfunctions",
			JavaArtifact:    "dev.gcpbridges:workflows-stepfunctions",
			JavaPkgPath:     "dev/gcpbridges/workflows/stepfunctions",
			JavaPkgName:     "dev.gcpbridges.workflows.stepfunctions",
			DotNetProj:      "GcpMigrationBridges.Workflows.Stepfunctions",
			GoDir:           "workflowsstepfunctions",
			GoPkg:           "workflowsstepfunctions",
		},
		{
			Slug:            "identity-cognito-entra",
			ManifestID:      "identity-cognito-entra",
			TerraformModule: "//terraform/modules/identity-cognito-entra",
			SubServices:     nil,
			Pascal:          "IdentityCognitoEntra",
			PyDist:          "gcp-migration-bridges-identity-cognito-entra",
			PyModPath:       "identity_cognito_entra",
			PyModImport:     "gcp_migration_bridges.identity_cognito_entra",
			PyUnderscore:    "identity_cognito_entra",
			TsPkg:           "@gcp-migration-bridges/identity-cognito-entra",
			JavaArtifact:    "dev.gcpbridges:identity-cognito-entra",
			JavaPkgPath:     "dev/gcpbridges/identity/cognitoentra",
			JavaPkgName:     "dev.gcpbridges.identity.cognitoentra",
			DotNetProj:      "GcpMigrationBridges.Identity.Cognito.Entra",
			GoDir:           "identitycognitoentra",
			GoPkg:           "identitycognitoentra",
		},
	}
}

// ResolvedBridge combines a TierBSpec with its filtered manifest data.
type ResolvedBridge struct {
	Spec            TierBSpec
	Manifest        Manifest
	LifecycleStatus string
	Operations      []OperationEntry
	SupportedOps    []OperationEntry
	DiscoveryOps    []OperationEntry
	GuardedOps      []OperationEntry
	UnsupportedOps  []OperationEntry
}

// LoadManifests reads and parses all *.manifest.json files in manifestsDir.
func LoadManifests(manifestsDir string) (map[string]Manifest, error) {
	paths, err := filepath.Glob(filepath.Join(manifestsDir, "*.manifest.json"))
	if err != nil {
		return nil, fmt.Errorf("glob manifests in %q: %w", manifestsDir, err)
	}
	sort.Strings(paths)
	if len(paths) == 0 {
		return nil, fmt.Errorf("no *.manifest.json files found in %q", manifestsDir)
	}

	out := make(map[string]Manifest, len(paths))
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", p, err)
		}
		var m Manifest
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, fmt.Errorf("parse %s: %w", p, err)
		}
		if m.BridgeID == "" {
			return nil, fmt.Errorf("manifest %s missing bridgeId", p)
		}
		out[m.BridgeID] = m
	}
	return out, nil
}

// ResolveTierBBridges maps manifests onto the 8 canonical Tier-B bridges.
func ResolveTierBBridges(manifestsByID map[string]Manifest) ([]ResolvedBridge, error) {
	specs := CanonicalTierBSpecs()
	resolved := make([]ResolvedBridge, 0, len(specs))

	for _, spec := range specs {
		m, ok := manifestsByID[spec.ManifestID]
		if !ok {
			return nil, fmt.Errorf("missing manifest %q required for Tier-B bridge %q", spec.ManifestID, spec.Slug)
		}
		modFound := false
		for _, tm := range m.TerraformModules {
			if tm == spec.TerraformModule {
				modFound = true
				break
			}
		}
		if !modFound {
			return nil, fmt.Errorf("manifest %q does not list terraform module %q", spec.ManifestID, spec.TerraformModule)
		}

		allowedSub := make(map[string]bool, len(spec.SubServices))
		for _, ss := range spec.SubServices {
			allowedSub[ss] = true
		}

		var ops []OperationEntry
		for _, op := range m.Operations {
			if len(allowedSub) == 0 || allowedSub[op.SubService] {
				ops = append(ops, op)
			}
		}
		if len(ops) == 0 {
			return nil, fmt.Errorf("no operations matched Tier-B bridge %q in manifest %q", spec.Slug, spec.ManifestID)
		}

		sort.Slice(ops, func(i, j int) bool {
			if ops[i].SubService != ops[j].SubService {
				return ops[i].SubService < ops[j].SubService
			}
			return ops[i].Operation < ops[j].Operation
		})

		lifecycle := strings.TrimSpace(m.LifecycleStatus)
		if lifecycle == "" {
			lifecycle = "active"
		}

		rb := ResolvedBridge{
			Spec:            spec,
			Manifest:        m,
			LifecycleStatus: lifecycle,
			Operations:      ops,
		}
		for _, op := range ops {
			switch op.Status {
			case "supported":
				rb.SupportedOps = append(rb.SupportedOps, op)
			case "discovery_only":
				rb.DiscoveryOps = append(rb.DiscoveryOps, op)
			case "ddl_guarded", "dev_only":
				rb.GuardedOps = append(rb.GuardedOps, op)
			case "unsupported":
				rb.UnsupportedOps = append(rb.UnsupportedOps, op)
			default:
				return nil, fmt.Errorf("unexpected operation status %q on %s.%s", op.Status, spec.Slug, op.Operation)
			}
		}
		resolved = append(resolved, rb)
	}

	return resolved, nil
}
