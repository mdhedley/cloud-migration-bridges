package scanner

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/manifests"
)

const (
	VerdictPassNativeGCP      = "PASS_NATIVE_GCP"
	VerdictPassStage1         = "PASS_STAGE1"
	VerdictWarnConfigOrScale  = "WARN_CONFIG_OR_SCALE"
	VerdictBlockerUnsupported = "BLOCKER_UNSUPPORTED"
	VerdictUnknownUnverified  = "UNKNOWN_UNVERIFIED"
)

func verdictSeverity(verdict string) int {
	switch verdict {
	case VerdictBlockerUnsupported:
		return 4
	case VerdictUnknownUnverified:
		return 3
	case VerdictWarnConfigOrScale:
		return 2
	case VerdictPassStage1:
		return 1
	case VerdictPassNativeGCP:
		return 0
	default:
		return 3
	}
}

// Finding represents a single detected SDK import, client init, API call, IaC resource,
// or runtime-profile observation.
type Finding struct {
	File            string   `json:"file"`
	Line            int      `json:"line"`
	Column          int      `json:"column"`
	Language        string   `json:"language"`
	Source          string   `json:"source,omitempty"`
	BridgeID        string   `json:"bridgeId"`
	BridgeSlug      string   `json:"bridgeSlug"`
	TerraformModule string   `json:"terraformModule,omitempty"`
	Symbol          string   `json:"symbol"`
	Operation       string   `json:"operation,omitempty"`
	Verdict         string   `json:"verdict"`
	Reason          string   `json:"reason"`
	Recommendation  string   `json:"recommendation"`
	ExprSkeletons   []string `json:"exprSkeletons,omitempty"`
	SQLSkeleton     string   `json:"sqlSkeleton,omitempty"`
	SemanticGuard   string   `json:"semanticGuard,omitempty"`
	UnmappedFeature string   `json:"unmappedFeature,omitempty"`
	ObservedCount   uint64   `json:"observedCount,omitempty"`
}

// BridgeSummary aggregates findings per canonical bridge slug.
type BridgeSummary struct {
	BridgeID        string         `json:"bridgeId"`
	BridgeSlug      string         `json:"bridgeSlug"`
	TerraformModule string         `json:"terraformModule,omitempty"`
	FindingsCount   int            `json:"findingsCount"`
	Verdicts        map[string]int `json:"verdicts"`
}

// Summary holds deterministic readiness totals.
type Summary struct {
	TotalFindings      int      `json:"totalFindings"`
	RuntimeFindings    int      `json:"runtimeFindings,omitempty"`
	PassNativeGCP      int      `json:"passNativeGcp"`
	PassStage1         int      `json:"passStage1"`
	WarnConfigOrScale  int      `json:"warnConfigOrScale"`
	BlockerUnsupported int      `json:"blockerUnsupported"`
	UnknownUnverified  int      `json:"unknownUnverified"`
	ReadinessScore     *float64 `json:"readinessScore"`
}

// ReadinessScoreString formats ReadinessScore as "XX.X%" or "N/A" when zero findings exist.
func (s Summary) ReadinessScoreString() string {
	if s.ReadinessScore == nil {
		return "N/A"
	}
	return fmt.Sprintf("%.1f%%", *s.ReadinessScore)
}

// RuntimeProfileSummary captures aggregated telemetry merged from a bridge.observe.summary.v1 profile.
type RuntimeProfileSummary struct {
	ProfilePath           string   `json:"profilePath"`
	RecordsProcessed      int      `json:"recordsProcessed"`
	TotalObservedRequests uint64   `json:"totalObservedRequests"`
	DynamicExprSkeletons  []string `json:"dynamicExprSkeletons,omitempty"`
	DynamicSQLSkeletons   []string `json:"dynamicSqlSkeletons,omitempty"`
	SemanticGuardsHit     []string `json:"semanticGuardsHit,omitempty"`
	UnmappedFeaturesHit   []string `json:"unmappedFeaturesHit,omitempty"`
}

// ScanOptions configures static and optional runtime-profile scanning.
type ScanOptions struct {
	RuntimeProfilePath string
}

// ScanResult is the top-level deterministic output of Scan.
type ScanResult struct {
	TargetPath     string                 `json:"targetPath"`
	ManifestSource string                 `json:"manifestSource,omitempty"`
	ManifestSHA256 string                 `json:"manifestSha256,omitempty"`
	ScannedFiles   []string               `json:"scannedFiles"`
	Bridges        []BridgeSummary        `json:"bridges"`
	Findings       []Finding              `json:"findings"`
	Summary        Summary                `json:"summary"`
	RuntimeProfile *RuntimeProfileSummary `json:"runtimeProfile,omitempty"`
}

type serviceTarget struct {
	BridgeID        string
	BridgeSlug      string
	TerraformModule string
	SubService      string
}

var (
	targetDynamoDB    = serviceTarget{BridgeID: "aws-dynamodb", BridgeSlug: "aws-dynamodb", TerraformModule: "//terraform/modules/aws-dynamodb", SubService: "DynamoDB"}
	targetCosmos      = serviceTarget{BridgeID: "azure-cosmos-nosql", BridgeSlug: "azure-cosmos-nosql", TerraformModule: "//terraform/modules/azure-cosmos-nosql", SubService: "CosmosDB"}
	targetSQSSNS      = serviceTarget{BridgeID: "aws-sqs-sns", BridgeSlug: "aws-sqs-sns", TerraformModule: "//terraform/modules/aws-sqs-sns", SubService: "SQS"}
	targetServiceBus  = serviceTarget{BridgeID: "azure-servicebus-queues", BridgeSlug: "azure-servicebus-queues", TerraformModule: "//terraform/modules/azure-servicebus-queues", SubService: "ServiceBus"}
	targetEventBridge = serviceTarget{BridgeID: "aws-eventbridge-kinesis", BridgeSlug: "aws-eventbridge", TerraformModule: "//terraform/modules/aws-eventbridge", SubService: "EventBridge"}
	targetKinesis     = serviceTarget{BridgeID: "aws-eventbridge-kinesis", BridgeSlug: "aws-kinesis", TerraformModule: "//terraform/modules/aws-kinesis", SubService: "Kinesis"}
	targetEventGrid   = serviceTarget{BridgeID: "azure-eventgrid-eventhubs", BridgeSlug: "azure-eventgrid", TerraformModule: "//terraform/modules/azure-eventgrid", SubService: "EventGrid"}
	targetEventHubs   = serviceTarget{BridgeID: "azure-eventgrid-eventhubs", BridgeSlug: "azure-eventhubs", TerraformModule: "//terraform/modules/azure-eventhubs", SubService: "EventHubs"}
	targetS3          = serviceTarget{BridgeID: "storage-s3-azureblob", BridgeSlug: "aws-s3-advanced", TerraformModule: "//terraform/modules/aws-s3-advanced", SubService: "S3"}
	targetAzureBlob   = serviceTarget{BridgeID: "storage-s3-azureblob", BridgeSlug: "azure-blob-storage", TerraformModule: "//terraform/modules/azure-blob-storage", SubService: "AzureBlob"}
	targetSecretsKMS  = serviceTarget{BridgeID: "secrets-kms-serverless", BridgeSlug: "secrets-config-kms", TerraformModule: "//terraform/modules/secrets-config-kms", SubService: "SecretsKMS"}
	targetServerless  = serviceTarget{BridgeID: "secrets-kms-serverless", BridgeSlug: "serverless-runtime-shims", TerraformModule: "//terraform/modules/serverless-runtime-shims", SubService: "Serverless"}
	targetGenAI       = serviceTarget{BridgeID: "genai-bedrock-aoai", BridgeSlug: "genai-bedrock-aoai", TerraformModule: "//terraform/modules/genai-bedrock-aoai", SubService: "BedrockRuntime"}
	targetWorkflows   = serviceTarget{BridgeID: "workflows-stepfunctions", BridgeSlug: "workflows-stepfunctions", TerraformModule: "//terraform/modules/workflows-stepfunctions", SubService: "StepFunctions"}
	targetIdentity    = serviceTarget{BridgeID: "identity-cognito-entra", BridgeSlug: "identity-cognito-entra", TerraformModule: "//terraform/modules/identity-cognito-entra", SubService: "CognitoUserPools"}
	targetNativeMongo = serviceTarget{BridgeID: "native-gcp", BridgeSlug: "firestore-mongodb", SubService: "MongoDB"}
)

type opRule struct {
	Entry  manifests.OperationEntry
	Target serviceTarget
}

type ruleEngine struct {
	opsByNorm     map[string][]opRule
	manifestsByID map[string]manifests.Manifest
}

func newRuleEngine(ms []manifests.Manifest) *ruleEngine {
	re := &ruleEngine{
		opsByNorm:     make(map[string][]opRule),
		manifestsByID: make(map[string]manifests.Manifest, len(ms)),
	}
	for _, m := range ms {
		re.manifestsByID[m.BridgeID] = m
		for _, op := range m.Operations {
			t := targetForManifestOp(m.BridgeID, op.SubService)
			norm := normalizeOpName(op.Operation)
			re.opsByNorm[norm] = append(re.opsByNorm[norm], opRule{Entry: op, Target: t})
		}
	}
	return re
}

func category0VerdictDetails(m manifests.Manifest, fallbackReason string) (string, string) {
	reason := fallbackReason
	rec := "Adopt native Google Cloud Category 0 endpoint directly (Stage 1 -> Stage 3 resources_only retirement)."
	if m.Category0Target != nil && strings.TrimSpace(m.Category0Target.TargetService) != "" {
		reason = fmt.Sprintf("Bridge %s has graduated to Category 0 native GCP compatibility (%s).", m.BridgeID, m.Category0Target.TargetService)
		rec = fmt.Sprintf("Use native GCP target %s", m.Category0Target.TargetService)
		if m.Category0Target.MinSDKVersion != "" {
			rec += fmt.Sprintf(" (min SDK %s)", m.Category0Target.MinSDKVersion)
		}
		if m.Category0Target.GuidePath != "" {
			rec += fmt.Sprintf("; see %s", m.Category0Target.GuidePath)
		}
		rec += "."
	}
	return reason, rec
}

func targetForManifestOp(bridgeID, subService string) serviceTarget {
	sub := strings.ToLower(subService)
	switch bridgeID {
	case "aws-dynamodb":
		return targetDynamoDB
	case "azure-cosmos-nosql":
		return targetCosmos
	case "aws-sqs-sns":
		return targetSQSSNS
	case "azure-servicebus-queues":
		return targetServiceBus
	case "aws-eventbridge-kinesis":
		if strings.Contains(sub, "kinesis") {
			return targetKinesis
		}
		return targetEventBridge
	case "azure-eventgrid-eventhubs":
		if strings.Contains(sub, "eventhub") {
			return targetEventHubs
		}
		return targetEventGrid
	case "storage-s3-azureblob":
		if strings.Contains(sub, "azure") || strings.Contains(sub, "blob") {
			return targetAzureBlob
		}
		return targetS3
	case "secrets-kms-serverless":
		if strings.Contains(sub, "lambda") || strings.Contains(sub, "func") || strings.Contains(sub, "serverless") {
			return targetServerless
		}
		return targetSecretsKMS
	case "genai-bedrock-aoai":
		return targetGenAI
	case "workflows-stepfunctions":
		return targetWorkflows
	case "identity-cognito-entra":
		return targetIdentity
	default:
		return serviceTarget{BridgeID: bridgeID, BridgeSlug: bridgeID, TerraformModule: "//terraform/modules/" + bridgeID}
	}
}

func normalizeOpName(name string) string {
	s := strings.TrimSpace(name)
	s = strings.TrimSuffix(s, "Command")
	s = strings.TrimSuffix(s, "Async")
	s = strings.ReplaceAll(s, "_", "")
	s = strings.ReplaceAll(s, "-", "")
	return strings.ToLower(s)
}

var visibilityTimeoutRe = regexp.MustCompile(`(?i)VisibilityTimeout\s*[:=]\s*(?:(?:[A-Za-z_]\w*\.)?(?:Int(?:32|64)?|Ptr)\s*\(\s*)?(\d+)`)

func (e *ruleEngine) classifyOperation(target serviceTarget, opName, lineText string) (verdict, canonicalOp, reason, rec string) {
	norm := normalizeOpName(opName)
	lowerLine := strings.ToLower(lineText)

	// Explicit high-signal scale/limitation triggers from specs & manifests.
	switch norm {
	case "selectobjectcontent":
		return VerdictBlockerUnsupported, "SelectObjectContent",
			"S3 SelectObjectContent is deprecated/unsupported by wire bridge.",
			"Use BigQuery BigLake External Tables to query Parquet/CSV/JSON in place on GCS."
	case "createglobaltable", "exporttabletopointintime":
		return VerdictBlockerUnsupported, opName,
			"Control-plane DynamoDB feature outside Stage 1 wire bridge scope.",
			"Manage multi-region replication via Spanner/Firestore Terraform and GCP native exports."
	case "executestoredprocedure", "createstoredprocedure":
		return VerdictBlockerUnsupported, opName,
			"Cosmos DB server-side JavaScript stored procedures are not emulated.",
			"Move stored-procedure logic to Cloud Run / Firestore transactions in Stage 2/3."
	case "updateshardcount":
		return VerdictBlockerUnsupported, opName,
			"Kinesis manual shard splitting/merging is unsupported (Pub/Sub auto-scales).",
			"Remove resharding calls; Pub/Sub automatically scales throughput."
	case "importkeymaterial", "getparametersforimport":
		return VerdictBlockerUnsupported, opName,
			"BYOK key-material import is a Terraform/IAM control-plane operation.",
			"Import KMS key material via Terraform or Cloud KMS API directly."
	case "changemessagevisibility", "receivemessage":
		if m := visibilityTimeoutRe.FindStringSubmatch(lineText); len(m) == 2 {
			if secs, err := strconv.Atoi(m[1]); err == nil && secs > 600 {
				return VerdictWarnConfigOrScale, "ChangeMessageVisibility",
					"SQS VisibilityTimeout > 600s exceeds native Pub/Sub 600s ackDeadline (SQS-SCALE-01).",
					"Bridge maintains lease heartbeat; ensure Cloud Run cpu_idle = false (always-on sidecar)."
			}
		}
	case "transactwriteitems":
		return VerdictWarnConfigOrScale, "TransactWriteItems",
			"DynamoDB multi-item ACID transactions require Spanner or Firestore Enterprise backend profile (DDB-SCALE-01).",
			"Set backend_profile = \"cloud-spanner\" or \"firestore-native\" instead of \"cloud-bigtable\"."
	case "appendblock", "putpage":
		return VerdictWarnConfigOrScale, opName,
			"Azure AppendBlob/PageBlob writes require COALESCED_COMPOSE (1 Hz) or ZONAL_APPENDABLE/SPARSE_EXTENTS config (STOR-LIM-03).",
			"Configure GCS Rapid Storage ZONAL_APPENDABLE for >1 Hz append streams."
	case "generatepresignedurl", "getsignedurl", "getsasuri":
		return VerdictWarnConfigOrScale, opName,
			"Offline client-side presigned/SAS URLs encode 127.0.0.1 in localhost sidecar mode (STOR-LIM-01).",
			"Use Stage 2 presignExternalUrl() or Stage 1 /_bridge/presign to mint direct GCS Signed URLs."
	case "createactivity", "getactivitytask":
		return VerdictWarnConfigOrScale, opName,
			"Step Functions polling activities should be migrated to Cloud Workflows event callbacks.",
			"Use .waitForTaskToken (events.create_callback_endpoint + events.await_callback) with SendTaskSuccess."
	case "updatestatemachine", "deletestatemachine":
		return VerdictWarnConfigOrScale, opName,
			"DDL operation blocked when AUTO_PROVISION_DEV=false (dev_only).",
			"Provision and manage workflow YAML via bridge-asl-transpiler and //terraform/modules/workflows-stepfunctions."
	case "deleteuserpool", "updateuserpool", "createuserpoolclient", "deleteuserpoolclient":
		return VerdictWarnConfigOrScale, opName,
			"DDL operation blocked when AUTO_PROVISION_DEV=false (dev_only).",
			"Provision resource via Terraform module //terraform/modules/identity-cognito-entra."
	}

	if strings.Contains(lowerLine, "user_srp_auth") || strings.Contains(lowerLine, "usersrpauth") {
		return VerdictWarnConfigOrScale, "InitiateAuth",
			"Cognito USER_SRP_AUTH zero-knowledge verifier cannot validate directly against Identity Platform SCRYPT hashes (LIM-T203-01).",
			"Use TLS-protected USER_PASSWORD_AUTH (automatic in Stage 2 SDKs) or OIDC/PKCE flows."
	}

	if strings.Contains(lowerLine, "connectionmode.direct") {
		return VerdictWarnConfigOrScale, "ConnectionMode.Direct",
			"Cosmos Direct TCP mode is incompatible with HTTP wire bridge (COSMOS-LIM-01).",
			"Switch CosmosClientOptions to ConnectionMode.Gateway."
	}

	if rules, ok := e.opsByNorm[norm]; ok {
		if matched, found := matchOpRule(rules, target); found {
			switch strings.TrimSpace(matched.Entry.Status) {
			case "unsupported":
				rec := strings.TrimSpace(matched.Entry.Remediation)
				if rec == "" {
					rec = matched.Entry.GCPMapping
				}
				return VerdictBlockerUnsupported, matched.Entry.Operation,
					"Unsupported operation in manifest " + matched.Target.BridgeID + ".",
					rec
			case "ddl_guarded", "dev_only":
				return VerdictWarnConfigOrScale, matched.Entry.Operation,
					"DDL operation blocked when AUTO_PROVISION_DEV=false (" + matched.Entry.Status + ").",
					"Provision resource via Terraform module " + matched.Target.TerraformModule + "."
			case "supported", "discovery_only":
				if m, ok := e.manifestsByID[matched.Target.BridgeID]; ok && m.LifecycleStatus == "maintenance_category0_available" {
					reason, rec := category0VerdictDetails(m, "Supported by native GCP Category 0 target ("+matched.Target.BridgeSlug+").")
					return VerdictPassNativeGCP, matched.Entry.Operation, reason, rec
				}
				return VerdictPassStage1, matched.Entry.Operation,
					"Supported by Stage 1 Go wire bridge (" + matched.Target.BridgeSlug + ").",
					matched.Entry.GCPMapping
			default:
				return VerdictUnknownUnverified, matched.Entry.Operation,
					fmt.Sprintf("Unrecognized manifest status %q for operation %s in %s.", matched.Entry.Status, matched.Entry.Operation, matched.Target.BridgeID),
					"Review manifest classification for " + matched.Entry.Operation + " in " + matched.Target.BridgeID + " before cutover."
			}
		}
	}

	bridgeLabel := target.BridgeID
	if bridgeLabel == "" {
		bridgeLabel = target.BridgeSlug
	}
	slugLabel := target.BridgeSlug
	if slugLabel == "" {
		slugLabel = bridgeLabel
	}
	return VerdictUnknownUnverified, opName,
		fmt.Sprintf("Operation %s is not listed in manifest %s (unverified compatibility).", opName, bridgeLabel),
		fmt.Sprintf("Verify %s compatibility against the %s manifest/spec or validate with bridge-compass replay.", opName, slugLabel)
}

func matchOpRule(rules []opRule, target serviceTarget) (opRule, bool) {
	if target.BridgeSlug != "" {
		for _, r := range rules {
			if r.Target.BridgeSlug == target.BridgeSlug {
				return r, true
			}
		}
	}
	for _, r := range rules {
		if target.BridgeID == "" || r.Target.BridgeID == target.BridgeID {
			return r, true
		}
	}
	return opRule{}, false
}

// Scan inspects targetPath against loaded manifests and produces a deterministic ScanResult.
func Scan(targetPath string, ms []manifests.Manifest) (*ScanResult, error) {
	return ScanWithOptions(targetPath, ms, ScanOptions{})
}

// ScanWithProfile inspects targetPath and merges a bridge.observe.summary.v1 NDJSON runtime profile.
func ScanWithProfile(targetPath string, ms []manifests.Manifest, profilePath string) (*ScanResult, error) {
	return ScanWithOptions(targetPath, ms, ScanOptions{RuntimeProfilePath: profilePath})
}

// ScanWithOptions inspects targetPath with optional runtime profile merging.
func ScanWithOptions(targetPath string, ms []manifests.Manifest, opts ScanOptions) (*ScanResult, error) {
	files, err := WalkFiles(targetPath)
	if err != nil {
		return nil, err
	}
	engine := newRuleEngine(ms)

	scannedFiles := make([]string, 0, len(files))
	findings := make([]Finding, 0)
	for _, f := range files {
		scannedFiles = append(scannedFiles, f.RelPath)
		if f.Language == "go" {
			findings = append(findings, scanGoFile(f, engine)...)
		} else {
			findings = append(findings, scanTextFile(f, engine)...)
		}
	}

	for i := range findings {
		if findings[i].Verdict != VerdictPassStage1 {
			continue
		}
		if m, ok := engine.manifestsByID[findings[i].BridgeID]; ok && m.LifecycleStatus == "maintenance_category0_available" {
			reason, rec := category0VerdictDetails(m, findings[i].Reason)
			findings[i].Verdict = VerdictPassNativeGCP
			findings[i].Reason = reason
			findings[i].Recommendation = rec
		}
	}

	var rtSummary *RuntimeProfileSummary
	if strings.TrimSpace(opts.RuntimeProfilePath) != "" {
		rtFindings, summaryMeta, err := scanRuntimeProfile(opts.RuntimeProfilePath, engine)
		if err != nil {
			return nil, err
		}
		findings = append(findings, rtFindings...)
		rtSummary = summaryMeta
	}

	sort.Slice(findings, func(i, j int) bool {
		if findings[i].File != findings[j].File {
			return findings[i].File < findings[j].File
		}
		if findings[i].Line != findings[j].Line {
			return findings[i].Line < findings[j].Line
		}
		if findings[i].Column != findings[j].Column {
			return findings[i].Column < findings[j].Column
		}
		if findings[i].BridgeSlug != findings[j].BridgeSlug {
			return findings[i].BridgeSlug < findings[j].BridgeSlug
		}
		if findings[i].Source != findings[j].Source {
			return findings[i].Source < findings[j].Source
		}
		return findings[i].Symbol < findings[j].Symbol
	})

	bridgeMap := make(map[string]*BridgeSummary)
	var sum Summary
	for _, fn := range findings {
		sum.TotalFindings++
		if fn.Source == SourceRuntimeProfile {
			sum.RuntimeFindings++
		}
		switch fn.Verdict {
		case VerdictPassNativeGCP:
			sum.PassNativeGCP++
		case VerdictPassStage1:
			sum.PassStage1++
		case VerdictWarnConfigOrScale:
			sum.WarnConfigOrScale++
		case VerdictBlockerUnsupported:
			sum.BlockerUnsupported++
		case VerdictUnknownUnverified:
			sum.UnknownUnverified++
		}
		bs, ok := bridgeMap[fn.BridgeSlug]
		if !ok {
			bs = &BridgeSummary{
				BridgeID:        fn.BridgeID,
				BridgeSlug:      fn.BridgeSlug,
				TerraformModule: fn.TerraformModule,
				Verdicts:        make(map[string]int),
			}
			bridgeMap[fn.BridgeSlug] = bs
		}
		bs.FindingsCount++
		bs.Verdicts[fn.Verdict]++
	}

	if sum.TotalFindings == 0 {
		sum.ReadinessScore = nil
	} else {
		weighted := float64(sum.PassNativeGCP+sum.PassStage1) + 0.5*float64(sum.WarnConfigOrScale)
		score := math.Round((weighted/float64(sum.TotalFindings))*1000.0) / 10.0
		sum.ReadinessScore = &score
	}

	slugs := make([]string, 0, len(bridgeMap))
	for k := range bridgeMap {
		slugs = append(slugs, k)
	}
	sort.Strings(slugs)
	bridges := make([]BridgeSummary, 0, len(slugs))
	for _, k := range slugs {
		bridges = append(bridges, *bridgeMap[k])
	}

	return &ScanResult{
		TargetPath:     targetPath,
		ScannedFiles:   scannedFiles,
		Bridges:        bridges,
		Findings:       findings,
		Summary:        sum,
		RuntimeProfile: rtSummary,
	}, nil
}
