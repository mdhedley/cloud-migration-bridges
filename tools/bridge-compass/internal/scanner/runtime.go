package scanner

import (
	"fmt"
	"path/filepath"
	"sort"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/observe"
)

const SourceRuntimeProfile = "runtime-profile"

func resolveBridgeTarget(bridgeID string) serviceTarget {
	norm := strings.ToLower(strings.TrimSpace(bridgeID))
	switch norm {
	case "aws-dynamodb":
		return targetDynamoDB
	case "azure-cosmos-nosql":
		return targetCosmos
	case "aws-sqs-sns":
		return targetSQSSNS
	case "azure-servicebus-queues":
		return targetServiceBus
	case "aws-eventbridge", "aws-eventbridge-kinesis":
		return targetEventBridge
	case "aws-kinesis":
		return targetKinesis
	case "azure-eventgrid", "azure-eventgrid-eventhubs":
		return targetEventGrid
	case "azure-eventhubs":
		return targetEventHubs
	case "aws-s3-advanced", "storage-s3-azureblob":
		return targetS3
	case "azure-blob-storage":
		return targetAzureBlob
	case "secrets-config-kms", "secrets-kms-serverless":
		return targetSecretsKMS
	case "serverless-runtime-shims":
		return targetServerless
	case "genai-bedrock-aoai":
		return targetGenAI
	case "workflows-stepfunctions":
		return targetWorkflows
	case "identity-cognito-entra":
		return targetIdentity
	case "firestore-mongodb", "native-gcp":
		return targetNativeMongo
	default:
		if norm == "" {
			norm = "unknown-bridge"
		}
		return serviceTarget{
			BridgeID:        norm,
			BridgeSlug:      norm,
			TerraformModule: "//terraform/modules/" + norm,
		}
	}
}

func scanRuntimeProfile(profilePath string, engine *ruleEngine) ([]Finding, *RuntimeProfileSummary, error) {
	records, err := observe.ParseSummaryNDJSON(profilePath)
	if err != nil {
		return nil, nil, err
	}

	exprSet := make(map[string]bool)
	sqlSet := make(map[string]bool)
	guardSet := make(map[string]bool)
	unmappedSet := make(map[string]bool)

	var totalReq uint64
	findings := make([]Finding, 0, len(records))
	baseName := filepath.Base(profilePath)

	for i, rec := range records {
		totalReq += rec.Count
		target := resolveBridgeTarget(rec.BridgeID)
		verdict, canonicalOp, reason, recommendation := engine.classifyOperation(target, rec.SourceOp, "")

		// Check dynamic expression AST skeletons and Cosmos SQL skeletons.
		if len(rec.ExprSkeletons) > 0 {
			for _, sk := range rec.ExprSkeletons {
				if strings.TrimSpace(sk) != "" {
					exprSet[sk] = true
				}
			}
			if verdict == VerdictPassStage1 || verdict == VerdictPassNativeGCP {
				reason = fmt.Sprintf("%s (runtime dynamic expression skeleton: %s)", reason, strings.Join(rec.ExprSkeletons, "; "))
			}
		}

		if sk := strings.TrimSpace(rec.SQLSkeleton); sk != "" {
			sqlSet[sk] = true
			upperSQL := strings.ToUpper(sk)
			if strings.Contains(upperSQL, "ST_") || strings.Contains(upperSQL, "UDF.") || strings.Contains(upperSQL, " OVER(") || strings.Contains(upperSQL, " OVER ") {
				verdict = VerdictBlockerUnsupported
				reason = fmt.Sprintf("Runtime Cosmos SQL AST skeleton invokes unsupported spatial/UDF/window builtin (%s).", sk)
				recommendation = "Rewrite Cosmos SQL query to supported built-ins or evaluate in application tier (Stage 2/3)."
			} else if verdict == VerdictPassStage1 || verdict == VerdictPassNativeGCP {
				reason = fmt.Sprintf("%s (runtime SQL skeleton: %s)", reason, sk)
			}
		}

		// Check semantic_guard triggers recorded at runtime.
		if guard := strings.TrimSpace(rec.SemanticGuard); guard != "" {
			guardSet[guard] = true
			switch guard {
			case "cosmos.unsupported_sql_builtin":
				verdict = VerdictBlockerUnsupported
				reason = fmt.Sprintf("Runtime semantic_guard=%s triggered (%s, %s, count=%d).", guard, rec.SourceOp, rec.StatusClass, rec.Count)
				recommendation = "Remove unsupported spatial/UDF/window SQL construct; not relaxable under strict or relaxed mode."
			case "ddb.transact_limit_exceeded", "azblob.pageblob_unaligned_or_unsupported":
				if verdict != VerdictBlockerUnsupported {
					verdict = VerdictWarnConfigOrScale
				}
				reason = fmt.Sprintf("Runtime non-relaxable semantic_guard=%s triggered (%s, %s, count=%d).", guard, rec.SourceOp, rec.StatusClass, rec.Count)
				recommendation = semanticGuardRecommendation(guard, target)
			default:
				if verdict != VerdictBlockerUnsupported {
					verdict = VerdictWarnConfigOrScale
				}
				reason = fmt.Sprintf("Runtime semantic_guard=%s triggered (%s, %s, count=%d).", guard, rec.SourceOp, rec.StatusClass, rec.Count)
				recommendation = semanticGuardRecommendation(guard, target)
			}
		}

		// Check unmapped_feature triggers recorded at runtime.
		if uf := strings.TrimSpace(rec.UnmappedFeature); uf != "" {
			unmappedSet[uf] = true
			if verdict != VerdictBlockerUnsupported {
				verdict = VerdictWarnConfigOrScale
			}
			reason = fmt.Sprintf("Runtime unmapped_feature=%s triggered during %s (count=%d).", uf, rec.SourceOp, rec.Count)
			if recommendation == "" || strings.HasPrefix(recommendation, "Deploy ") {
				recommendation = fmt.Sprintf("Audit usage of %s and plan Stage 3 native GCP cutover via %s.", uf, target.TerraformModule)
			}
		}

		symbol := rec.SourceOp
		if len(rec.ExprSkeletons) > 0 {
			symbol = fmt.Sprintf("%s [%s]", rec.SourceOp, strings.Join(rec.ExprSkeletons, "; "))
		} else if rec.SQLSkeleton != "" {
			symbol = fmt.Sprintf("%s [%s]", rec.SourceOp, rec.SQLSkeleton)
		}

		findings = append(findings, Finding{
			File:            baseName,
			Line:            i + 1,
			Column:          1,
			Language:        "runtime",
			Source:          SourceRuntimeProfile,
			BridgeID:        target.BridgeID,
			BridgeSlug:      target.BridgeSlug,
			TerraformModule: target.TerraformModule,
			Symbol:          symbol,
			Operation:       canonicalOp,
			Verdict:         verdict,
			Reason:          reason,
			Recommendation:  recommendation,
			ExprSkeletons:   append([]string(nil), rec.ExprSkeletons...),
			SQLSkeleton:     rec.SQLSkeleton,
			SemanticGuard:   rec.SemanticGuard,
			UnmappedFeature: rec.UnmappedFeature,
			ObservedCount:   rec.Count,
		})
	}

	summary := &RuntimeProfileSummary{
		ProfilePath:           profilePath,
		RecordsProcessed:      len(records),
		TotalObservedRequests: totalReq,
		DynamicExprSkeletons:  sortedKeys(exprSet),
		DynamicSQLSkeletons:   sortedKeys(sqlSet),
		SemanticGuardsHit:     sortedKeys(guardSet),
		UnmappedFeaturesHit:   sortedKeys(unmappedSet),
	}
	return findings, summary, nil
}

func semanticGuardRecommendation(guard string, target serviceTarget) string {
	switch guard {
	case "ddb.gsi_consistent_read":
		return "Switch backend_profile = \"cloud-spanner\" for strongly consistent GSIs or explicitly opt in via BRIDGE_ALLOW_RELAXED_SEMANTICS=ddb.gsi_consistent_read."
	case "ddb.transact_limit_exceeded":
		return "Use backend_profile = \"firestore-native\" or \"cloud-spanner\" (cloud-bigtable does not support multi-row ACID transactions)."
	case "cosmos.consistency_level_mismatch":
		return "Use backend_profile = \"cloud-spanner\" for Linearizable consistency or downgrade client consistency to Session/BoundedStaleness."
	case "sqs.visibility_exceeds_max_heartbeat":
		return "Set Cloud Run cpu_idle = false and tune BRIDGE_MAX_LEASE_DURATION, or cap VisibilityTimeout <= 12h."
	case "s3.non_uniform_acl_grant":
		return "Replace object ACLs with GCS Bucket-level IAM (UBLA) or allow relaxed ACL ignoring via BRIDGE_ALLOW_RELAXED_SEMANTICS=s3.non_uniform_acl_grant."
	case "azblob.pageblob_unaligned_or_unsupported":
		return "Set enable_pageblob_profile = true in " + target.TerraformModule + " and ensure 512-byte aligned page ranges."
	default:
		return "Review strict semantic guard configuration in " + target.TerraformModule + " (BRIDGE_SEMANTIC_MODE / BACKEND_PROFILE)."
	}
}

func sortedKeys(m map[string]bool) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
