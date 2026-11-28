package state

import (
	"sync/atomic"
)

// Stats holds atomic counters exposed via GET /_debug/stats.
type Stats struct {
	STSExchanges         atomic.Int64
	IAMTokenCalls        atomic.Int64
	SecretAccessCalls    atomic.Int64
	KMSEncryptCalls      atomic.Int64
	KMSDecryptCalls      atomic.Int64
	ParameterCalls       atomic.Int64
	TaskCalls            atomic.Int64
	EventarcPublishCalls atomic.Int64
	VertexCalls          atomic.Int64
	ModelArmorCalls      atomic.Int64
	WorkflowExecutions   atomic.Int64
	IdentityCalls        atomic.Int64
	FaultsInjected       atomic.Int64
	TotalRequests        atomic.Int64
}

// StatsSnapshot is the JSON-serializable view of Stats.
type StatsSnapshot struct {
	STSExchanges         int64 `json:"sts_exchanges"`
	IAMTokenCalls        int64 `json:"iam_token_calls"`
	SecretAccessCalls    int64 `json:"secret_access_calls"`
	KMSEncryptCalls      int64 `json:"kms_encrypt_calls"`
	KMSDecryptCalls      int64 `json:"kms_decrypt_calls"`
	ParameterCalls       int64 `json:"parameter_calls"`
	TaskCalls            int64 `json:"task_calls"`
	EventarcPublishCalls int64 `json:"eventarc_publish_calls"`
	VertexCalls          int64 `json:"vertex_calls"`
	ModelArmorCalls      int64 `json:"modelarmor_calls"`
	WorkflowExecutions   int64 `json:"workflow_executions"`
	IdentityCalls        int64 `json:"identity_calls"`
	FaultsInjected       int64 `json:"faults_injected"`
	TotalRequests        int64 `json:"total_requests"`
}

// Snapshot returns an atomic point-in-time snapshot of all counters.
func (s *Stats) Snapshot() StatsSnapshot {
	return StatsSnapshot{
		STSExchanges:         s.STSExchanges.Load(),
		IAMTokenCalls:        s.IAMTokenCalls.Load(),
		SecretAccessCalls:    s.SecretAccessCalls.Load(),
		KMSEncryptCalls:      s.KMSEncryptCalls.Load(),
		KMSDecryptCalls:      s.KMSDecryptCalls.Load(),
		ParameterCalls:       s.ParameterCalls.Load(),
		TaskCalls:            s.TaskCalls.Load(),
		EventarcPublishCalls: s.EventarcPublishCalls.Load(),
		VertexCalls:          s.VertexCalls.Load(),
		ModelArmorCalls:      s.ModelArmorCalls.Load(),
		WorkflowExecutions:   s.WorkflowExecutions.Load(),
		IdentityCalls:        s.IdentityCalls.Load(),
		FaultsInjected:       s.FaultsInjected.Load(),
		TotalRequests:        s.TotalRequests.Load(),
	}
}
