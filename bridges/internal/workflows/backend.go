package workflows

import (
	"context"
	"net/http"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

// StartExecutionInput is the normalized request for StartExecution / StartSyncExecution.
type StartExecutionInput struct {
	StateMachineARN string
	Name            string
	Input           string
	TraceHeader     string
	Express         bool
}

// ExecutionSummary represents one entry returned by ListExecutions.
type ExecutionSummary struct {
	ExecutionARN    string  `json:"executionArn"`
	StateMachineARN string  `json:"stateMachineArn"`
	Name            string  `json:"name"`
	Status          string  `json:"status"`
	StartDate       float64 `json:"startDate"`
	StopDate        float64 `json:"stopDate,omitempty"`
}

// StateMachineInfo represents Step Functions state machine metadata.
type StateMachineInfo struct {
	StateMachineARN string  `json:"stateMachineArn"`
	Name            string  `json:"name"`
	Status          string  `json:"status"`
	Definition      string  `json:"definition"`
	RoleARN         string  `json:"roleArn"`
	Type            string  `json:"type"`
	CreationDate    float64 `json:"creationDate"`
}

// CreateStateMachineInput represents CreateStateMachine parameters.
type CreateStateMachineInput struct {
	Name       string
	Definition string
	RoleARN    string
	Type       string
}

// UpdateStateMachineInput represents UpdateStateMachine parameters.
type UpdateStateMachineInput struct {
	StateMachineARN string
	Definition      string
	RoleARN         string
}

// Backend defines the execution and state machine backend contract.
type Backend interface {
	ReadinessCheck(ctx context.Context) error
	StartExecution(ctx context.Context, req StartExecutionInput) (*ExecutionRecord, error)
	StartSyncExecution(ctx context.Context, req StartExecutionInput) (*ExecutionRecord, error)
	DescribeExecution(ctx context.Context, execARN string) (*ExecutionRecord, error)
	GetExecutionHistory(ctx context.Context, execARN string, reverseOrder bool) ([]HistoryEvent, error)
	ListExecutions(ctx context.Context, smARN string, statusFilter string) ([]ExecutionSummary, error)
	StopExecution(ctx context.Context, execARN, errCode, cause string) (float64, error)
	SendTaskSuccess(ctx context.Context, rawToken, output string) error
	SendTaskFailure(ctx context.Context, rawToken, errCode, cause string) error
	SendTaskHeartbeat(ctx context.Context, rawToken string) error
	DescribeStateMachine(ctx context.Context, smARN string) (*StateMachineInfo, error)
	ListStateMachines(ctx context.Context) ([]StateMachineInfo, error)
	CreateStateMachine(ctx context.Context, req CreateStateMachineInput) (*StateMachineInfo, error)
	UpdateStateMachine(ctx context.Context, req UpdateStateMachineInput) (float64, error)
	DeleteStateMachine(ctx context.Context, smARN string) error
}

func mapGCPStateToSFN(gcpState string) string {
	switch gcpState {
	case "ACTIVE":
		return "RUNNING"
	case "SUCCEEDED":
		return "SUCCEEDED"
	case "FAILED":
		return "FAILED"
	case "CANCELLED":
		return "ABORTED"
	default:
		return "RUNNING"
	}
}

func mapSFNStatusToGCPFilter(status string) string {
	switch status {
	case "RUNNING":
		return "ACTIVE"
	case "SUCCEEDED":
		return "SUCCEEDED"
	case "FAILED":
		return "FAILED"
	case "ABORTED":
		return "CANCELLED"
	default:
		return ""
	}
}

func executionDoesNotExistErr(execARN string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		Code:       "ExecutionDoesNotExist",
		HTTPStatus: http.StatusBadRequest,
		Message:    "Execution Does Not Exist: " + execARN,
		ExtraHeaders: map[string]string{
			"X-Bridge-Error-Origin": "bridge-validation",
		},
	}
}

func stateMachineDoesNotExistErr(smARN string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindContainerNotFound,
		Code:       "StateMachineDoesNotExist",
		HTTPStatus: http.StatusBadRequest,
		Message:    "State Machine Does Not Exist: " + smARN,
		ExtraHeaders: map[string]string{
			"X-Bridge-Error-Origin": "bridge-validation",
		},
	}
}

func taskTimedOutErr(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindLockLost,
		Code:       "TaskTimedOut",
		HTTPStatus: http.StatusBadRequest,
		Message:    msg,
		ExtraHeaders: map[string]string{
			"X-Bridge-Error-Origin": "bridge-validation",
		},
	}
}
