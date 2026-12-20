package workflows

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

// HistoryEvent represents a Step Functions GetExecutionHistory entry.
type HistoryEvent struct {
	ID                             int64                           `json:"id"`
	Timestamp                      float64                         `json:"timestamp"`
	Type                           string                          `json:"type"`
	PreviousEventID                int64                           `json:"previousEventId,omitempty"`
	ExecutionStartedEventDetails   *ExecutionStartedEventDetails   `json:"executionStartedEventDetails,omitempty"`
	ExecutionSucceededEventDetails *ExecutionSucceededEventDetails `json:"executionSucceededEventDetails,omitempty"`
	ExecutionFailedEventDetails    *ExecutionFailedEventDetails    `json:"executionFailedEventDetails,omitempty"`
	ExecutionAbortedEventDetails   *ExecutionAbortedEventDetails   `json:"executionAbortedEventDetails,omitempty"`
	TaskStateEnteredEventDetails   *StateEnteredEventDetails       `json:"stateEnteredEventDetails,omitempty"`
	TaskStateExitedEventDetails    *StateExitedEventDetails        `json:"stateExitedEventDetails,omitempty"`
	TaskSucceededEventDetails      *TaskSucceededEventDetails      `json:"taskSucceededEventDetails,omitempty"`
	TaskFailedEventDetails         *TaskFailedEventDetails         `json:"taskFailedEventDetails,omitempty"`
}

type ExecutionStartedEventDetails struct {
	Input   string `json:"input,omitempty"`
	RoleARN string `json:"roleArn,omitempty"`
}

type ExecutionSucceededEventDetails struct {
	Output string `json:"output,omitempty"`
}

type ExecutionFailedEventDetails struct {
	Error string `json:"error,omitempty"`
	Cause string `json:"cause,omitempty"`
}

type ExecutionAbortedEventDetails struct {
	Error string `json:"error,omitempty"`
	Cause string `json:"cause,omitempty"`
}

type StateEnteredEventDetails struct {
	Name  string `json:"name"`
	Input string `json:"input,omitempty"`
}

type StateExitedEventDetails struct {
	Name   string `json:"name"`
	Output string `json:"output,omitempty"`
}

type TaskSucceededEventDetails struct {
	Resource     string `json:"resource,omitempty"`
	ResourceType string `json:"resourceType,omitempty"`
	Output       string `json:"output,omitempty"`
}

type TaskFailedEventDetails struct {
	Resource     string `json:"resource,omitempty"`
	ResourceType string `json:"resourceType,omitempty"`
	Error        string `json:"error,omitempty"`
	Cause        string `json:"cause,omitempty"`
}

// ExecutionRecord tracks correlated AWS Step Functions and Cloud Workflows execution state.
type ExecutionRecord struct {
	ExecutionARN     string
	StateMachineARN  string
	WorkflowName     string
	Name             string
	GCPExecName      string
	CallbackID       string
	CallbackURL      string
	TaskToken        string
	Input            string
	InputHash        string
	Status           string // RUNNING, SUCCEEDED, FAILED, ABORTED, TIMED_OUT
	Output           string
	Error            string
	Cause            string
	StartDate        float64
	StopDate         float64
	CreatedAt        time.Time
	LastHeartbeatAt  time.Time
	StatusOverride   bool
	CallbackInFlight bool
	CallbackResolved bool
	Events           []HistoryEvent
}

type idempReservation struct {
	done chan struct{}
}

// ExecutionStore provides thread-safe 90-day (stateMachineArn, name) idempotency
// and execution correlation state.
type ExecutionStore struct {
	mu       sync.RWMutex
	ttl      time.Duration
	nowFn    func() time.Time
	byARN    map[string]*ExecutionRecord
	byIdemp  map[string]string // stateMachineArn\x00name -> executionArn
	byGCP    map[string]string // gcpExecName -> executionArn
	inFlight map[string]*idempReservation
}

// NewExecutionStore constructs an ExecutionStore with the given idempotency TTL.
func NewExecutionStore(ttl time.Duration) *ExecutionStore {
	if ttl <= 0 {
		ttl = DefaultIdempotencyTTL
	}
	return &ExecutionStore{
		ttl:      ttl,
		nowFn:    func() time.Time { return time.Now().UTC() },
		byARN:    make(map[string]*ExecutionRecord),
		byIdemp:  make(map[string]string),
		byGCP:    make(map[string]string),
		inFlight: make(map[string]*idempReservation),
	}
}

// CanonicalizeAndHashJSON validates raw as strict single-document JSON (empty -> "{}")
// and returns the canonical JSON string and its SHA-256 hex digest.
func CanonicalizeAndHashJSON(raw string, errCode string) (string, string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		trimmed = "{}"
	}
	var decoded any
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&decoded); err != nil {
		return "", "", invalidJSONInputErr(errCode, "invalid JSON payload: "+err.Error())
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return "", "", invalidJSONInputErr(errCode, "trailing tokens after JSON payload")
	}
	canonBytes, err := json.Marshal(decoded)
	if err != nil {
		return "", "", invalidJSONInputErr(errCode, "failed to normalize JSON payload")
	}
	sum := sha256.Sum256(canonBytes)
	return string(canonBytes), hex.EncodeToString(sum[:]), nil
}

func invalidJSONInputErr(code, msg string) *errmap.DomainError {
	if code == "" {
		code = "InvalidExecutionInput"
	}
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

func idempKey(smARN, name string) string {
	return smARN + "\x00" + name
}

func executionAlreadyExistsErr(execARN string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindAlreadyExists,
		Code:       "ExecutionAlreadyExists",
		HTTPStatus: http.StatusBadRequest,
		Message:    "Execution Already Exists: " + execARN,
		ExtraHeaders: map[string]string{
			"X-Bridge-Error-Origin": "bridge-validation",
		},
	}
}

// CheckIdempotency checks whether (smARN, name) already ran within the 90-day window.
// Returns (existingRecordCopy, true, nil) on idempotent match, (nil, false, nil) if new/expired,
// or ExecutionAlreadyExists error if input differs or existing execution failed/aborted.
func (s *ExecutionStore) CheckIdempotency(smARN, name, inputHash string) (*ExecutionRecord, bool, error) {
	if name == "" {
		return nil, false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	key := idempKey(smARN, name)
	execARN, ok := s.byIdemp[key]
	if !ok {
		return nil, false, nil
	}
	rec, exists := s.byARN[execARN]
	if !exists {
		delete(s.byIdemp, key)
		return nil, false, nil
	}
	if s.nowFn().Sub(rec.CreatedAt) > s.ttl {
		delete(s.byIdemp, key)
		return nil, false, nil
	}
	if rec.InputHash == inputHash && (rec.Status == "RUNNING" || rec.Status == "SUCCEEDED") {
		return cloneExecutionRecord(rec), true, nil
	}
	return nil, false, executionAlreadyExistsErr(execARN)
}

// AcquireIdempotency checks (smARN, name) idempotency or reserves an exclusive
// in-flight slot so concurrent StartExecution callers cannot create duplicate executions.
// When isHit == false and err == nil, callers MUST invoke release(rec, createErr) (e.g., via defer).
func (s *ExecutionStore) AcquireIdempotency(
	ctx context.Context,
	smARN, name, inputHash string,
) (existing *ExecutionRecord, isHit bool, release func(*ExecutionRecord, error), err error) {
	noop := func(*ExecutionRecord, error) {}
	if name == "" {
		return nil, false, noop, nil
	}
	key := idempKey(smARN, name)

	for {
		s.mu.Lock()
		if execARN, ok := s.byIdemp[key]; ok {
			rec, exists := s.byARN[execARN]
			if !exists || s.nowFn().Sub(rec.CreatedAt) > s.ttl {
				delete(s.byIdemp, key)
			} else if rec.InputHash == inputHash && (rec.Status == "RUNNING" || rec.Status == "SUCCEEDED") {
				cp := cloneExecutionRecord(rec)
				s.mu.Unlock()
				return cp, true, noop, nil
			} else {
				s.mu.Unlock()
				return nil, false, noop, executionAlreadyExistsErr(execARN)
			}
		}

		if res, waiting := s.inFlight[key]; waiting {
			ch := res.done
			s.mu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return nil, false, noop, errmap.FromError(ctx.Err())
			}
		}

		res := &idempReservation{done: make(chan struct{})}
		s.inFlight[key] = res
		s.mu.Unlock()

		var once sync.Once
		rel := func(rec *ExecutionRecord, createErr error) {
			once.Do(func() {
				s.mu.Lock()
				if createErr == nil && rec != nil && rec.ExecutionARN != "" {
					cp := cloneExecutionRecord(rec)
					s.byARN[cp.ExecutionARN] = cp
					if cp.StateMachineARN != "" && cp.Name != "" {
						s.byIdemp[idempKey(cp.StateMachineARN, cp.Name)] = cp.ExecutionARN
					}
					if cp.GCPExecName != "" {
						s.byGCP[cp.GCPExecName] = cp.ExecutionARN
					}
				}
				delete(s.inFlight, key)
				close(res.done)
				s.mu.Unlock()
			})
		}
		return nil, false, rel, nil
	}
}

func isCallbackTerminatedLocked(rec *ExecutionRecord) bool {
	return rec.Status == "ABORTED" || rec.Status == "FAILED" || rec.Status == "TIMED_OUT" ||
		rec.CallbackResolved ||
		(rec.Status == "SUCCEEDED" && (rec.CallbackID != "" || rec.StatusOverride))
}

// ClaimCallback atomically verifies token metadata and terminal/replay state and
// marks the execution's callback in-flight so concurrent or replayed callbacks fail closed.
func (s *ExecutionStore) ClaimCallback(tok TokenPayload) (*ExecutionRecord, error) {
	if !tok.Sealed {
		return nil, invalidTokenErr("Invalid Token: unsealed taskToken rejected")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byARN[tok.ExecARN]
	if !ok {
		return nil, invalidTokenErr("Invalid Token: execution not found for taskToken")
	}
	if subtle.ConstantTimeCompare([]byte(tok.CallbackURL), []byte(rec.CallbackURL)) != 1 {
		return nil, invalidTokenErr("Invalid Token: callbackUrl mismatch")
	}
	if subtle.ConstantTimeCompare([]byte(tok.CallbackID), []byte(rec.CallbackID)) != 1 {
		return nil, invalidTokenErr("Invalid Token: callbackId mismatch")
	}
	if isCallbackTerminatedLocked(rec) || rec.CallbackInFlight {
		return nil, taskTimedOutErr("Task timed out or execution already terminated")
	}
	rec.CallbackInFlight = true
	return cloneExecutionRecord(rec), nil
}

// CompleteCallback atomically verifies that the execution has not entered a
// terminal state (e.g. ABORTED via concurrent StopExecution) before applying fn.
func (s *ExecutionStore) CompleteCallback(execARN string, fn func(*ExecutionRecord)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byARN[execARN]
	if !ok {
		return invalidTokenErr("Invalid Token: execution not found for taskToken")
	}
	if isCallbackTerminatedLocked(rec) {
		rec.CallbackInFlight = false
		return taskTimedOutErr("Task timed out or execution already terminated")
	}
	fn(rec)
	rec.CallbackInFlight = false
	rec.CallbackResolved = true
	return nil
}

// AbortCallbackClaim clears CallbackInFlight if an upstream callback POST fails before completion.
func (s *ExecutionStore) AbortCallbackClaim(execARN string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.byARN[execARN]; ok {
		rec.CallbackInFlight = false
	}
}

// Put stores or updates an ExecutionRecord.
func (s *ExecutionStore) Put(rec *ExecutionRecord) {
	if rec == nil || rec.ExecutionARN == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := cloneExecutionRecord(rec)
	s.byARN[cp.ExecutionARN] = cp
	if cp.StateMachineARN != "" && cp.Name != "" {
		s.byIdemp[idempKey(cp.StateMachineARN, cp.Name)] = cp.ExecutionARN
	}
	if cp.GCPExecName != "" {
		s.byGCP[cp.GCPExecName] = cp.ExecutionARN
	}
}

// Get returns a copy of the ExecutionRecord for execARN, if tracked.
func (s *ExecutionStore) Get(execARN string) (*ExecutionRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.byARN[execARN]
	if !ok {
		return nil, false
	}
	return cloneExecutionRecord(rec), true
}

// ListByStateMachine returns all tracked executions for smARN (optionally filtered by status).
func (s *ExecutionStore) ListByStateMachine(smARN, statusFilter string) []*ExecutionRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*ExecutionRecord
	for _, rec := range s.byARN {
		if rec.StateMachineARN != smARN {
			continue
		}
		if statusFilter != "" && rec.Status != statusFilter {
			continue
		}
		out = append(out, cloneExecutionRecord(rec))
	}
	return out
}

// Update mutates an existing ExecutionRecord atomically under lock.
func (s *ExecutionStore) Update(execARN string, fn func(*ExecutionRecord)) (*ExecutionRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byARN[execARN]
	if !ok {
		return nil, false
	}
	fn(rec)
	return cloneExecutionRecord(rec), true
}

func cloneExecutionRecord(rec *ExecutionRecord) *ExecutionRecord {
	if rec == nil {
		return nil
	}
	cp := *rec
	if len(rec.Events) > 0 {
		cp.Events = make([]HistoryEvent, len(rec.Events))
		copy(cp.Events, rec.Events)
	}
	return &cp
}

// Ensure bytes import used when canonicalizing or comparing if needed.
var _ = bytes.TrimSpace
