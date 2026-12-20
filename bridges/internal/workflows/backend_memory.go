package workflows

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

// MemoryBackend implements Backend completely in-memory for Layer 1 unit tests.
type MemoryBackend struct {
	cfg   Config
	store *ExecutionStore
	codec *TaskTokenCodec
	seq   atomic.Int64

	mu            sync.RWMutex
	stateMachines map[string]*StateMachineInfo
}

// NewMemoryBackend constructs an in-memory workflows backend.
func NewMemoryBackend(cfg Config) *MemoryBackend {
	sms := make(map[string]*StateMachineInfo)
	for _, cat := range cfg.WorkflowCatalog {
		smARN := cat.StateMachineARN
		if smARN == "" && cat.Name != "" {
			smARN = "arn:aws:states:" + cfg.DefaultAWSRegion + ":" + cfg.AWSAccountID + ":stateMachine:" + cat.Name
		}
		if smARN != "" {
			def := cat.Definition
			if def == "" {
				def = `{"StartAt":"Start","States":{"Start":{"Type":"Pass","End":true}}}`
			}
			typ := cat.Type
			if typ == "" {
				typ = "STANDARD"
			}
			sms[smARN] = &StateMachineInfo{
				StateMachineARN: smARN,
				Name:            cat.Name,
				Status:          "ACTIVE",
				Definition:      def,
				RoleARN:         cat.RoleARN,
				Type:            typ,
				CreationDate:    EpochSeconds(time.Now().UTC()),
			}
		}
	}
	return &MemoryBackend{
		cfg:           cfg,
		store:         NewExecutionStore(cfg.IdempotencyTTL),
		codec:         NewTaskTokenCodecWithOptions(cfg.TaskTokenSecret, cfg.TaskTokenTTL, nil),
		stateMachines: sms,
	}
}

func (m *MemoryBackend) ReadinessCheck(context.Context) error {
	return nil
}

func (m *MemoryBackend) StartExecution(ctx context.Context, req StartExecutionInput) (*ExecutionRecord, error) {
	target, err := m.cfg.ResolveStateMachine(req.StateMachineARN)
	if err != nil {
		return nil, err
	}
	canonIn, inHash, err := CanonicalizeAndHashJSON(req.Input, "InvalidExecutionInput")
	if err != nil {
		return nil, err
	}
	rawIn := req.Input
	if strings.TrimSpace(rawIn) == "" {
		rawIn = "{}"
	}

	name := strings.TrimSpace(req.Name)
	if name == "" {
		name = uuid.NewString()
	}
	existing, hit, release, err := m.store.AcquireIdempotency(ctx, target.StateMachineARN, name, inHash)
	if err != nil {
		return nil, err
	}
	if hit {
		return existing, nil
	}
	committed := false
	defer func() {
		if !committed {
			release(nil, errors.New("aborted"))
		}
	}()

	now := time.Now().UTC()
	nowEpoch := EpochSeconds(now)
	execARN := BuildExecutionARN(target, name, req.Express)
	n := m.seq.Add(1)

	isCallback := strings.Contains(canonIn, "waitForCallback") || strings.Contains(canonIn, "callback")
	status := "SUCCEEDED"
	stopEpoch := nowEpoch
	output := `{"status":"completed"}`
	cbID := ""
	tokStr := ""
	events := []HistoryEvent{
		{
			ID:        1,
			Timestamp: nowEpoch,
			Type:      "ExecutionStarted",
			ExecutionStartedEventDetails: &ExecutionStartedEventDetails{
				Input: rawIn,
			},
		},
	}

	if isCallback {
		status = "RUNNING"
		stopEpoch = 0
		output = ""
		cbID = "cb-" + formatInt64(n)
		tokStr, _ = m.codec.Seal(TokenPayload{
			ExecARN:    execARN,
			CallbackID: cbID,
			IssuedAt:   now.Unix(),
		})
	} else {
		events = append(events, HistoryEvent{
			ID:              2,
			PreviousEventID: 1,
			Timestamp:       nowEpoch,
			Type:            "ExecutionSucceeded",
			ExecutionSucceededEventDetails: &ExecutionSucceededEventDetails{
				Output: output,
			},
		})
	}

	rec := &ExecutionRecord{
		ExecutionARN:    execARN,
		StateMachineARN: target.StateMachineARN,
		WorkflowName:    target.WorkflowName,
		Name:            name,
		CallbackID:      cbID,
		TaskToken:       tokStr,
		Input:           rawIn,
		InputHash:       inHash,
		Status:          status,
		Output:          output,
		StartDate:       nowEpoch,
		StopDate:        stopEpoch,
		CreatedAt:       now,
		LastHeartbeatAt: now,
		Events:          events,
	}
	release(rec, nil)
	committed = true
	return cloneExecutionRecord(rec), nil
}

func (m *MemoryBackend) StartSyncExecution(ctx context.Context, req StartExecutionInput) (*ExecutionRecord, error) {
	req.Express = true
	rec, err := m.StartExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	if rec.Status == "RUNNING" {
		m.store.Update(rec.ExecutionARN, func(r *ExecutionRecord) {
			r.Status = "SUCCEEDED"
			r.StatusOverride = true
			r.CallbackResolved = true
			r.Output = `{"status":"completed"}`
			r.StopDate = EpochSeconds(time.Now().UTC())
		})
		rec, _ = m.store.Get(rec.ExecutionARN)
	}
	return rec, nil
}

func (m *MemoryBackend) DescribeExecution(_ context.Context, execARN string) (*ExecutionRecord, error) {
	if _, err := m.cfg.ParseExecutionARN(execARN); err != nil {
		return nil, err
	}
	rec, ok := m.store.Get(execARN)
	if !ok {
		return nil, executionDoesNotExistErr(execARN)
	}
	return rec, nil
}

func (m *MemoryBackend) GetExecutionHistory(_ context.Context, execARN string, reverseOrder bool) ([]HistoryEvent, error) {
	rec, ok := m.store.Get(execARN)
	if !ok {
		return nil, executionDoesNotExistErr(execARN)
	}
	events := append([]HistoryEvent(nil), rec.Events...)
	if reverseOrder {
		for i, j := 0, len(events)-1; i < j; i, j = i+1, j-1 {
			events[i], events[j] = events[j], events[i]
		}
	}
	return events, nil
}

func (m *MemoryBackend) ListExecutions(_ context.Context, smARN string, statusFilter string) ([]ExecutionSummary, error) {
	target, err := m.cfg.ResolveStateMachine(smARN)
	if err != nil {
		return nil, err
	}
	recs := m.store.ListByStateMachine(target.StateMachineARN, statusFilter)
	sort.Slice(recs, func(i, j int) bool {
		return recs[i].StartDate > recs[j].StartDate
	})
	out := make([]ExecutionSummary, 0, len(recs))
	for _, r := range recs {
		out = append(out, ExecutionSummary{
			ExecutionARN:    r.ExecutionARN,
			StateMachineARN: r.StateMachineARN,
			Name:            r.Name,
			Status:          r.Status,
			StartDate:       r.StartDate,
			StopDate:        r.StopDate,
		})
	}
	return out, nil
}

func (m *MemoryBackend) StopExecution(_ context.Context, execARN, errCode, cause string) (float64, error) {
	nowEpoch := EpochSeconds(time.Now().UTC())
	_, ok := m.store.Update(execARN, func(r *ExecutionRecord) {
		if isCallbackTerminatedLocked(r) {
			return
		}
		r.Status = "ABORTED"
		r.StatusOverride = true
		r.CallbackInFlight = false
		r.StopDate = nowEpoch
		r.Error = errCode
		r.Cause = cause
		prev := int64(len(r.Events))
		r.Events = append(r.Events, HistoryEvent{
			ID:              prev + 1,
			PreviousEventID: prev,
			Timestamp:       nowEpoch,
			Type:            "ExecutionAborted",
			ExecutionAbortedEventDetails: &ExecutionAbortedEventDetails{
				Error: errCode,
				Cause: cause,
			},
		})
	})
	if !ok {
		return 0, executionDoesNotExistErr(execARN)
	}
	return nowEpoch, nil
}

func (m *MemoryBackend) SendTaskSuccess(_ context.Context, rawToken, output string) error {
	if _, _, err := CanonicalizeAndHashJSON(output, "InvalidOutput"); err != nil {
		return err
	}
	tok, err := m.codec.Decode(rawToken)
	if err != nil {
		return err
	}
	rec, err := m.store.ClaimCallback(tok)
	if err != nil {
		return err
	}
	cbCompleted := false
	defer func() {
		if !cbCompleted {
			m.store.AbortCallbackClaim(rec.ExecutionARN)
		}
	}()
	nowEpoch := EpochSeconds(time.Now().UTC())
	if err := m.store.CompleteCallback(rec.ExecutionARN, func(r *ExecutionRecord) {
		r.Status = "SUCCEEDED"
		r.StatusOverride = true
		r.Output = output
		r.StopDate = nowEpoch
		prev := int64(len(r.Events))
		r.Events = append(r.Events,
			HistoryEvent{
				ID:              prev + 1,
				PreviousEventID: prev,
				Timestamp:       nowEpoch,
				Type:            "TaskSucceeded",
				TaskSucceededEventDetails: &TaskSucceededEventDetails{
					Output: output,
				},
			},
			HistoryEvent{
				ID:              prev + 2,
				PreviousEventID: prev + 1,
				Timestamp:       nowEpoch,
				Type:            "ExecutionSucceeded",
				ExecutionSucceededEventDetails: &ExecutionSucceededEventDetails{
					Output: output,
				},
			},
		)
	}); err != nil {
		return err
	}
	cbCompleted = true
	return nil
}

func (m *MemoryBackend) SendTaskFailure(_ context.Context, rawToken, errCode, cause string) error {
	tok, err := m.codec.Decode(rawToken)
	if err != nil {
		return err
	}
	rec, err := m.store.ClaimCallback(tok)
	if err != nil {
		return err
	}
	cbCompleted := false
	defer func() {
		if !cbCompleted {
			m.store.AbortCallbackClaim(rec.ExecutionARN)
		}
	}()
	nowEpoch := EpochSeconds(time.Now().UTC())
	if err := m.store.CompleteCallback(rec.ExecutionARN, func(r *ExecutionRecord) {
		r.Status = "FAILED"
		r.StatusOverride = true
		r.Error = errCode
		r.Cause = cause
		r.StopDate = nowEpoch
		prev := int64(len(r.Events))
		r.Events = append(r.Events,
			HistoryEvent{
				ID:              prev + 1,
				PreviousEventID: prev,
				Timestamp:       nowEpoch,
				Type:            "TaskFailed",
				TaskFailedEventDetails: &TaskFailedEventDetails{
					Error: errCode,
					Cause: cause,
				},
			},
			HistoryEvent{
				ID:              prev + 2,
				PreviousEventID: prev + 1,
				Timestamp:       nowEpoch,
				Type:            "ExecutionFailed",
				ExecutionFailedEventDetails: &ExecutionFailedEventDetails{
					Error: errCode,
					Cause: cause,
				},
			},
		)
	}); err != nil {
		return err
	}
	cbCompleted = true
	return nil
}

func (m *MemoryBackend) SendTaskHeartbeat(_ context.Context, rawToken string) error {
	tok, err := m.codec.Decode(rawToken)
	if err != nil {
		return err
	}
	rec, ok := m.store.Get(tok.ExecARN)
	if !ok {
		return invalidTokenErr("Invalid Token: execution not found")
	}
	if rec.Status != "RUNNING" {
		return taskTimedOutErr("Task is no longer active (status=" + rec.Status + ")")
	}
	m.store.Update(tok.ExecARN, func(r *ExecutionRecord) {
		r.LastHeartbeatAt = time.Now().UTC()
	})
	return nil
}

func (m *MemoryBackend) DescribeStateMachine(_ context.Context, smARN string) (*StateMachineInfo, error) {
	target, err := m.cfg.ResolveStateMachine(smARN)
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	sm, ok := m.stateMachines[target.StateMachineARN]
	m.mu.RUnlock()
	if ok {
		cp := *sm
		return &cp, nil
	}
	return &StateMachineInfo{
		StateMachineARN: target.StateMachineARN,
		Name:            target.WorkflowName,
		Status:          "ACTIVE",
		Definition:      `{"StartAt":"Start","States":{"Start":{"Type":"Pass","End":true}}}`,
		RoleARN:         "arn:aws:iam::" + target.AWSAccountID + ":role/stepfunctions-exec",
		Type:            "STANDARD",
		CreationDate:    EpochSeconds(time.Now().UTC()),
	}, nil
}

func (m *MemoryBackend) ListStateMachines(_ context.Context) ([]StateMachineInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	keys := make([]string, 0, len(m.stateMachines))
	for k := range m.stateMachines {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]StateMachineInfo, 0, len(keys))
	for _, k := range keys {
		out = append(out, *m.stateMachines[k])
	}
	return out, nil
}

func (m *MemoryBackend) CreateStateMachine(_ context.Context, req CreateStateMachineInput) (*StateMachineInfo, error) {
	target, err := m.cfg.ResolveStateMachine(req.Name)
	if err != nil {
		return nil, err
	}
	typ := req.Type
	if typ == "" {
		typ = "STANDARD"
	}
	info := &StateMachineInfo{
		StateMachineARN: target.StateMachineARN,
		Name:            target.WorkflowName,
		Status:          "ACTIVE",
		Definition:      req.Definition,
		RoleARN:         req.RoleARN,
		Type:            typ,
		CreationDate:    EpochSeconds(time.Now().UTC()),
	}
	m.mu.Lock()
	m.stateMachines[info.StateMachineARN] = info
	m.mu.Unlock()
	cp := *info
	return &cp, nil
}

func (m *MemoryBackend) UpdateStateMachine(_ context.Context, req UpdateStateMachineInput) (float64, error) {
	target, err := m.cfg.ResolveStateMachine(req.StateMachineARN)
	if err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	sm, ok := m.stateMachines[target.StateMachineARN]
	if !ok {
		return 0, stateMachineDoesNotExistErr(req.StateMachineARN)
	}
	if req.Definition != "" {
		sm.Definition = req.Definition
	}
	if req.RoleARN != "" {
		sm.RoleARN = req.RoleARN
	}
	return EpochSeconds(time.Now().UTC()), nil
}

func (m *MemoryBackend) DeleteStateMachine(_ context.Context, smARN string) error {
	target, err := m.cfg.ResolveStateMachine(smARN)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.stateMachines, target.StateMachineARN)
	return nil
}
