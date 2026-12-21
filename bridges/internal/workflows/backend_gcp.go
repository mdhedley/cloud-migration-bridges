package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/workflows/asl"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

const maxUpstreamRespBytes = 8 << 20 // 8 MiB

type gcpExecutionError struct {
	Payload string `json:"payload,omitempty"`
	Context string `json:"context,omitempty"`
}

type gcpExecutionResp struct {
	Name       string             `json:"name"`
	State      string             `json:"state"`
	Argument   string             `json:"argument,omitempty"`
	Result     string             `json:"result,omitempty"`
	Error      *gcpExecutionError `json:"error,omitempty"`
	StartTime  string             `json:"startTime,omitempty"`
	EndTime    string             `json:"endTime,omitempty"`
	CallbackID string             `json:"callbackId,omitempty"`
}

type gcpStepEntry struct {
	Name       string `json:"name"`
	Step       string `json:"step"`
	State      string `json:"state"`
	CreateTime string `json:"createTime"`
}

type gcpWorkflowResp struct {
	Name           string `json:"name"`
	Description    string `json:"description,omitempty"`
	State          string `json:"state,omitempty"`
	CreateTime     string `json:"createTime,omitempty"`
	SourceContents string `json:"sourceContents,omitempty"`
}

// GCPBackend implements Backend against Cloud Workflows Executions v1 / Workflows v1
// (and mockgcp in Layer 2/E2E) with Layer 1/2 propagation and fault injection.
type GCPBackend struct {
	cfg          Config
	httpClient   *http.Client
	faultChecker *bridgeboot.FaultChecker
	store        *ExecutionStore
	codec        *TaskTokenCodec

	adcMu     sync.Mutex
	adcSource oauth2.TokenSource
	adcTried  bool
}

// NewGCPBackend constructs a GCPBackend targeting cfg.WorkflowsEndpoint.
func NewGCPBackend(cfg Config, faultChecker *bridgeboot.FaultChecker) *GCPBackend {
	tr := &http.Transport{
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   true,
	}
	return &GCPBackend{
		cfg:          cfg,
		faultChecker: faultChecker,
		store:        NewExecutionStore(cfg.IdempotencyTTL),
		codec:        NewTaskTokenCodecWithOptions(cfg.TaskTokenSecret, cfg.TaskTokenTTL, nil),
		httpClient: &http.Client{
			Timeout:   30 * time.Second,
			Transport: tr,
		},
	}
}

// ReadinessCheck checks mockgcp /healthz/ready when targeting mockgcp.
func (g *GCPBackend) ReadinessCheck(ctx context.Context) error {
	if !g.cfg.TargetingMockGCP || g.cfg.WorkflowsEndpoint == "" {
		return nil
	}
	checkCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(checkCtx, http.MethodGet, g.cfg.WorkflowsEndpoint+"/healthz/ready", nil)
	if err != nil {
		return err
	}
	resp, err := g.httpClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("workflows/mockgcp readiness HTTP %d", resp.StatusCode)
	}
	return nil
}

func (g *GCPBackend) StartExecution(ctx context.Context, req StartExecutionInput) (*ExecutionRecord, error) {
	if err := g.checkFault(ctx, true); err != nil {
		return nil, err
	}
	target, err := g.cfg.ResolveStateMachine(req.StateMachineARN)
	if err != nil {
		return nil, err
	}
	_, inHash, err := CanonicalizeAndHashJSON(req.Input, "InvalidExecutionInput")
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

	existing, hit, release, err := g.store.AcquireIdempotency(ctx, target.StateMachineARN, name, inHash)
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

	createBody := map[string]any{
		"argument": rawIn,
	}
	if req.Express {
		createBody["callLogLevel"] = "LOG_ERRORS_ONLY"
	}
	bodyBytes, err := json.Marshal(createBody)
	if err != nil {
		return nil, invalidArgErr("InvalidExecutionInput", "failed to encode execution request")
	}

	targetURL := fmt.Sprintf("%s/v1/%s/executions", g.cfg.WorkflowsEndpoint, target.GCPWorkflowPath)
	respBytes, statusCode, retryAfter, reqErr := g.doJSON(ctx, http.MethodPost, targetURL, bodyBytes)
	if reqErr != nil {
		return nil, reqErr
	}
	if statusCode < 200 || statusCode >= 300 {
		return nil, upstreamErrorFromBody(statusCode, retryAfter, respBytes)
	}

	var gcpResp gcpExecutionResp
	if err := json.Unmarshal(respBytes, &gcpResp); err != nil {
		return nil, internalBackendErr("invalid JSON response from Cloud Workflows executions.create")
	}

	now := time.Now().UTC()
	startEpoch := ParseTimestampEpoch(gcpResp.StartTime, now)
	var stopEpoch float64
	if gcpResp.EndTime != "" {
		stopEpoch = ParseTimestampEpoch(gcpResp.EndTime, now)
	}
	sfnStatus := mapGCPStateToSFN(gcpResp.State)
	execARN := BuildExecutionARN(target, name, req.Express)

	var cbURL, taskToken string
	if gcpResp.CallbackID != "" {
		cbURL = fmt.Sprintf("%s/_mockgcp/workflows/callbacks/%s", g.cfg.WorkflowsEndpoint, url.PathEscape(gcpResp.CallbackID))
		taskToken, _ = g.codec.Seal(TokenPayload{
			ExecARN:     execARN,
			CallbackURL: cbURL,
			CallbackID:  gcpResp.CallbackID,
			IssuedAt:    now.Unix(),
		})
	}

	var errCode, cause string
	if gcpResp.Error != nil {
		errCode = gcpResp.Error.Payload
		cause = gcpResp.Error.Context
	}

	rec := &ExecutionRecord{
		ExecutionARN:    execARN,
		StateMachineARN: target.StateMachineARN,
		WorkflowName:    target.WorkflowName,
		Name:            name,
		GCPExecName:     strings.TrimPrefix(gcpResp.Name, "/"),
		CallbackID:      gcpResp.CallbackID,
		CallbackURL:     cbURL,
		TaskToken:       taskToken,
		Input:           rawIn,
		InputHash:       inHash,
		Status:          sfnStatus,
		Output:          gcpResp.Result,
		Error:           errCode,
		Cause:           cause,
		StartDate:       startEpoch,
		StopDate:        stopEpoch,
		CreatedAt:       now,
		LastHeartbeatAt: now,
		Events: []HistoryEvent{
			{
				ID:        1,
				Timestamp: startEpoch,
				Type:      "ExecutionStarted",
				ExecutionStartedEventDetails: &ExecutionStartedEventDetails{
					Input: rawIn,
				},
			},
		},
	}
	release(rec, nil)
	committed = true
	return cloneExecutionRecord(rec), nil
}

func (g *GCPBackend) StartSyncExecution(ctx context.Context, req StartExecutionInput) (*ExecutionRecord, error) {
	req.Express = true
	rec, err := g.StartExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	if rec.Status != "RUNNING" {
		return rec, nil
	}

	deadline := time.Now().Add(g.cfg.SyncExecutionTimeout)
	backoff := 10 * time.Millisecond
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return nil, errmap.FromError(ctx.Err())
		case <-time.After(backoff):
		}
		latest, err := g.DescribeExecution(ctx, rec.ExecutionARN)
		if err != nil {
			return nil, err
		}
		if latest.Status != "RUNNING" {
			return latest, nil
		}
		backoff *= 2
		if backoff > 200*time.Millisecond {
			backoff = 200 * time.Millisecond
		}
	}

	nowEpoch := EpochSeconds(time.Now().UTC())
	updated, _ := g.store.Update(rec.ExecutionARN, func(r *ExecutionRecord) {
		r.Status = "TIMED_OUT"
		r.StatusOverride = true
		r.StopDate = nowEpoch
	})
	if updated != nil {
		return updated, nil
	}
	rec.Status = "TIMED_OUT"
	rec.StopDate = nowEpoch
	return rec, nil
}

func (g *GCPBackend) DescribeExecution(ctx context.Context, execARN string) (*ExecutionRecord, error) {
	if _, err := g.cfg.ParseExecutionARN(execARN); err != nil {
		return nil, err
	}
	if err := g.checkFault(ctx, true); err != nil {
		return nil, err
	}
	rec, ok := g.store.Get(execARN)
	if !ok {
		return nil, executionDoesNotExistErr(execARN)
	}
	if rec.GCPExecName != "" && !rec.StatusOverride {
		if latest, err := g.fetchGCPExecution(ctx, rec.GCPExecName); err == nil && latest != nil {
			sfnStatus := mapGCPStateToSFN(latest.State)
			var stopEpoch float64
			if latest.EndTime != "" {
				stopEpoch = ParseTimestampEpoch(latest.EndTime, time.Now().UTC())
			}
			var errCode, cause string
			if latest.Error != nil {
				errCode = latest.Error.Payload
				cause = latest.Error.Context
			}
			updated, _ := g.store.Update(execARN, func(r *ExecutionRecord) {
				if !r.StatusOverride {
					r.Status = sfnStatus
					if latest.Result != "" {
						r.Output = latest.Result
					}
					if stopEpoch > 0 {
						r.StopDate = stopEpoch
					}
					if errCode != "" {
						r.Error = errCode
					}
					if cause != "" {
						r.Cause = cause
					}
				}
			})
			if updated != nil {
				rec = updated
			}
		}
	}
	return rec, nil
}

func (g *GCPBackend) GetExecutionHistory(ctx context.Context, execARN string, reverseOrder bool) ([]HistoryEvent, error) {
	rec, err := g.DescribeExecution(ctx, execARN)
	if err != nil {
		return nil, err
	}

	var events []HistoryEvent
	events = append(events, HistoryEvent{
		ID:        1,
		Timestamp: rec.StartDate,
		Type:      "ExecutionStarted",
		ExecutionStartedEventDetails: &ExecutionStartedEventDetails{
			Input: rec.Input,
		},
	})
	nextID := int64(2)

	if rec.GCPExecName != "" {
		if entries, err := g.fetchGCPStepEntries(ctx, rec.GCPExecName); err == nil {
			for _, se := range entries {
				ts := ParseTimestampEpoch(se.CreateTime, rec.CreatedAt)
				stepName := se.Step
				if stepName == "" {
					stepName = "step"
				}
				events = append(events, HistoryEvent{
					ID:              nextID,
					PreviousEventID: nextID - 1,
					Timestamp:       ts,
					Type:            "TaskStateEntered",
					TaskStateEnteredEventDetails: &StateEnteredEventDetails{
						Name:  stepName,
						Input: rec.Input,
					},
				})
				nextID++
				if se.State == "STATE_SUCCEEDED" {
					events = append(events, HistoryEvent{
						ID:              nextID,
						PreviousEventID: nextID - 1,
						Timestamp:       ts,
						Type:            "TaskStateExited",
						TaskStateExitedEventDetails: &StateExitedEventDetails{
							Name:   stepName,
							Output: rec.Output,
						},
					})
					nextID++
				}
			}
		}
	}

	for _, ev := range rec.Events {
		if ev.Type == "ExecutionStarted" || ev.Type == "ExecutionSucceeded" || ev.Type == "ExecutionFailed" || ev.Type == "ExecutionAborted" {
			continue
		}
		ev.ID = nextID
		ev.PreviousEventID = nextID - 1
		events = append(events, ev)
		nextID++
	}

	termTS := rec.StopDate
	if termTS == 0 {
		termTS = rec.StartDate
	}
	switch rec.Status {
	case "SUCCEEDED":
		events = append(events, HistoryEvent{
			ID:              nextID,
			PreviousEventID: nextID - 1,
			Timestamp:       termTS,
			Type:            "ExecutionSucceeded",
			ExecutionSucceededEventDetails: &ExecutionSucceededEventDetails{
				Output: rec.Output,
			},
		})
	case "FAILED":
		events = append(events, HistoryEvent{
			ID:              nextID,
			PreviousEventID: nextID - 1,
			Timestamp:       termTS,
			Type:            "ExecutionFailed",
			ExecutionFailedEventDetails: &ExecutionFailedEventDetails{
				Error: rec.Error,
				Cause: rec.Cause,
			},
		})
	case "ABORTED":
		events = append(events, HistoryEvent{
			ID:              nextID,
			PreviousEventID: nextID - 1,
			Timestamp:       termTS,
			Type:            "ExecutionAborted",
			ExecutionAbortedEventDetails: &ExecutionAbortedEventDetails{
				Error: rec.Error,
				Cause: rec.Cause,
			},
		})
	}

	if reverseOrder {
		for i, j := 0, len(events)-1; i < j; i, j = i+1, j-1 {
			events[i], events[j] = events[j], events[i]
		}
	}
	return events, nil
}

func (g *GCPBackend) ListExecutions(ctx context.Context, smARN string, statusFilter string) ([]ExecutionSummary, error) {
	if err := g.checkFault(ctx, true); err != nil {
		return nil, err
	}
	target, err := g.cfg.ResolveStateMachine(smARN)
	if err != nil {
		return nil, err
	}

	targetURL := fmt.Sprintf("%s/v1/%s/executions", g.cfg.WorkflowsEndpoint, target.GCPWorkflowPath)
	if gcpFilter := mapSFNStatusToGCPFilter(statusFilter); gcpFilter != "" {
		targetURL += "?filter=" + url.QueryEscape(fmt.Sprintf(`state="%s"`, gcpFilter))
	}
	respBytes, statusCode, retryAfter, reqErr := g.doJSON(ctx, http.MethodGet, targetURL, nil)
	if reqErr != nil {
		return nil, reqErr
	}
	if statusCode >= 400 && statusCode != http.StatusNotFound {
		return nil, upstreamErrorFromBody(statusCode, retryAfter, respBytes)
	}

	recs := g.store.ListByStateMachine(target.StateMachineARN, statusFilter)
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

func (g *GCPBackend) StopExecution(ctx context.Context, execARN, errCode, cause string) (float64, error) {
	if _, err := g.cfg.ParseExecutionARN(execARN); err != nil {
		return 0, err
	}
	if err := g.checkFault(ctx, true); err != nil {
		return 0, err
	}
	rec, ok := g.store.Get(execARN)
	if !ok {
		return 0, executionDoesNotExistErr(execARN)
	}
	if rec.GCPExecName != "" {
		cancelURL := fmt.Sprintf("%s/v1/%s:cancel", g.cfg.WorkflowsEndpoint, strings.TrimPrefix(rec.GCPExecName, "/"))
		respBytes, statusCode, retryAfter, reqErr := g.doJSON(ctx, http.MethodPost, cancelURL, []byte(`{}`))
		if reqErr != nil {
			return 0, reqErr
		}
		if statusCode >= 400 && statusCode != http.StatusNotFound {
			return 0, upstreamErrorFromBody(statusCode, retryAfter, respBytes)
		}
	}
	nowEpoch := EpochSeconds(time.Now().UTC())
	g.store.Update(execARN, func(r *ExecutionRecord) {
		if isCallbackTerminatedLocked(r) {
			return
		}
		r.Status = "ABORTED"
		r.StatusOverride = true
		r.CallbackInFlight = false
		r.StopDate = nowEpoch
		r.Error = errCode
		r.Cause = cause
	})
	return nowEpoch, nil
}

func (g *GCPBackend) SendTaskSuccess(ctx context.Context, rawToken, output string) error {
	if _, _, err := CanonicalizeAndHashJSON(output, "InvalidOutput"); err != nil {
		return err
	}
	tok, err := g.codec.Decode(rawToken)
	if err != nil {
		return err
	}
	if err := g.checkFault(ctx, false); err != nil {
		return err
	}
	rec, err := g.store.ClaimCallback(tok)
	if err != nil {
		return err
	}
	cbCompleted := false
	defer func() {
		if !cbCompleted {
			g.store.AbortCallbackClaim(rec.ExecutionARN)
		}
	}()

	// SSRF protection: never dial caller-supplied tok.CallbackURL; use only the
	// server-stored rec.CallbackURL after validating it matches WorkflowsEndpoint.
	cbURL := rec.CallbackURL
	if cbURL != "" {
		if err := validateCallbackURL(cbURL, g.cfg.WorkflowsEndpoint); err != nil {
			return err
		}
		respBytes, statusCode, retryAfter, reqErr := g.doJSON(ctx, http.MethodPost, cbURL, []byte(output))
		if reqErr != nil {
			return reqErr
		}
		if statusCode < 200 || statusCode >= 300 {
			return upstreamErrorFromBody(statusCode, retryAfter, respBytes)
		}
	}

	nowEpoch := EpochSeconds(time.Now().UTC())
	if err := g.store.CompleteCallback(rec.ExecutionARN, func(r *ExecutionRecord) {
		r.Status = "SUCCEEDED"
		r.StatusOverride = true
		r.Output = output
		r.StopDate = nowEpoch
		prev := int64(len(r.Events))
		r.Events = append(r.Events, HistoryEvent{
			ID:              prev + 1,
			PreviousEventID: prev,
			Timestamp:       nowEpoch,
			Type:            "TaskSucceeded",
			TaskSucceededEventDetails: &TaskSucceededEventDetails{
				Output: output,
			},
		})
	}); err != nil {
		return err
	}
	cbCompleted = true
	return nil
}

func (g *GCPBackend) SendTaskFailure(ctx context.Context, rawToken, errCode, cause string) error {
	tok, err := g.codec.Decode(rawToken)
	if err != nil {
		return err
	}
	if err := g.checkFault(ctx, false); err != nil {
		return err
	}
	rec, err := g.store.ClaimCallback(tok)
	if err != nil {
		return err
	}
	cbCompleted := false
	defer func() {
		if !cbCompleted {
			g.store.AbortCallbackClaim(rec.ExecutionARN)
		}
	}()

	// SSRF protection: never dial caller-supplied tok.CallbackURL; use only the
	// server-stored rec.CallbackURL after validating it matches WorkflowsEndpoint.
	cbURL := rec.CallbackURL
	if cbURL != "" {
		if err := validateCallbackURL(cbURL, g.cfg.WorkflowsEndpoint); err != nil {
			return err
		}
		failPayload, _ := json.Marshal(map[string]any{
			"ok":    false,
			"error": errCode,
			"cause": cause,
		})
		respBytes, statusCode, retryAfter, reqErr := g.doJSON(ctx, http.MethodPost, cbURL, failPayload)
		if reqErr != nil {
			return reqErr
		}
		if statusCode < 200 || statusCode >= 300 {
			return upstreamErrorFromBody(statusCode, retryAfter, respBytes)
		}
	}

	nowEpoch := EpochSeconds(time.Now().UTC())
	if err := g.store.CompleteCallback(rec.ExecutionARN, func(r *ExecutionRecord) {
		r.Status = "FAILED"
		r.StatusOverride = true
		r.Error = errCode
		r.Cause = cause
		r.StopDate = nowEpoch
		prev := int64(len(r.Events))
		r.Events = append(r.Events, HistoryEvent{
			ID:              prev + 1,
			PreviousEventID: prev,
			Timestamp:       nowEpoch,
			Type:            "TaskFailed",
			TaskFailedEventDetails: &TaskFailedEventDetails{
				Error: errCode,
				Cause: cause,
			},
		})
	}); err != nil {
		return err
	}
	cbCompleted = true
	return nil
}

func validateCallbackURL(rawURL, expectedEndpoint string) error {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u == nil {
		return invalidTokenErr("Invalid Token: untrusted callback destination")
	}
	ep, err := url.Parse(strings.TrimSpace(expectedEndpoint))
	if err != nil || ep == nil || ep.Host == "" {
		return invalidTokenErr("Invalid Token: untrusted callback destination")
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" || u.Host == "" {
		return invalidTokenErr("Invalid Token: untrusted callback destination")
	}
	if !strings.EqualFold(u.Scheme, ep.Scheme) || !strings.EqualFold(u.Host, ep.Host) {
		return invalidTokenErr("Invalid Token: untrusted callback destination")
	}
	if strings.Contains(u.Path, "..") {
		return invalidTokenErr("Invalid Token: untrusted callback destination")
	}
	basePath := strings.TrimRight(ep.Path, "/")
	mockPrefix := basePath + "/_mockgcp/workflows/callbacks/"
	gcpPrefix := basePath + "/v1/"
	if strings.HasPrefix(u.Path, mockPrefix) && len(u.Path) > len(mockPrefix) {
		return nil
	}
	if strings.HasPrefix(u.Path, gcpPrefix) && strings.Contains(u.Path, "/callbacks/") {
		return nil
	}
	return invalidTokenErr("Invalid Token: untrusted callback destination")
}

func (g *GCPBackend) SendTaskHeartbeat(ctx context.Context, rawToken string) error {
	tok, err := g.codec.Decode(rawToken)
	if err != nil {
		return err
	}
	rec, err := g.DescribeExecution(ctx, tok.ExecARN)
	if err != nil {
		var de *errmap.DomainError
		if errors.As(err, &de) && de.Code == "ExecutionDoesNotExist" {
			return invalidTokenErr("Invalid Token: execution not found for taskToken")
		}
		return err
	}
	if rec.Status != "RUNNING" {
		return taskTimedOutErr("Task is no longer active (status=" + rec.Status + ")")
	}
	g.store.Update(rec.ExecutionARN, func(r *ExecutionRecord) {
		r.LastHeartbeatAt = time.Now().UTC()
	})
	return nil
}

func (g *GCPBackend) DescribeStateMachine(ctx context.Context, smARN string) (*StateMachineInfo, error) {
	if err := g.checkFault(ctx, true); err != nil {
		return nil, err
	}
	target, err := g.cfg.ResolveStateMachine(smARN)
	if err != nil {
		return nil, err
	}
	targetURL := fmt.Sprintf("%s/v1/%s", g.cfg.WorkflowsAdminEndpoint, target.GCPWorkflowPath)
	respBytes, statusCode, _, reqErr := g.doJSON(ctx, http.MethodGet, targetURL, nil)
	if reqErr == nil && statusCode >= 200 && statusCode < 300 {
		var wf gcpWorkflowResp
		if json.Unmarshal(respBytes, &wf) == nil {
			def := wf.SourceContents
			if def == "" {
				def = `{"StartAt":"Start","States":{"Start":{"Type":"Pass","End":true}}}`
			}
			return &StateMachineInfo{
				StateMachineARN: target.StateMachineARN,
				Name:            target.WorkflowName,
				Status:          "ACTIVE",
				Definition:      def,
				RoleARN:         "arn:aws:iam::" + target.AWSAccountID + ":role/stepfunctions-exec",
				Type:            "STANDARD",
				CreationDate:    ParseTimestampEpoch(wf.CreateTime, time.Now().UTC()),
			}, nil
		}
	}

	if cat, ok := g.cfg.WorkflowCatalog[target.StateMachineARN]; ok {
		return &StateMachineInfo{
			StateMachineARN: target.StateMachineARN,
			Name:            target.WorkflowName,
			Status:          "ACTIVE",
			Definition:      defaultIfEmpty(cat.Definition, `{"StartAt":"Start","States":{"Start":{"Type":"Pass","End":true}}}`),
			RoleARN:         defaultIfEmpty(cat.RoleARN, "arn:aws:iam::"+target.AWSAccountID+":role/stepfunctions-exec"),
			Type:            defaultIfEmpty(cat.Type, "STANDARD"),
			CreationDate:    EpochSeconds(time.Now().UTC()),
		}, nil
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

func (g *GCPBackend) ListStateMachines(ctx context.Context) ([]StateMachineInfo, error) {
	if err := g.checkFault(ctx, true); err != nil {
		return nil, err
	}
	targetURL := fmt.Sprintf("%s/v1/projects/%s/locations/%s/workflows", g.cfg.WorkflowsAdminEndpoint, g.cfg.ProjectID, g.cfg.Region)
	respBytes, statusCode, _, reqErr := g.doJSON(ctx, http.MethodGet, targetURL, nil)
	byARN := make(map[string]StateMachineInfo)
	if reqErr == nil && statusCode >= 200 && statusCode < 300 {
		var listed struct {
			Workflows []gcpWorkflowResp `json:"workflows"`
		}
		if json.Unmarshal(respBytes, &listed) == nil {
			for _, wf := range listed.Workflows {
				name := extractNameFromARNOrKey(wf.Name)
				arn := fmt.Sprintf("arn:aws:states:%s:%s:stateMachine:%s", g.cfg.DefaultAWSRegion, g.cfg.AWSAccountID, name)
				byARN[arn] = StateMachineInfo{
					StateMachineARN: arn,
					Name:            name,
					Status:          "ACTIVE",
					Definition:      defaultIfEmpty(wf.SourceContents, `{}`),
					RoleARN:         "arn:aws:iam::" + g.cfg.AWSAccountID + ":role/stepfunctions-exec",
					Type:            "STANDARD",
					CreationDate:    ParseTimestampEpoch(wf.CreateTime, time.Now().UTC()),
				}
			}
		}
	}
	for _, cat := range g.cfg.WorkflowCatalog {
		if cat.StateMachineARN != "" {
			if _, exists := byARN[cat.StateMachineARN]; !exists {
				byARN[cat.StateMachineARN] = StateMachineInfo{
					StateMachineARN: cat.StateMachineARN,
					Name:            defaultIfEmpty(cat.Name, extractNameFromARNOrKey(cat.StateMachineARN)),
					Status:          "ACTIVE",
					Definition:      defaultIfEmpty(cat.Definition, `{}`),
					RoleARN:         defaultIfEmpty(cat.RoleARN, "arn:aws:iam::"+g.cfg.AWSAccountID+":role/stepfunctions-exec"),
					Type:            defaultIfEmpty(cat.Type, "STANDARD"),
					CreationDate:    EpochSeconds(time.Now().UTC()),
				}
			}
		}
	}
	keys := make([]string, 0, len(byARN))
	for k := range byARN {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]StateMachineInfo, 0, len(keys))
	for _, k := range keys {
		out = append(out, byARN[k])
	}
	return out, nil
}

func (g *GCPBackend) CreateStateMachine(ctx context.Context, req CreateStateMachineInput) (*StateMachineInfo, error) {
	if err := g.checkFault(ctx, true); err != nil {
		return nil, err
	}
	target, err := g.cfg.ResolveStateMachine(req.Name)
	if err != nil {
		return nil, err
	}
	compiled, err := asl.Compile([]byte(req.Definition), asl.CompileOptions{})
	if err != nil {
		return nil, invalidArgErr("InvalidDefinition", "invalid ASL definition: "+err.Error())
	}
	payload, _ := json.Marshal(map[string]any{
		"description":    "Provisioned by workflows-stepfunctions dev mode",
		"sourceContents": compiled.YAML,
	})
	targetURL := fmt.Sprintf("%s/v1/projects/%s/locations/%s/workflows?workflowId=%s",
		g.cfg.WorkflowsAdminEndpoint, g.cfg.ProjectID, g.cfg.Region, url.QueryEscape(target.WorkflowName))
	respBytes, statusCode, retryAfter, reqErr := g.doJSON(ctx, http.MethodPost, targetURL, payload)
	if reqErr != nil {
		return nil, reqErr
	}
	if statusCode < 200 || statusCode >= 300 {
		return nil, upstreamErrorFromBody(statusCode, retryAfter, respBytes)
	}
	if err := g.waitWorkflowOperation(ctx, respBytes); err != nil {
		return nil, err
	}
	return &StateMachineInfo{
		StateMachineARN: target.StateMachineARN,
		Name:            target.WorkflowName,
		Status:          "ACTIVE",
		Definition:      req.Definition,
		RoleARN:         req.RoleARN,
		Type:            defaultIfEmpty(req.Type, "STANDARD"),
		CreationDate:    EpochSeconds(time.Now().UTC()),
	}, nil
}

func (g *GCPBackend) UpdateStateMachine(ctx context.Context, req UpdateStateMachineInput) (float64, error) {
	if err := g.checkFault(ctx, true); err != nil {
		return 0, err
	}
	target, err := g.cfg.ResolveStateMachine(req.StateMachineARN)
	if err != nil {
		return 0, err
	}
	if strings.TrimSpace(req.Definition) == "" {
		return EpochSeconds(time.Now().UTC()), nil
	}
	compiled, err := asl.Compile([]byte(req.Definition), asl.CompileOptions{})
	if err != nil {
		return 0, invalidArgErr("InvalidDefinition", "invalid ASL definition: "+err.Error())
	}
	payload, _ := json.Marshal(map[string]any{
		"sourceContents": compiled.YAML,
	})
	targetURL := fmt.Sprintf("%s/v1/%s?updateMask=sourceContents", g.cfg.WorkflowsAdminEndpoint, target.GCPWorkflowPath)
	respBytes, statusCode, retryAfter, reqErr := g.doJSON(ctx, http.MethodPatch, targetURL, payload)
	if reqErr != nil {
		return 0, reqErr
	}
	if statusCode < 200 || statusCode >= 300 {
		return 0, upstreamErrorFromBody(statusCode, retryAfter, respBytes)
	}
	if err := g.waitWorkflowOperation(ctx, respBytes); err != nil {
		return 0, err
	}
	return EpochSeconds(time.Now().UTC()), nil
}

func (g *GCPBackend) DeleteStateMachine(ctx context.Context, smARN string) error {
	if err := g.checkFault(ctx, true); err != nil {
		return err
	}
	target, err := g.cfg.ResolveStateMachine(smARN)
	if err != nil {
		return err
	}
	targetURL := fmt.Sprintf("%s/v1/%s", g.cfg.WorkflowsAdminEndpoint, target.GCPWorkflowPath)
	respBytes, statusCode, retryAfter, reqErr := g.doJSON(ctx, http.MethodDelete, targetURL, nil)
	if reqErr != nil {
		return reqErr
	}
	if statusCode < 200 || statusCode >= 300 {
		return upstreamErrorFromBody(statusCode, retryAfter, respBytes)
	}
	return g.waitWorkflowOperation(ctx, respBytes)
}

type gcpWorkflowOperation struct {
	Name  string `json:"name"`
	Done  *bool  `json:"done"`
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func (g *GCPBackend) waitWorkflowOperation(ctx context.Context, initialResp []byte) error {
	var op gcpWorkflowOperation
	if len(bytes.TrimSpace(initialResp)) == 0 || json.Unmarshal(initialResp, &op) != nil || op.Done == nil {
		return nil
	}

	deadline := time.Now().Add(60 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	backoff := 50 * time.Millisecond
	for op.Done != nil && !*op.Done {
		if op.Name == "" {
			return internalBackendErr("Cloud Workflows LRO response missing operation name")
		}
		if !time.Now().Before(deadline) {
			return mapTransportError(context.DeadlineExceeded)
		}
		select {
		case <-ctx.Done():
			return errmap.FromError(ctx.Err())
		case <-time.After(backoff):
		}
		opURL := fmt.Sprintf("%s/v1/%s", g.cfg.WorkflowsAdminEndpoint, strings.TrimPrefix(op.Name, "/"))
		respBytes, statusCode, retryAfter, reqErr := g.doJSON(ctx, http.MethodGet, opURL, nil)
		if reqErr != nil {
			return reqErr
		}
		if statusCode < 200 || statusCode >= 300 {
			return upstreamErrorFromBody(statusCode, retryAfter, respBytes)
		}
		op = gcpWorkflowOperation{}
		if err := json.Unmarshal(respBytes, &op); err != nil {
			return internalBackendErr("invalid Cloud Workflows LRO JSON response")
		}
		if op.Done == nil {
			return nil
		}
		backoff *= 2
		if backoff > time.Second {
			backoff = time.Second
		}
	}

	if op.Error != nil {
		msg := defaultIfEmpty(op.Error.Message, "Cloud Workflows operation failed")
		switch op.Error.Code {
		case 3: // INVALID_ARGUMENT
			return invalidArgErr("InvalidDefinition", msg)
		case 5: // NOT_FOUND
			return upstreamErrorFromBody(http.StatusNotFound, 0, []byte(fmt.Sprintf(`{"error":{"message":%q}}`, msg)))
		case 6: // ALREADY_EXISTS
			return upstreamErrorFromBody(http.StatusConflict, 0, []byte(fmt.Sprintf(`{"error":{"message":%q}}`, msg)))
		default:
			return internalBackendErr(msg)
		}
	}
	return nil
}

func (g *GCPBackend) fetchGCPExecution(ctx context.Context, gcpExecName string) (*gcpExecutionResp, error) {
	targetURL := fmt.Sprintf("%s/v1/%s", g.cfg.WorkflowsEndpoint, strings.TrimPrefix(gcpExecName, "/"))
	respBytes, statusCode, retryAfter, reqErr := g.doJSON(ctx, http.MethodGet, targetURL, nil)
	if reqErr != nil {
		return nil, reqErr
	}
	if statusCode < 200 || statusCode >= 300 {
		return nil, upstreamErrorFromBody(statusCode, retryAfter, respBytes)
	}
	var out gcpExecutionResp
	if err := json.Unmarshal(respBytes, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (g *GCPBackend) fetchGCPStepEntries(ctx context.Context, gcpExecName string) ([]gcpStepEntry, error) {
	targetURL := fmt.Sprintf("%s/v1/%s/stepEntries", g.cfg.WorkflowsEndpoint, strings.TrimPrefix(gcpExecName, "/"))
	respBytes, statusCode, retryAfter, reqErr := g.doJSON(ctx, http.MethodGet, targetURL, nil)
	if reqErr != nil {
		return nil, reqErr
	}
	if statusCode < 200 || statusCode >= 300 {
		return nil, upstreamErrorFromBody(statusCode, retryAfter, respBytes)
	}
	var out struct {
		StepEntries []gcpStepEntry `json:"stepEntries"`
	}
	if err := json.Unmarshal(respBytes, &out); err != nil {
		return nil, err
	}
	return out.StepEntries, nil
}

func (g *GCPBackend) checkFault(ctx context.Context, willCallMockGCP bool) error {
	if g.faultChecker == nil || !g.faultChecker.Enabled() {
		return nil
	}
	services := []string{"workflowexecutions", "tasks"}
	if !g.cfg.TargetingMockGCP || !willCallMockGCP {
		services = []string{"workflows", "workflowexecutions", "tasks"}
	}
	err := g.faultChecker.Check(ctx, services...)
	if err == nil {
		return nil
	}
	de := errmap.NormalizeDomainError(err)
	if de.Kind == errmap.KindThrottled {
		de.HTTPStatus = http.StatusTooManyRequests
		if de.RetryAfter <= 0 {
			de.RetryAfter = time.Second
		}
		if de.ExtraHeaders == nil {
			de.ExtraHeaders = make(map[string]string)
		}
		de.ExtraHeaders["Retry-After"] = strconv.Itoa(max(1, int(de.RetryAfter.Seconds())))
		de.ExtraHeaders["X-Bridge-Error-Origin"] = "gcp-quota"
	} else {
		if de.ExtraHeaders == nil {
			de.ExtraHeaders = make(map[string]string)
		}
		de.ExtraHeaders["X-Bridge-Error-Origin"] = "gcp-backend"
	}
	return de
}

func (g *GCPBackend) doJSON(ctx context.Context, method, targetURL string, body []byte) ([]byte, int, time.Duration, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, targetURL, bodyReader)
	if err != nil {
		return nil, 0, 0, internalBackendErr("failed to construct Cloud Workflows request")
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	// Layer 1: Propagate per-request federated/impersonated bearer token; ADC fallback in live GCP.
	if tok, ok := gcpclient.BearerTokenFromContext(ctx); ok {
		tok = strings.TrimSpace(tok)
		if len(tok) > 7 && strings.EqualFold(tok[:7], "Bearer ") {
			tok = strings.TrimSpace(tok[7:])
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	} else if !g.cfg.TargetingMockGCP {
		if tok := g.adcToken(ctx); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}

	// Layer 2: Propagate X-Goog-Request-Reason and W3C traceparent.
	if attr, ok := audit.AttributionFromContext(ctx); ok {
		attr.InjectHTTPHeaders(req.Header, false)
	} else if reason, ok := gcpclient.RequestReasonFromContext(ctx); ok {
		req.Header.Set(audit.HeaderRequestReason, reason)
	}

	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		flags := "00"
		if sc.IsSampled() {
			flags = "01"
		}
		req.Header.Set("traceparent", fmt.Sprintf("00-%s-%s-%s", sc.TraceID().String(), sc.SpanID().String(), flags))
	}

	resp, err := g.httpClient.Do(req)
	if err != nil {
		return nil, 0, 0, mapTransportError(err)
	}
	defer resp.Body.Close()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamRespBytes))
	if readErr != nil {
		return nil, resp.StatusCode, 0, mapTransportError(readErr)
	}
	return raw, resp.StatusCode, parseRetryAfter(resp.Header.Get("Retry-After")), nil
}

func (g *GCPBackend) adcToken(ctx context.Context) string {
	g.adcMu.Lock()
	if !g.adcTried {
		g.adcTried = true
		ts, err := google.DefaultTokenSource(context.Background(), "https://www.googleapis.com/auth/cloud-platform")
		if err == nil {
			g.adcSource = ts
		}
	}
	ts := g.adcSource
	g.adcMu.Unlock()
	if ts == nil {
		return ""
	}
	tok, err := ts.Token()
	if err != nil || tok == nil {
		return ""
	}
	return tok.AccessToken
}

func upstreamErrorFromBody(statusCode int, retryAfter time.Duration, raw []byte) *errmap.DomainError {
	msg := fmt.Sprintf("Cloud Workflows upstream returned HTTP %d", statusCode)
	var gErr struct {
		Error struct {
			Message string `json:"message"`
			Status  string `json:"status"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &gErr) == nil && gErr.Error.Message != "" {
		msg = gErr.Error.Message
	}

	kind := errmap.KindInternal
	httpStatus := http.StatusBadGateway
	code := "InternalServerError"
	switch statusCode {
	case http.StatusBadRequest:
		kind = errmap.KindInvalidArgument
		httpStatus = http.StatusBadRequest
		code = "InvalidExecutionInput"
	case http.StatusNotFound:
		kind = errmap.KindNotFound
		httpStatus = http.StatusBadRequest
		code = "ExecutionDoesNotExist"
	case http.StatusConflict:
		kind = errmap.KindAlreadyExists
		httpStatus = http.StatusBadRequest
		code = "ExecutionAlreadyExists"
	case http.StatusTooManyRequests:
		kind = errmap.KindThrottled
		httpStatus = http.StatusTooManyRequests
		code = "ThrottlingException"
	case http.StatusServiceUnavailable:
		kind = errmap.KindUnavailable
		httpStatus = http.StatusServiceUnavailable
		code = "ServiceUnavailable"
	case http.StatusGatewayTimeout:
		kind = errmap.KindDeadlineExceeded
		httpStatus = http.StatusGatewayTimeout
		code = "GatewayTimeout"
	}

	extra := map[string]string{
		"X-Bridge-Error-Origin": "gcp-backend",
	}
	if retryAfter > 0 {
		extra["Retry-After"] = strconv.Itoa(max(1, int(retryAfter.Seconds())))
	}
	return &errmap.DomainError{
		Kind:         kind,
		Code:         code,
		HTTPStatus:   httpStatus,
		Message:      msg,
		RetryAfter:   retryAfter,
		ExtraHeaders: extra,
	}
}

func mapTransportError(err error) *errmap.DomainError {
	if errors.Is(err, context.DeadlineExceeded) {
		return &errmap.DomainError{
			Kind:       errmap.KindDeadlineExceeded,
			Code:       "GatewayTimeout",
			HTTPStatus: http.StatusGatewayTimeout,
			Message:    "Cloud Workflows request timed out",
			ExtraHeaders: map[string]string{
				"X-Bridge-Error-Origin": "gcp-backend",
			},
		}
	}
	return &errmap.DomainError{
		Kind:       errmap.KindUnavailable,
		Code:       "ServiceUnavailable",
		HTTPStatus: http.StatusServiceUnavailable,
		Message:    "Cloud Workflows backend unreachable",
		ExtraHeaders: map[string]string{
			"X-Bridge-Error-Origin": "gcp-backend",
		},
	}
}

func internalBackendErr(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindInternal,
		Code:       "InternalServerError",
		HTTPStatus: http.StatusInternalServerError,
		Message:    msg,
		ExtraHeaders: map[string]string{
			"X-Bridge-Error-Origin": "gcp-backend",
		},
	}
}

func parseRetryAfter(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	return 0
}

func defaultIfEmpty(s, fallback string) string {
	if strings.TrimSpace(s) == "" {
		return fallback
	}
	return s
}
