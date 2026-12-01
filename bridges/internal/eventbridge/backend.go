package eventbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

type busRecord struct {
	Name        string
	ARN         string
	MessageBus  string
	Description string
	Tags        map[string]string
	Rules       map[string]*ruleRecord
}

type ruleRecord struct {
	Name               string
	ARN                string
	EventBusName       string
	EventPattern       string
	Compiled           *CompiledPattern
	CELExpression      string
	ScheduleExpression string
	State              string
	Description        string
	RoleArn            string
	Targets            map[string]Target
	TargetOrder        []string
	Tags               map[string]string
}

// Backend manages EventBridge buses, rules, targets, pattern matching,
// CloudEvents translation, mockgcp Eventarc publishing, and SQS target delivery.
type Backend struct {
	cfg        Config
	httpClient *http.Client
	sqsClient  *http.Client
	retryWait  func(context.Context, time.Duration) error

	adcMu     sync.Mutex
	adcTried  bool
	adcSource oauth2.TokenSource

	mu    sync.RWMutex
	buses map[string]*busRecord
}

// NewBackend constructs a Backend and seeds any configured topology.
func NewBackend(cfg Config) (*Backend, error) {
	b := &Backend{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: 3 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        32,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     60 * time.Second,
			},
		},
		sqsClient: &http.Client{
			Timeout: 750 * time.Millisecond,
			Transport: &http.Transport{
				MaxIdleConns:        16,
				MaxIdleConnsPerHost: 8,
				IdleConnTimeout:     30 * time.Second,
			},
		},
		retryWait: waitWithContext,
		buses:     make(map[string]*busRecord),
	}

	for _, bus := range cfg.SeedBuses {
		if err := b.seedBus(bus); err != nil {
			return nil, err
		}
	}
	for _, rule := range cfg.SeedRules {
		if err := b.seedRule(rule); err != nil {
			return nil, err
		}
	}
	return b, nil
}

func (b *Backend) seedBus(seed BusSeed) error {
	name := NormalizeBusName(seed.Name)
	mb := strings.TrimSpace(seed.MessageBus)
	if mb == "" {
		mb = b.resolveGCPMessageBus(name)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.buses[name]; !ok {
		b.buses[name] = &busRecord{
			Name:       name,
			ARN:        b.busARN(name),
			MessageBus: mb,
			Tags:       make(map[string]string),
			Rules:      make(map[string]*ruleRecord),
		}
	}
	return nil
}

func (b *Backend) seedRule(seed RuleSeed) error {
	busName := NormalizeBusName(seed.EventBusName)
	if busName == "" {
		busName = "default"
	}
	var compiled *CompiledPattern
	var celExpr string
	if strings.TrimSpace(seed.EventPatternJSON) != "" {
		var err error
		compiled, err = ParseAndValidatePattern(seed.EventPatternJSON)
		if err != nil {
			return fmt.Errorf("seed rule %q invalid pattern: %w", seed.Name, err)
		}
		celExpr, _ = EventPatternToCEL(seed.EventPatternJSON)
	}
	state := strings.ToUpper(strings.TrimSpace(seed.State))
	if state == "" {
		state = "ENABLED"
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	bus, ok := b.buses[busName]
	if !ok {
		bus = &busRecord{
			Name:       busName,
			ARN:        b.busARN(busName),
			MessageBus: b.resolveGCPMessageBus(busName),
			Tags:       make(map[string]string),
			Rules:      make(map[string]*ruleRecord),
		}
		b.buses[busName] = bus
	}

	rec := &ruleRecord{
		Name:          seed.Name,
		ARN:           b.ruleARN(busName, seed.Name),
		EventBusName:  busName,
		EventPattern:  seed.EventPatternJSON,
		Compiled:      compiled,
		CELExpression: celExpr,
		State:         state,
		Description:   seed.Description,
		Targets:       make(map[string]Target),
		Tags:          make(map[string]string),
	}
	for _, t := range seed.Targets {
		rec.Targets[t.ID] = Target{Id: t.ID, Arn: t.Arn}
		rec.TargetOrder = append(rec.TargetOrder, t.ID)
	}
	bus.Rules[seed.Name] = rec
	return nil
}

// NormalizeBusName extracts the logical EventBridge bus name from a name or ARN.
func NormalizeBusName(nameOrARN string) string {
	s := strings.TrimSpace(nameOrARN)
	if s == "" || s == "default" {
		return "default"
	}
	if strings.HasPrefix(s, "arn:") {
		if idx := strings.Index(s, ":event-bus/"); idx >= 0 {
			rest := s[idx+len(":event-bus/"):]
			if rest != "" {
				return rest
			}
		}
	}
	return s
}

func (b *Backend) busARN(name string) string {
	return fmt.Sprintf("arn:aws:events:%s:%s:event-bus/%s", b.cfg.AWSRegion, b.cfg.AWSAccountID, name)
}

func (b *Backend) ruleARN(busName, ruleName string) string {
	if busName == "" || busName == "default" {
		return fmt.Sprintf("arn:aws:events:%s:%s:rule/%s", b.cfg.AWSRegion, b.cfg.AWSAccountID, ruleName)
	}
	return fmt.Sprintf("arn:aws:events:%s:%s:rule/%s/%s", b.cfg.AWSRegion, b.cfg.AWSAccountID, busName, ruleName)
}

func (b *Backend) resolveGCPMessageBus(busName string) string {
	if busName == "" || busName == "default" {
		return b.cfg.DefaultMessageBus
	}
	sanitized := strings.NewReplacer(".", "-", "_", "-", "/", "-").Replace(strings.ToLower(busName))
	return "eb-" + sanitized
}

// BusExists checks if a bus exists (used by cpguard Checker).
func (b *Backend) BusExists(nameOrARN string) bool {
	name := NormalizeBusName(nameOrARN)
	b.mu.RLock()
	defer b.mu.RUnlock()
	_, ok := b.buses[name]
	return ok
}

// RuleMatchesConfig checks if a rule exists with matching pattern/state (used by cpguard Checker).
func (b *Backend) RuleMatchesConfig(busOrARN, ruleName, pattern, state string) bool {
	busName := NormalizeBusName(busOrARN)
	b.mu.RLock()
	defer b.mu.RUnlock()
	bus, ok := b.buses[busName]
	if !ok {
		return false
	}
	rule, ok := bus.Rules[ruleName]
	if !ok {
		return false
	}
	if state != "" && !strings.EqualFold(rule.State, state) {
		return false
	}
	if pattern != "" && canonicalJSON(rule.EventPattern) != canonicalJSON(pattern) {
		return false
	}
	return true
}

func canonicalJSON(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	var v any
	if err := json.Unmarshal([]byte(trimmed), &v); err == nil {
		if b, err := json.Marshal(v); err == nil {
			return string(b)
		}
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, []byte(trimmed)); err != nil {
		return trimmed
	}
	return buf.String()
}

// RuleExists checks if a rule exists on busOrARN.
func (b *Backend) RuleExists(busOrARN, ruleName string) bool {
	busName := NormalizeBusName(busOrARN)
	b.mu.RLock()
	defer b.mu.RUnlock()
	bus, ok := b.buses[busName]
	if !ok {
		return false
	}
	_, ok = bus.Rules[ruleName]
	return ok
}

// TargetsExist checks if all target IDs already exist on the rule (used by cpguard Checker).
func (b *Backend) TargetsExist(busOrARN, ruleName string, targets []Target) bool {
	busName := NormalizeBusName(busOrARN)
	b.mu.RLock()
	defer b.mu.RUnlock()
	bus, ok := b.buses[busName]
	if !ok {
		return false
	}
	rule, ok := bus.Rules[ruleName]
	if !ok {
		return false
	}
	for _, t := range targets {
		existing, ok := rule.Targets[t.Id]
		if !ok || existing.Arn != t.Arn {
			return false
		}
	}
	return len(targets) > 0
}

// PutEvents validates batch cardinality, 256 KiB size budget, per-entry fields,
// publishes valid events to mockgcp Eventarc Publishing HTTP API, and evaluates
// matching rules for SQS target delivery.
func (b *Backend) PutEvents(ctx context.Context, req PutEventsRequest, httpXRay, httpTraceparent string) (PutEventsResponse, error) {
	if len(req.Entries) == 0 {
		return PutEventsResponse{}, validationErr("1 validation error detected: Value '[]' at 'entries' failed to satisfy constraint: Member must have length greater than or equal to 1")
	}
	if len(req.Entries) > MaxPutEventsEntries {
		return PutEventsResponse{}, validationErr(fmt.Sprintf("1 validation error detected: Value at 'entries' failed to satisfy constraint: Member must have length less than or equal to %d", MaxPutEventsEntries))
	}

	totalBytes := 0
	for _, e := range req.Entries {
		totalBytes += EntrySize(e)
	}
	if totalBytes > b.cfg.MaxPutEventsBytes {
		return PutEventsResponse{}, validationErr("Total size of the entries in the request is over the limit.")
	}

	if b.cfg.FaultChecker != nil {
		if err := b.cfg.FaultChecker.Check(ctx, "eventarc", "eventarcpublishing", "pubsub"); err != nil {
			return PutEventsResponse{}, mapBackendGRPCError(err)
		}
	}

	actor := ""
	if p, ok := auth.PrincipalFromContext(ctx); ok {
		actor = p.ActorLabel()
	}

	now := time.Now().UTC()
	outEntries := make([]PutEventsResultEntry, len(req.Entries))
	failedCount := 0

	type pendingEvent struct {
		idx      int
		busName  string
		gcpBus   string
		envelope CloudEventEnvelope
	}
	var toPublish []pendingEvent

	for i, entry := range req.Entries {
		if strings.TrimSpace(entry.Source) == "" {
			failedCount++
			outEntries[i] = PutEventsResultEntry{
				ErrorCode:    "InvalidArgument",
				ErrorMessage: "Parameter Source is not valid. Reason: Source is required.",
			}
			continue
		}
		if strings.TrimSpace(entry.DetailType) == "" {
			failedCount++
			outEntries[i] = PutEventsResultEntry{
				ErrorCode:    "InvalidArgument",
				ErrorMessage: "Parameter DetailType is not valid. Reason: DetailType is required.",
			}
			continue
		}
		if strings.TrimSpace(entry.Detail) == "" {
			failedCount++
			outEntries[i] = PutEventsResultEntry{
				ErrorCode:    "InvalidArgument",
				ErrorMessage: "Parameter Detail is not valid. Reason: Detail is required.",
			}
			continue
		}
		detailObj, err := ParseDetailObject(entry.Detail)
		if err != nil {
			failedCount++
			outEntries[i] = PutEventsResultEntry{
				ErrorCode:    "MalformedDetail",
				ErrorMessage: "Detail is malformed: must be a valid JSON object.",
			}
			continue
		}

		busName := NormalizeBusName(entry.EventBusName)
		b.mu.RLock()
		busRec, busExists := b.buses[busName]
		gcpBus := b.resolveGCPMessageBus(busName)
		if busExists {
			gcpBus = busRec.MessageBus
		}
		b.mu.RUnlock()

		if !busExists {
			return PutEventsResponse{}, notFoundErr(fmt.Sprintf("Event bus %s does not exist.", busName))
		}

		eventID := uuid.NewString()
		ce := BuildCloudEvent(entry, detailObj, eventID, b.cfg.SchemaMode, actor, httpXRay, httpTraceparent, b.cfg.AWSRegion, b.cfg.AWSAccountID, now)
		toPublish = append(toPublish, pendingEvent{
			idx:      i,
			busName:  busName,
			gcpBus:   gcpBus,
			envelope: ce,
		})
		outEntries[i] = PutEventsResultEntry{
			EventId: eventID,
		}
	}

	// Group valid events by GCP MessageBus and publish.
	if len(toPublish) > 0 && (b.cfg.MockGCPEndpoint != "" || b.cfg.LiveGCP) {
		grouped := make(map[string][]pendingEvent)
		var busKeys []string
		for _, pe := range toPublish {
			if _, ok := grouped[pe.gcpBus]; !ok {
				busKeys = append(busKeys, pe.gcpBus)
			}
			grouped[pe.gcpBus] = append(grouped[pe.gcpBus], pe)
		}
		for _, gcpBus := range busKeys {
			batch := grouped[gcpBus]
			ceList := make([]CloudEventEnvelope, len(batch))
			for j, item := range batch {
				ceList[j] = item.envelope
			}
			if b.cfg.MockGCPEndpoint != "" {
				if err := b.publishToMockGCPEventarc(ctx, gcpBus, ceList); err != nil {
					return PutEventsResponse{}, err
				}
			} else if err := b.publishToLiveEventarc(ctx, gcpBus, ceList); err != nil {
				return PutEventsResponse{}, err
			}
		}
	}

	// Evaluate enabled rules on each event's bus and deliver matched SQS targets (E2E-T3-18).
	for _, pe := range toPublish {
		b.dispatchMatchedTargets(ctx, pe.busName, pe.envelope)
	}

	return PutEventsResponse{
		FailedEntryCount: failedCount,
		Entries:          outEntries,
	}, nil
}

func (b *Backend) publishToMockGCPEventarc(ctx context.Context, gcpBus string, events []CloudEventEnvelope) error {
	payload := struct {
		Events []CloudEventEnvelope `json:"events"`
	}{
		Events: events,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	endpoint := fmt.Sprintf("%s/v1/projects/%s/locations/%s/messageBuses/%s:publishEvents",
		b.cfg.MockGCPEndpoint, b.cfg.GCPProjectID, b.cfg.GCPRegion, gcpBus)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if attr, ok := audit.AttributionFromContext(ctx); ok {
		attr.InjectHTTPHeaders(req.Header, false)
	}
	for _, ev := range events {
		if ev.Traceparent != "" {
			req.Header.Set("traceparent", ev.Traceparent)
			break
		}
	}

	resp, err := b.httpClient.Do(req)
	if err != nil {
		return &errmap.DomainError{
			Kind:       errmap.KindUnavailable,
			Code:       "InternalException",
			HTTPStatus: http.StatusInternalServerError,
			Message:    "downstream eventarc publish unavailable",
			Cause:      err,
		}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16<<10))
	if resp.StatusCode == http.StatusTooManyRequests {
		return &errmap.DomainError{
			Kind:       errmap.KindThrottled,
			Code:       "ThrottlingException",
			HTTPStatus: http.StatusBadRequest,
			Message:    "downstream eventarc rate limit exceeded",
		}
	}
	if resp.StatusCode >= 500 {
		return &errmap.DomainError{
			Kind:       errmap.KindUnavailable,
			Code:       "InternalException",
			HTTPStatus: http.StatusInternalServerError,
			Message:    "downstream eventarc publish failed",
		}
	}
	if resp.StatusCode == http.StatusNotFound {
		return notFoundErr("target Eventarc messageBus not found")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &errmap.DomainError{
			Kind:       errmap.KindInternal,
			Code:       "InternalException",
			HTTPStatus: http.StatusInternalServerError,
			Message:    "downstream eventarc publish rejected request",
		}
	}
	return nil
}

func (b *Backend) resolveGCPBearerToken(ctx context.Context) string {
	if tok, ok := gcpclient.BearerTokenFromContext(ctx); ok && tok != "" {
		return tok
	}
	if b.cfg.TokenProvider != nil {
		if tok, err := b.cfg.TokenProvider(ctx); err == nil {
			return strings.TrimSpace(tok)
		}
		return ""
	}
	b.adcMu.Lock()
	if !b.adcTried {
		b.adcTried = true
		if ts, err := google.DefaultTokenSource(context.Background(), gcpclient.DefaultCloudPlatformScope); err == nil {
			b.adcSource = ts
		}
	}
	ts := b.adcSource
	b.adcMu.Unlock()
	if ts == nil {
		return ""
	}
	tok, err := ts.Token()
	if err != nil || tok == nil {
		return ""
	}
	return strings.TrimSpace(tok.AccessToken)
}

func sanitizeCEExtKey(raw string) string {
	var out strings.Builder
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			out.WriteByte(c)
		}
	}
	return out.String()
}

func buildEventarcCloudEventJSON(ev CloudEventEnvelope) ([]byte, error) {
	ce := map[string]any{
		"specversion":     ev.SpecVersion,
		"id":              ev.ID,
		"source":          ev.Source,
		"type":            ev.Type,
		"time":            ev.Time,
		"datacontenttype": ev.DataContentType,
		"data":            ev.Data,
	}
	if ev.Subject != "" {
		ce["subject"] = ev.Subject
	}
	for k, v := range ev.Attributes {
		sk := sanitizeCEExtKey(k)
		if sk == "" {
			continue
		}
		if _, reserved := ce[sk]; reserved {
			continue
		}
		ce[sk] = v
	}
	return json.Marshal(ce)
}

const (
	liveEventarcMaxAttempts    = 4
	liveEventarcInitialBackoff = 500 * time.Millisecond
	liveEventarcErrBodyLimit   = 4 << 10
)

func waitWithContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (b *Backend) waitRetry(ctx context.Context, delay time.Duration) error {
	if b.retryWait != nil {
		return b.retryWait(ctx, delay)
	}
	return waitWithContext(ctx, delay)
}

func isRetryableEventarcStatus(statusCode int) bool {
	switch statusCode {
	case http.StatusNotFound,
		http.StatusTooManyRequests,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func sanitizeEventarcErrorBody(body []byte, bearerToken string) string {
	msg := strings.TrimSpace(string(body))
	if msg == "" {
		return ""
	}
	if bearerToken != "" {
		msg = strings.ReplaceAll(msg, bearerToken, "[REDACTED]")
	}
	return errmap.SanitizeWireMessage(msg)
}

func mapLiveEventarcError(statusCode int) error {
	switch {
	case statusCode == http.StatusTooManyRequests:
		return &errmap.DomainError{
			Kind:       errmap.KindThrottled,
			Origin:     errmap.OriginGCPQuota,
			Code:       "ThrottlingException",
			HTTPStatus: http.StatusBadRequest,
			Message:    "downstream eventarc rate limit exceeded",
		}
	case statusCode == http.StatusForbidden || statusCode == http.StatusUnauthorized:
		return &errmap.DomainError{
			Kind:       errmap.KindPermissionDenied,
			Origin:     errmap.OriginGCPIAM,
			Code:       "AccessDeniedException",
			HTTPStatus: http.StatusBadRequest,
			Message:    "downstream eventarc publish permission denied",
		}
	case statusCode == http.StatusNotFound:
		return notFoundErr("target Eventarc messageBus not found")
	case statusCode >= 500:
		return &errmap.DomainError{
			Kind:       errmap.KindUnavailable,
			Origin:     errmap.OriginGCPBackend,
			Code:       "InternalException",
			HTTPStatus: http.StatusInternalServerError,
			Message:    "downstream eventarc publish failed",
		}
	default:
		return &errmap.DomainError{
			Kind:       errmap.KindInternal,
			Origin:     errmap.OriginGCPBackend,
			Code:       "InternalException",
			HTTPStatus: http.StatusInternalServerError,
			Message:    "downstream eventarc publish rejected request",
		}
	}
}

func (b *Backend) publishToLiveEventarc(ctx context.Context, gcpBus string, events []CloudEventEnvelope) error {
	base := strings.TrimRight(strings.TrimSpace(b.cfg.EventarcPublishingEndpoint), "/")
	if base == "" {
		base = "https://eventarcpublishing.googleapis.com"
	}
	var endpoint string
	if strings.HasPrefix(gcpBus, "projects/") {
		endpoint = fmt.Sprintf("%s/v1/%s:publish", base, strings.TrimPrefix(gcpBus, "/"))
	} else {
		endpoint = fmt.Sprintf("%s/v1/projects/%s/locations/%s/messageBuses/%s:publish",
			base, b.cfg.GCPProjectID, b.cfg.GCPRegion, gcpBus)
	}

	tok := b.resolveGCPBearerToken(ctx)
	for _, ev := range events {
		ceJSON, err := buildEventarcCloudEventJSON(ev)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(map[string]string{
			"jsonMessage": string(ceJSON),
		})
		if err != nil {
			return err
		}

		for attempt := 1; attempt <= liveEventarcMaxAttempts; attempt++ {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
			if err != nil {
				return err
			}
			req.Header.Set("Content-Type", "application/json")
			if tok != "" {
				req.Header.Set("Authorization", "Bearer "+tok)
			}
			if attr, ok := audit.AttributionFromContext(ctx); ok {
				attr.InjectHTTPHeaders(req.Header, false)
			} else if reason, ok := gcpclient.RequestReasonFromContext(ctx); ok && reason != "" {
				req.Header.Set(audit.HeaderRequestReason, reason)
			}
			if ev.Traceparent != "" {
				req.Header.Set("traceparent", ev.Traceparent)
			}

			resp, err := b.httpClient.Do(req)
			if err != nil {
				return &errmap.DomainError{
					Kind:       errmap.KindUnavailable,
					Origin:     errmap.OriginGCPBackend,
					Code:       "InternalException",
					HTTPStatus: http.StatusInternalServerError,
					Message:    "downstream eventarc publish unavailable",
					Cause:      err,
				}
			}

			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16<<10))
				_ = resp.Body.Close()
				break
			}

			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, liveEventarcErrBodyLimit))
			_ = resp.Body.Close()
			gcpErr := sanitizeEventarcErrorBody(errBody, tok)
			slog.WarnContext(ctx, "eventbridge: downstream eventarc publish returned non-2xx",
				slog.Int("statusCode", resp.StatusCode),
				slog.String("messageBus", gcpBus),
				slog.Int("attempt", attempt),
				slog.String("gcpError", gcpErr),
			)

			if isRetryableEventarcStatus(resp.StatusCode) && attempt < liveEventarcMaxAttempts {
				delay := liveEventarcInitialBackoff << (attempt - 1)
				if waitErr := b.waitRetry(ctx, delay); waitErr != nil {
					return errmap.FromError(waitErr)
				}
				continue
			}
			return mapLiveEventarcError(resp.StatusCode)
		}
	}
	return nil
}

func (b *Backend) dispatchMatchedTargets(ctx context.Context, busName string, ce CloudEventEnvelope) {
	b.mu.RLock()
	bus, ok := b.buses[busName]
	if !ok || len(bus.Rules) == 0 {
		b.mu.RUnlock()
		return
	}
	var matchedTargets []Target
	for _, rule := range bus.Rules {
		if !strings.EqualFold(rule.State, "ENABLED") {
			continue
		}
		if rule.Compiled != nil && !rule.Compiled.MatchMap(ce.OuterEnvelope) {
			continue
		}
		for _, id := range rule.TargetOrder {
			if tgt, exists := rule.Targets[id]; exists {
				matchedTargets = append(matchedTargets, tgt)
			}
		}
	}
	b.mu.RUnlock()

	if len(matchedTargets) == 0 {
		return
	}

	outerBytes, err := json.Marshal(ce.OuterEnvelope)
	if err != nil {
		return
	}

	for _, tgt := range matchedTargets {
		if strings.HasPrefix(tgt.Arn, "arn:aws:sqs:") {
			queueName, acct := parseSQSTargetARN(tgt.Arn, b.cfg.AWSAccountID)
			if queueName == "" {
				continue
			}
			body := string(outerBytes)
			if tgt.Input != "" {
				body = tgt.Input
			}
			b.sendToSQSTargetBestEffort(ctx, acct, queueName, body, ce)
		}
	}
}

func parseSQSTargetARN(arn, defaultAccount string) (queueName, account string) {
	// arn:aws:sqs:<region>:<account>:<queueName>
	parts := strings.Split(arn, ":")
	if len(parts) < 6 {
		return "", defaultAccount
	}
	acct := parts[4]
	if acct == "" {
		acct = defaultAccount
	}
	return parts[5], acct
}

func (b *Backend) sendToSQSTargetBestEffort(ctx context.Context, account, queueName, body string, ce CloudEventEnvelope) {
	if b.cfg.SQSEndpoint == "" {
		return
	}
	qURL := fmt.Sprintf("%s/%s/%s", b.cfg.SQSEndpoint, account, queueName)
	reqBody, err := json.Marshal(map[string]any{
		"QueueUrl":    qURL,
		"MessageBody": body,
	})
	if err != nil {
		return
	}
	sendCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	req, err := http.NewRequestWithContext(sendCtx, http.MethodPost, b.cfg.SQSEndpoint+"/", bytes.NewReader(reqBody))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "AmazonSQS.SendMessage")
	req.Header.Set("X-Amzn-Query-Mode", "true")
	if ce.Traceparent != "" {
		req.Header.Set("traceparent", ce.Traceparent)
	}
	if attr, ok := audit.AttributionFromContext(ctx); ok {
		attr.InjectHTTPHeaders(req.Header, false)
	}

	resp, err := b.sqsClient.Do(req)
	if err != nil {
		// Best-effort: isolated F20 tests run without aws-sqs-sns (:8083).
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
}

// TestEventPattern validates and evaluates an EventBridge pattern against a sample Event JSON.
func (b *Backend) TestEventPattern(req TestEventPatternRequest) (TestEventPatternResponse, error) {
	compiled, err := ParseAndValidatePattern(req.EventPattern)
	if err != nil {
		return TestEventPatternResponse{}, invalidPatternErr(err.Error())
	}
	matched, err := compiled.MatchJSON(req.Event)
	if err != nil {
		return TestEventPatternResponse{}, validationErr(err.Error())
	}
	return TestEventPatternResponse{Result: matched}, nil
}

// DescribeEventBus returns metadata for an event bus or ResourceNotFoundException.
func (b *Backend) DescribeEventBus(nameOrARN string) (DescribeEventBusResponse, error) {
	name := NormalizeBusName(nameOrARN)
	b.mu.RLock()
	defer b.mu.RUnlock()
	bus, ok := b.buses[name]
	if !ok {
		return DescribeEventBusResponse{}, notFoundErr(fmt.Sprintf("Event bus %s does not exist.", name))
	}
	return DescribeEventBusResponse{
		Name: bus.Name,
		Arn:  bus.ARN,
	}, nil
}

// ListEventBuses returns all configured event buses optionally filtered by NamePrefix.
func (b *Backend) ListEventBuses(req ListEventBusesRequest) ListEventBusesResponse {
	b.mu.RLock()
	defer b.mu.RUnlock()
	names := make([]string, 0, len(b.buses))
	for name := range b.buses {
		if req.NamePrefix != "" && !strings.HasPrefix(name, req.NamePrefix) {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]EventBusSummary, 0, len(names))
	for _, n := range names {
		bus := b.buses[n]
		out = append(out, EventBusSummary{
			Name: bus.Name,
			Arn:  bus.ARN,
		})
	}
	return ListEventBusesResponse{EventBuses: out}
}

// CreateEventBus creates a custom event bus.
func (b *Backend) CreateEventBus(req CreateEventBusRequest) (CreateEventBusResponse, error) {
	name := NormalizeBusName(req.Name)
	if name == "" || name == "default" {
		return CreateEventBusResponse{}, validationErr("Event bus name must be a non-empty custom bus name.")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if existing, ok := b.buses[name]; ok {
		return CreateEventBusResponse{EventBusArn: existing.ARN}, nil
	}
	arn := b.busARN(name)
	tags := make(map[string]string, len(req.Tags))
	for _, t := range req.Tags {
		tags[t.Key] = t.Value
	}
	b.buses[name] = &busRecord{
		Name:        name,
		ARN:         arn,
		MessageBus:  b.resolveGCPMessageBus(name),
		Description: req.Description,
		Tags:        tags,
		Rules:       make(map[string]*ruleRecord),
	}
	return CreateEventBusResponse{EventBusArn: arn}, nil
}

// DeleteEventBus deletes a custom event bus.
func (b *Backend) DeleteEventBus(nameOrARN string) error {
	name := NormalizeBusName(nameOrARN)
	if name == "default" {
		return validationErr("Cannot delete default event bus.")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.buses[name]; !ok {
		return notFoundErr(fmt.Sprintf("Event bus %s does not exist.", name))
	}
	delete(b.buses, name)
	return nil
}

// PutRule creates or updates a rule on an event bus.
func (b *Backend) PutRule(req PutRuleRequest) (PutRuleResponse, error) {
	if strings.TrimSpace(req.Name) == "" {
		return PutRuleResponse{}, validationErr("Rule Name is required.")
	}
	busName := NormalizeBusName(req.EventBusName)

	var compiled *CompiledPattern
	var celExpr string
	if strings.TrimSpace(req.EventPattern) != "" {
		var err error
		compiled, err = ParseAndValidatePattern(req.EventPattern)
		if err != nil {
			return PutRuleResponse{}, invalidPatternErr(err.Error())
		}
		celExpr, _ = EventPatternToCEL(req.EventPattern)
	} else if strings.TrimSpace(req.ScheduleExpression) == "" {
		return PutRuleResponse{}, validationErr("Either EventPattern or ScheduleExpression must be specified.")
	}

	state := strings.ToUpper(strings.TrimSpace(req.State))
	if state == "" {
		state = "ENABLED"
	}
	if state != "ENABLED" && state != "DISABLED" {
		return PutRuleResponse{}, validationErr("Rule State must be ENABLED or DISABLED.")
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	bus, ok := b.buses[busName]
	if !ok {
		return PutRuleResponse{}, notFoundErr(fmt.Sprintf("Event bus %s does not exist.", busName))
	}
	existing, exists := bus.Rules[req.Name]
	if !exists {
		existing = &ruleRecord{
			Name:         req.Name,
			ARN:          b.ruleARN(busName, req.Name),
			EventBusName: busName,
			Targets:      make(map[string]Target),
			Tags:         make(map[string]string),
		}
		bus.Rules[req.Name] = existing
	}
	existing.EventPattern = req.EventPattern
	existing.Compiled = compiled
	existing.CELExpression = celExpr
	existing.ScheduleExpression = req.ScheduleExpression
	existing.State = state
	existing.Description = req.Description
	existing.RoleArn = req.RoleArn
	for _, t := range req.Tags {
		existing.Tags[t.Key] = t.Value
	}
	return PutRuleResponse{RuleArn: existing.ARN}, nil
}

// DescribeRule returns metadata for a rule.
func (b *Backend) DescribeRule(busOrARN, ruleName string) (DescribeRuleResponse, error) {
	busName := NormalizeBusName(busOrARN)
	b.mu.RLock()
	defer b.mu.RUnlock()
	bus, ok := b.buses[busName]
	if !ok {
		return DescribeRuleResponse{}, notFoundErr(fmt.Sprintf("Event bus %s does not exist.", busName))
	}
	rule, ok := bus.Rules[ruleName]
	if !ok {
		return DescribeRuleResponse{}, notFoundErr(fmt.Sprintf("Rule %s does not exist on event bus %s.", ruleName, busName))
	}
	return DescribeRuleResponse{
		Name:               rule.Name,
		Arn:                rule.ARN,
		EventPattern:       rule.EventPattern,
		ScheduleExpression: rule.ScheduleExpression,
		State:              rule.State,
		Description:        rule.Description,
		EventBusName:       rule.EventBusName,
	}, nil
}

// ListRules lists rules on an event bus.
func (b *Backend) ListRules(req ListRulesRequest) (ListRulesResponse, error) {
	busName := NormalizeBusName(req.EventBusName)
	b.mu.RLock()
	defer b.mu.RUnlock()
	bus, ok := b.buses[busName]
	if !ok {
		return ListRulesResponse{}, notFoundErr(fmt.Sprintf("Event bus %s does not exist.", busName))
	}
	names := make([]string, 0, len(bus.Rules))
	for name := range bus.Rules {
		if req.NamePrefix != "" && !strings.HasPrefix(name, req.NamePrefix) {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]RuleSummary, 0, len(names))
	for _, n := range names {
		r := bus.Rules[n]
		out = append(out, RuleSummary{
			Name:               r.Name,
			Arn:                r.ARN,
			EventPattern:       r.EventPattern,
			ScheduleExpression: r.ScheduleExpression,
			State:              r.State,
			Description:        r.Description,
			EventBusName:       r.EventBusName,
		})
	}
	return ListRulesResponse{Rules: out}, nil
}

// SetRuleState enables or disables a rule.
func (b *Backend) SetRuleState(busOrARN, ruleName, state string) error {
	busName := NormalizeBusName(busOrARN)
	b.mu.Lock()
	defer b.mu.Unlock()
	bus, ok := b.buses[busName]
	if !ok {
		return notFoundErr(fmt.Sprintf("Event bus %s does not exist.", busName))
	}
	rule, ok := bus.Rules[ruleName]
	if !ok {
		return notFoundErr(fmt.Sprintf("Rule %s does not exist on event bus %s.", ruleName, busName))
	}
	rule.State = state
	return nil
}

// DeleteRule deletes a rule (must have no targets or cleans up).
func (b *Backend) DeleteRule(busOrARN, ruleName string) error {
	busName := NormalizeBusName(busOrARN)
	b.mu.Lock()
	defer b.mu.Unlock()
	bus, ok := b.buses[busName]
	if !ok {
		return notFoundErr(fmt.Sprintf("Event bus %s does not exist.", busName))
	}
	if _, ok := bus.Rules[ruleName]; !ok {
		return notFoundErr(fmt.Sprintf("Rule %s does not exist on event bus %s.", ruleName, busName))
	}
	delete(bus.Rules, ruleName)
	return nil
}

// PutTargets adds or updates targets on a rule.
func (b *Backend) PutTargets(req PutTargetsRequest) (PutTargetsResponse, error) {
	busName := NormalizeBusName(req.EventBusName)
	b.mu.Lock()
	defer b.mu.Unlock()
	bus, ok := b.buses[busName]
	if !ok {
		return PutTargetsResponse{}, notFoundErr(fmt.Sprintf("Event bus %s does not exist.", busName))
	}
	rule, ok := bus.Rules[req.Rule]
	if !ok {
		return PutTargetsResponse{}, notFoundErr(fmt.Sprintf("Rule %s does not exist on event bus %s.", req.Rule, busName))
	}
	for _, t := range req.Targets {
		if _, exists := rule.Targets[t.Id]; !exists {
			rule.TargetOrder = append(rule.TargetOrder, t.Id)
		}
		rule.Targets[t.Id] = t
	}
	return PutTargetsResponse{
		FailedEntryCount: 0,
		FailedEntries:    []PutTargetsResultEntry{},
	}, nil
}

// ListTargetsByRule lists targets on a rule.
func (b *Backend) ListTargetsByRule(req ListTargetsByRuleRequest) (ListTargetsByRuleResponse, error) {
	busName := NormalizeBusName(req.EventBusName)
	b.mu.RLock()
	defer b.mu.RUnlock()
	bus, ok := b.buses[busName]
	if !ok {
		return ListTargetsByRuleResponse{}, notFoundErr(fmt.Sprintf("Event bus %s does not exist.", busName))
	}
	rule, ok := bus.Rules[req.Rule]
	if !ok {
		return ListTargetsByRuleResponse{}, notFoundErr(fmt.Sprintf("Rule %s does not exist on event bus %s.", req.Rule, busName))
	}
	out := make([]Target, 0, len(rule.TargetOrder))
	for _, id := range rule.TargetOrder {
		if t, exists := rule.Targets[id]; exists {
			out = append(out, t)
		}
	}
	return ListTargetsByRuleResponse{Targets: out}, nil
}

// RemoveTargets removes targets by ID from a rule.
func (b *Backend) RemoveTargets(req RemoveTargetsRequest) (RemoveTargetsResponse, error) {
	busName := NormalizeBusName(req.EventBusName)
	b.mu.Lock()
	defer b.mu.Unlock()
	bus, ok := b.buses[busName]
	if !ok {
		return RemoveTargetsResponse{}, notFoundErr(fmt.Sprintf("Event bus %s does not exist.", busName))
	}
	rule, ok := bus.Rules[req.Rule]
	if !ok {
		return RemoveTargetsResponse{}, notFoundErr(fmt.Sprintf("Rule %s does not exist on event bus %s.", req.Rule, busName))
	}
	removeSet := make(map[string]struct{}, len(req.Ids))
	for _, id := range req.Ids {
		removeSet[id] = struct{}{}
		delete(rule.Targets, id)
	}
	kept := make([]string, 0, len(rule.TargetOrder))
	for _, id := range rule.TargetOrder {
		if _, rm := removeSet[id]; !rm {
			kept = append(kept, id)
		}
	}
	rule.TargetOrder = kept
	return RemoveTargetsResponse{
		FailedEntryCount: 0,
		FailedEntries:    []PutTargetsResultEntry{},
	}, nil
}

// ListRuleNamesByTarget lists rule names associated with TargetArn.
func (b *Backend) ListRuleNamesByTarget(req ListRuleNamesByTargetRequest) (ListRuleNamesByTargetResponse, error) {
	busName := NormalizeBusName(req.EventBusName)
	b.mu.RLock()
	defer b.mu.RUnlock()
	bus, ok := b.buses[busName]
	if !ok {
		return ListRuleNamesByTargetResponse{}, notFoundErr(fmt.Sprintf("Event bus %s does not exist.", busName))
	}
	var names []string
	for _, r := range bus.Rules {
		for _, t := range r.Targets {
			if t.Arn == req.TargetArn {
				names = append(names, r.Name)
				break
			}
		}
	}
	sort.Strings(names)
	if names == nil {
		names = []string{}
	}
	return ListRuleNamesByTargetResponse{RuleNames: names}, nil
}

// ListTagsForResource returns tags for an event bus or rule ARN.
func (b *Backend) ListTagsForResource(arn string) (ListTagsForResourceResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	tags := b.findTagsLocked(arn)
	if tags == nil {
		return ListTagsForResourceResponse{}, notFoundErr(fmt.Sprintf("Resource %s does not exist.", arn))
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]Tag, 0, len(keys))
	for _, k := range keys {
		out = append(out, Tag{Key: k, Value: tags[k]})
	}
	return ListTagsForResourceResponse{Tags: out}, nil
}

// TagResource adds or updates tags on an event bus or rule ARN.
func (b *Backend) TagResource(arn string, newTags []Tag) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	tags := b.findTagsLocked(arn)
	if tags == nil {
		return notFoundErr(fmt.Sprintf("Resource %s does not exist.", arn))
	}
	for _, t := range newTags {
		tags[t.Key] = t.Value
	}
	return nil
}

// UntagResource removes tag keys from an event bus or rule ARN.
func (b *Backend) UntagResource(arn string, keys []string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	tags := b.findTagsLocked(arn)
	if tags == nil {
		return notFoundErr(fmt.Sprintf("Resource %s does not exist.", arn))
	}
	for _, k := range keys {
		delete(tags, k)
	}
	return nil
}

func (b *Backend) findTagsLocked(arn string) map[string]string {
	for _, bus := range b.buses {
		if bus.ARN == arn {
			if bus.Tags == nil {
				bus.Tags = make(map[string]string)
			}
			return bus.Tags
		}
		for _, rule := range bus.Rules {
			if rule.ARN == arn {
				if rule.Tags == nil {
					rule.Tags = make(map[string]string)
				}
				return rule.Tags
			}
		}
	}
	return nil
}

// SnapshotBuses returns a copy of known bus names for tests.
func (b *Backend) SnapshotBuses() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]string, 0, len(b.buses))
	for k := range b.buses {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// SnapshotRuleCEL returns the compiled CEL expression for a rule.
func (b *Backend) SnapshotRuleCEL(busName, ruleName string) string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	bus, ok := b.buses[NormalizeBusName(busName)]
	if !ok {
		return ""
	}
	rule, ok := bus.Rules[ruleName]
	if !ok {
		return ""
	}
	return rule.CELExpression
}

func validationErr(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		HTTPStatus: http.StatusBadRequest,
		Code:       "ValidationException",
		Message:    msg,
	}
}

func invalidPatternErr(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		HTTPStatus: http.StatusBadRequest,
		Code:       "InvalidEventPatternException",
		Message:    msg,
	}
}

func notFoundErr(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		HTTPStatus: http.StatusBadRequest,
		Code:       "ResourceNotFoundException",
		Message:    msg,
	}
}

func mapBackendGRPCError(err error) error {
	st, ok := status.FromError(err)
	if !ok {
		return &errmap.DomainError{
			Kind:       errmap.KindInternal,
			Origin:     errmap.OriginGCPBackend,
			HTTPStatus: http.StatusInternalServerError,
			Code:       "InternalException",
			Message:    "internal backend error",
		}
	}
	switch st.Code() {
	case codes.ResourceExhausted:
		return &errmap.DomainError{
			Kind:       errmap.KindThrottled,
			Origin:     errmap.OriginGCPQuota,
			HTTPStatus: http.StatusBadRequest,
			Code:       "ThrottlingException",
			Message:    errmap.SanitizeWireMessage(st.Message()),
		}
	case codes.NotFound:
		return notFoundErr(errmap.SanitizeWireMessage(st.Message()))
	case codes.InvalidArgument:
		return validationErr(errmap.SanitizeWireMessage(st.Message()))
	case codes.PermissionDenied:
		return &errmap.DomainError{
			Kind:       errmap.KindPermissionDenied,
			Origin:     errmap.OriginGCPIAM,
			HTTPStatus: http.StatusBadRequest,
			Code:       "AccessDeniedException",
			Message:    errmap.SanitizeWireMessage(st.Message()),
		}
	case codes.Unavailable, codes.DeadlineExceeded:
		return &errmap.DomainError{
			Kind:       errmap.KindUnavailable,
			Origin:     errmap.OriginGCPBackend,
			HTTPStatus: http.StatusInternalServerError,
			Code:       "InternalException",
			Message:    "downstream service unavailable",
		}
	default:
		return &errmap.DomainError{
			Kind:       errmap.KindInternal,
			Origin:     errmap.OriginGCPBackend,
			HTTPStatus: http.StatusInternalServerError,
			Code:       "InternalException",
			Message:    "internal backend error",
		}
	}
}

var _ = maps.Clone[map[string]string, string, string]
