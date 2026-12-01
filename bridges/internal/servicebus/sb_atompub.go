package servicebus

import (
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

func (rt *Router) handleAtomPub(w http.ResponseWriter, r *http.Request) {
	path := strings.Trim(r.URL.Path, "/")
	ctx := r.Context()

	// GET /$Resources/Queues or /$Resources/Topics
	if r.Method == http.MethodGet && strings.HasPrefix(strings.ToLower(path), "$resources/") {
		resKind := strings.ToLower(strings.TrimPrefix(path, "$Resources/"))
		resKind = strings.TrimPrefix(resKind, "$resources/")
		switch resKind {
		case "queues":
			var queues []QueueMeta
			if err := rt.svc.checkFaultAndObserve(ctx, "ListQueues", func() error {
				queues = rt.svc.backend.ListQueues(ctx)
				return nil
			}); err != nil {
				writeServiceBusHTTPError(w, err)
				return
			}
			writeAtomFeedQueues(w, queues)
			return
		case "topics":
			var topics []TopicMeta
			if err := rt.svc.checkFaultAndObserve(ctx, "ListTopics", func() error {
				topics = rt.svc.backend.ListTopics(ctx)
				return nil
			}); err != nil {
				writeServiceBusHTTPError(w, err)
				return
			}
			writeAtomFeedTopics(w, topics)
			return
		}
	}

	target := ParseEntityTarget(path)
	switch r.Method {
	case http.MethodGet:
		if target.IsTopic {
			if target.IsRulesList {
				var rules []RuleMeta
				if err := rt.svc.checkFaultAndObserve(ctx, "GetRules", func() error {
					var rerr error
					rules, rerr = rt.svc.backend.GetRules(ctx, target.QueueOrTopic, target.Subscription)
					return rerr
				}); err != nil {
					writeServiceBusHTTPError(w, err)
					return
				}
				writeAtomFeedRules(w, target.QueueOrTopic, target.Subscription, rules)
				return
			}
			if target.RuleName != "" {
				var rules []RuleMeta
				if err := rt.svc.checkFaultAndObserve(ctx, "GetRules", func() error {
					var rerr error
					rules, rerr = rt.svc.backend.GetRules(ctx, target.QueueOrTopic, target.Subscription)
					return rerr
				}); err != nil {
					writeServiceBusHTTPError(w, err)
					return
				}
				for _, rl := range rules {
					if rl.Name == target.RuleName {
						writeAtomRuleEntry(w, target.QueueOrTopic, target.Subscription, rl)
						return
					}
				}
				writeServiceBusHTTPError(w, entityNotFoundErr(target.Entity))
				return
			}
			var sub SubscriptionMeta
			var ok bool
			if err := rt.svc.checkFaultAndObserve(ctx, "GetSubscription", func() error {
				sub, ok = rt.svc.backend.GetSubscription(ctx, target.QueueOrTopic, target.Subscription)
				return nil
			}); err != nil {
				writeServiceBusHTTPError(w, err)
				return
			}
			if !ok {
				writeServiceBusHTTPError(w, entityNotFoundErr(target.Entity))
				return
			}
			writeAtomSubscriptionEntry(w, sub)
			return
		}
		var q QueueMeta
		var okQ bool
		if err := rt.svc.checkFaultAndObserve(ctx, "GetQueue", func() error {
			q, okQ = rt.svc.backend.GetQueue(ctx, target.QueueOrTopic)
			return nil
		}); err != nil {
			writeServiceBusHTTPError(w, err)
			return
		}
		if okQ {
			writeAtomQueueEntry(w, q)
			return
		}
		var t TopicMeta
		var okT bool
		if err := rt.svc.checkFaultAndObserve(ctx, "GetTopic", func() error {
			t, okT = rt.svc.backend.GetTopic(ctx, target.QueueOrTopic)
			return nil
		}); err != nil {
			writeServiceBusHTTPError(w, err)
			return
		}
		if okT {
			writeAtomTopicEntry(w, t)
			return
		}
		writeServiceBusHTTPError(w, entityNotFoundErr(target.Entity))

	case http.MethodPut:
		if target.IsTopic {
			if target.RuleName != "" {
				var rawBody []byte
				if r.Body != nil {
					rawBody, _ = io.ReadAll(io.LimitReader(r.Body, 256<<10))
				}
				rule := parseAtomRuleDescription(target.RuleName, rawBody)
				if err := rt.svc.checkFaultAndObserve(ctx, "AddRule", func() error {
					return rt.svc.backend.AddRule(ctx, target.QueueOrTopic, target.Subscription, rule)
				}); err != nil {
					writeServiceBusHTTPError(w, err)
					return
				}
				writeAtomRuleEntry(w, target.QueueOrTopic, target.Subscription, rule)
				return
			}
			var sub SubscriptionMeta
			err := rt.svc.checkFaultAndObserve(ctx, "CreateSubscription", func() error {
				var cerr error
				sub, cerr = rt.svc.backend.EnsureSubscription(ctx, target.QueueOrTopic, SubscriptionSeed{Name: target.Subscription})
				return cerr
			})
			if err != nil {
				writeServiceBusHTTPError(w, err)
				return
			}
			writeAtomSubscriptionEntry(w, sub)
			return
		}
		var rawBody []byte
		if r.Body != nil {
			rawBody, _ = io.ReadAll(io.LimitReader(r.Body, 256<<10))
		}
		bodyStr := string(rawBody)
		isTopicDesc := strings.Contains(bodyStr, "TopicDescription") ||
			(!strings.Contains(bodyStr, "QueueDescription") && rt.svc.backend.TopicExists(ctx, target.QueueOrTopic))
		if isTopicDesc {
			var t TopicMeta
			err := rt.svc.checkFaultAndObserve(ctx, "CreateTopic", func() error {
				var cerr error
				t, cerr = rt.svc.backend.EnsureTopic(ctx, TopicSeed{Name: target.QueueOrTopic})
				return cerr
			})
			if err != nil {
				writeServiceBusHTTPError(w, err)
				return
			}
			writeAtomTopicEntry(w, t)
			return
		}
		var q QueueMeta
		err := rt.svc.checkFaultAndObserve(ctx, "CreateQueue", func() error {
			var cerr error
			q, cerr = rt.svc.backend.EnsureQueue(ctx, QueueSeed{Name: target.QueueOrTopic})
			return cerr
		})
		if err != nil {
			writeServiceBusHTTPError(w, err)
			return
		}
		writeAtomQueueEntry(w, q)

	case http.MethodDelete:
		err := rt.svc.checkFaultAndObserve(ctx, "DeleteEntity", func() error {
			if target.IsTopic {
				if target.RuleName != "" {
					return rt.svc.backend.RemoveRule(ctx, target.QueueOrTopic, target.Subscription, target.RuleName)
				}
				return rt.svc.backend.DeleteSubscription(ctx, target.QueueOrTopic, target.Subscription)
			}
			if rt.svc.backend.QueueExists(ctx, target.QueueOrTopic) {
				return rt.svc.backend.DeleteQueue(ctx, target.QueueOrTopic)
			}
			return rt.svc.backend.DeleteTopic(ctx, target.QueueOrTopic)
		})
		if err != nil {
			writeServiceBusHTTPError(w, err)
			return
		}
		w.Header().Set("x-ms-request-id", uuid.NewString())
		w.WriteHeader(http.StatusOK)

	default:
		writeServiceBusHTTPError(w, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusMethodNotAllowed,
			Message:    "Unsupported AtomPub method",
		})
	}
}

func writeAtomQueueEntry(w http.ResponseWriter, q QueueMeta) {
	body := fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?>`+
		`<entry xmlns="http://www.w3.org/2005/Atom">`+
		`<id>%s</id><title type="text">%s</title>`+
		`<content type="application/xml">`+
		`<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">`+
		`<LockDuration>PT%dS</LockDuration>`+
		`<RequiresDuplicateDetection>%t</RequiresDuplicateDetection>`+
		`<RequiresSession>%t</RequiresSession>`+
		`<DefaultMessageTimeToLive>PT%dS</DefaultMessageTimeToLive>`+
		`<MaxDeliveryCount>%d</MaxDeliveryCount>`+
		`<Status>Active</Status>`+
		`</QueueDescription>`+
		`</content></entry>`,
		escapeXMLText(q.Name), escapeXMLText(q.Name),
		int(q.LockDuration/time.Second),
		q.RequiresDuplicateDetection,
		q.RequiresSession,
		int(q.DefaultMessageTTL/time.Second),
		q.MaxDeliveryCount,
	)
	writeAtomXML(w, http.StatusOK, body)
}

func writeAtomTopicEntry(w http.ResponseWriter, t TopicMeta) {
	body := fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?>`+
		`<entry xmlns="http://www.w3.org/2005/Atom">`+
		`<id>%s</id><title type="text">%s</title>`+
		`<content type="application/xml">`+
		`<TopicDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">`+
		`<DefaultMessageTimeToLive>PT%dS</DefaultMessageTimeToLive>`+
		`<Status>Active</Status>`+
		`</TopicDescription>`+
		`</content></entry>`,
		escapeXMLText(t.Name), escapeXMLText(t.Name),
		int(t.DefaultTTL/time.Second),
	)
	writeAtomXML(w, http.StatusOK, body)
}

func writeAtomSubscriptionEntry(w http.ResponseWriter, s SubscriptionMeta) {
	body := fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?>`+
		`<entry xmlns="http://www.w3.org/2005/Atom">`+
		`<id>%s/Subscriptions/%s</id><title type="text">%s</title>`+
		`<content type="application/xml">`+
		`<SubscriptionDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">`+
		`<LockDuration>PT%dS</LockDuration>`+
		`<RequiresSession>%t</RequiresSession>`+
		`<MaxDeliveryCount>%d</MaxDeliveryCount>`+
		`<Status>Active</Status>`+
		`</SubscriptionDescription>`+
		`</content></entry>`,
		escapeXMLText(s.TopicName), escapeXMLText(s.Name), escapeXMLText(s.Name),
		int(s.LockDuration/time.Second),
		s.RequiresSession,
		s.MaxDeliveryCount,
	)
	writeAtomXML(w, http.StatusOK, body)
}

func writeAtomFeedQueues(w http.ResponseWriter, queues []QueueMeta) {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?><feed xmlns="http://www.w3.org/2005/Atom">`)
	for _, q := range queues {
		fmt.Fprintf(&b, `<entry><title type="text">%s</title><content type="application/xml"><QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><RequiresSession>%t</RequiresSession><MaxDeliveryCount>%d</MaxDeliveryCount></QueueDescription></content></entry>`,
			escapeXMLText(q.Name), q.RequiresSession, q.MaxDeliveryCount)
	}
	b.WriteString(`</feed>`)
	writeAtomXML(w, http.StatusOK, b.String())
}

func writeAtomFeedTopics(w http.ResponseWriter, topics []TopicMeta) {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?><feed xmlns="http://www.w3.org/2005/Atom">`)
	for _, t := range topics {
		fmt.Fprintf(&b, `<entry><title type="text">%s</title><content type="application/xml"><TopicDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><Status>Active</Status></TopicDescription></content></entry>`,
			escapeXMLText(t.Name))
	}
	b.WriteString(`</feed>`)
	writeAtomXML(w, http.StatusOK, b.String())
}

func parseAtomRuleDescription(ruleName string, rawBody []byte) RuleMeta {
	rule := RuleMeta{
		Name:       ruleName,
		FilterType: RuleFilterTrue,
		SqlFilter:  "1=1",
	}
	var env struct {
		Content struct {
			RuleDesc struct {
				Filter struct {
					Type          string `xml:"http://www.w3.org/2001/XMLSchema-instance type,attr"`
					SqlExpression string `xml:"SqlExpression"`
					Subject       string `xml:"Label"`
					ContentType   string `xml:"ContentType"`
					CorrelationId string `xml:"CorrelationId"`
					MessageId     string `xml:"MessageId"`
					To            string `xml:"To"`
					ReplyTo       string `xml:"ReplyTo"`
					SessionId     string `xml:"SessionId"`
				} `xml:"Filter"`
			} `xml:"RuleDescription"`
		} `xml:"content"`
	}
	if xml.Unmarshal(rawBody, &env) == nil {
		f := env.Content.RuleDesc.Filter
		switch {
		case strings.Contains(f.Type, "FalseFilter"):
			rule.FilterType = RuleFilterFalse
			rule.SqlFilter = "1=0"
		case strings.Contains(f.Type, "CorrelationFilter"):
			rule.FilterType = RuleFilterCorrelation
			rule.Correlation = &CorrelationFilter{
				Subject:       f.Subject,
				ContentType:   f.ContentType,
				CorrelationId: f.CorrelationId,
				MessageId:     f.MessageId,
				To:            f.To,
				ReplyTo:       f.ReplyTo,
				SessionId:     f.SessionId,
			}
		case strings.Contains(f.Type, "SqlFilter") && strings.TrimSpace(f.SqlExpression) != "":
			rule.FilterType = RuleFilterSql
			rule.SqlFilter = strings.TrimSpace(f.SqlExpression)
		case strings.TrimSpace(f.SqlExpression) != "":
			rule.FilterType = RuleFilterSql
			rule.SqlFilter = strings.TrimSpace(f.SqlExpression)
		}
	}
	return rule
}

func formatAtomRuleContent(r RuleMeta) string {
	filterType := "TrueFilter"
	filterInner := `<SqlExpression>1=1</SqlExpression><CompatibilityLevel>20</CompatibilityLevel>`
	switch r.FilterType {
	case RuleFilterFalse:
		filterType = "FalseFilter"
		filterInner = `<SqlExpression>1=0</SqlExpression><CompatibilityLevel>20</CompatibilityLevel>`
	case RuleFilterSql:
		filterType = "SqlFilter"
		expr := r.SqlFilter
		if expr == "" {
			expr = "1=1"
		}
		filterInner = fmt.Sprintf(`<SqlExpression>%s</SqlExpression><CompatibilityLevel>20</CompatibilityLevel>`, escapeXMLText(expr))
	case RuleFilterCorrelation:
		filterType = "CorrelationFilter"
		var b strings.Builder
		if r.Correlation != nil {
			if r.Correlation.CorrelationId != "" {
				fmt.Fprintf(&b, `<CorrelationId>%s</CorrelationId>`, escapeXMLText(r.Correlation.CorrelationId))
			}
			if r.Correlation.MessageId != "" {
				fmt.Fprintf(&b, `<MessageId>%s</MessageId>`, escapeXMLText(r.Correlation.MessageId))
			}
			if r.Correlation.To != "" {
				fmt.Fprintf(&b, `<To>%s</To>`, escapeXMLText(r.Correlation.To))
			}
			if r.Correlation.ReplyTo != "" {
				fmt.Fprintf(&b, `<ReplyTo>%s</ReplyTo>`, escapeXMLText(r.Correlation.ReplyTo))
			}
			if r.Correlation.Subject != "" {
				fmt.Fprintf(&b, `<Label>%s</Label>`, escapeXMLText(r.Correlation.Subject))
			}
			if r.Correlation.SessionId != "" {
				fmt.Fprintf(&b, `<SessionId>%s</SessionId>`, escapeXMLText(r.Correlation.SessionId))
			}
			if r.Correlation.ContentType != "" {
				fmt.Fprintf(&b, `<ContentType>%s</ContentType>`, escapeXMLText(r.Correlation.ContentType))
			}
		}
		filterInner = b.String()
	}
	return fmt.Sprintf(
		`<RuleDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect" xmlns:i="http://www.w3.org/2001/XMLSchema-instance">`+
			`<Filter i:type="%s">%s</Filter>`+
			`<Name>%s</Name>`+
			`</RuleDescription>`,
		filterType, filterInner, escapeXMLText(r.Name),
	)
}

func writeAtomRuleEntry(w http.ResponseWriter, topic, sub string, r RuleMeta) {
	body := fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?>`+
		`<entry xmlns="http://www.w3.org/2005/Atom">`+
		`<id>%s/Subscriptions/%s/Rules/%s</id><title type="text">%s</title>`+
		`<content type="application/xml">%s</content></entry>`,
		escapeXMLText(topic), escapeXMLText(sub), escapeXMLText(r.Name),
		escapeXMLText(r.Name), formatAtomRuleContent(r),
	)
	writeAtomXML(w, http.StatusOK, body)
}

func writeAtomFeedRules(w http.ResponseWriter, topic, sub string, rules []RuleMeta) {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?><feed xmlns="http://www.w3.org/2005/Atom">`)
	for _, r := range rules {
		fmt.Fprintf(&b, `<entry><id>%s/Subscriptions/%s/Rules/%s</id><title type="text">%s</title><content type="application/xml">%s</content></entry>`,
			escapeXMLText(topic), escapeXMLText(sub), escapeXMLText(r.Name),
			escapeXMLText(r.Name), formatAtomRuleContent(r),
		)
	}
	b.WriteString(`</feed>`)
	writeAtomXML(w, http.StatusOK, b.String())
}

func writeAtomXML(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/atom+xml; type=entry; charset=utf-8")
	w.Header().Set("x-ms-request-id", uuid.NewString())
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

func escapeXMLText(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}
