package servicebus

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/lease"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

type xmlQueueMessageReq struct {
	XMLName     xml.Name `xml:"QueueMessage"`
	MessageText string   `xml:"MessageText"`
}

func (rt *Router) handleQueueStorage(w http.ResponseWriter, r *http.Request) {
	account, queueName, isMessages, msgID, ok := parseQueueStoragePath(r.URL.Path, rt.svc.cfg.StorageAccountName)
	if !ok {
		writeQueueStorageError(w, r, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusBadRequest,
			Code:       "InvalidUri",
			Message:    "Invalid Azure Queue Storage URI.",
		})
		return
	}

	ctx := r.Context()
	q := r.URL.Query()
	comp := strings.ToLower(strings.TrimSpace(q.Get("comp")))

	// Account-level queue list: GET /{account}?comp=list
	if queueName == "" && r.Method == http.MethodGet && comp == "list" {
		var queues []StorageQueueMeta
		err := rt.svc.checkFaultAndObserve(ctx, "ListStorageQueues", func() error {
			queues = rt.svc.backend.ListStorageQueues(ctx, account)
			return nil
		})
		if err != nil {
			writeQueueStorageError(w, r, err)
			return
		}
		var b strings.Builder
		b.WriteString(xml.Header)
		b.WriteString(`<EnumerationResults><Queues>`)
		for _, sq := range queues {
			fmt.Fprintf(&b, `<Queue><Name>%s</Name></Queue>`, escapeXMLText(sq.Name))
		}
		b.WriteString(`</Queues><NextMarker/></EnumerationResults>`)
		writeQueueStorageXML(w, r, http.StatusOK, b.String())
		return
	}

	// Queue-level operations: /{account}/{queue}
	if !isMessages && msgID == "" {
		switch r.Method {
		case http.MethodPut:
			if comp == "metadata" {
				meta := make(map[string]string)
				for hk, hvs := range r.Header {
					lk := strings.ToLower(hk)
					if strings.HasPrefix(lk, "x-ms-meta-") && len(hvs) > 0 {
						meta[strings.TrimPrefix(lk, "x-ms-meta-")] = hvs[0]
					}
				}
				err := rt.svc.checkFaultAndObserve(ctx, "SetQueueMetadata", func() error {
					return rt.svc.backend.SetStorageQueueMetadata(ctx, account, queueName, meta)
				})
				if err != nil {
					writeQueueStorageError(w, r, err)
					return
				}
				stampAzureQueueHeaders(w, r)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			existed := rt.svc.backend.StorageQueueExists(ctx, account, queueName)
			err := rt.svc.checkFaultAndObserve(ctx, "CreateStorageQueue", func() error {
				_, cerr := rt.svc.backend.EnsureStorageQueue(ctx, account, StorageQueueSeed{Name: queueName})
				return cerr
			})
			if err != nil {
				writeQueueStorageError(w, r, err)
				return
			}
			stampAzureQueueHeaders(w, r)
			if existed {
				w.WriteHeader(http.StatusNoContent)
			} else {
				w.WriteHeader(http.StatusCreated)
			}
			return

		case http.MethodGet, http.MethodHead:
			var sq StorageQueueMeta
			var exists bool
			err := rt.svc.checkFaultAndObserve(ctx, "GetQueueMetadata", func() error {
				sq, exists = rt.svc.backend.GetStorageQueue(ctx, account, queueName)
				return nil
			})
			if err != nil {
				writeQueueStorageError(w, r, err)
				return
			}
			if !exists {
				writeQueueStorageError(w, r, storageQueueNotFoundErr(queueName))
				return
			}
			cnt := rt.svc.backend.ApproxStorageQueueCount(ctx, account, queueName)
			stampAzureQueueHeaders(w, r)
			w.Header().Set("x-ms-approximate-messages-count", strconv.Itoa(cnt))
			for mk, mv := range sq.Metadata {
				w.Header().Set("x-ms-meta-"+mk, mv)
			}
			w.WriteHeader(http.StatusOK)
			return

		case http.MethodDelete:
			err := rt.svc.checkFaultAndObserve(ctx, "DeleteStorageQueue", func() error {
				return rt.svc.backend.DeleteStorageQueue(ctx, account, queueName)
			})
			if err != nil {
				writeQueueStorageError(w, r, err)
				return
			}
			stampAzureQueueHeaders(w, r)
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}

	// Messages collection: /{account}/{queue}/messages
	if isMessages && msgID == "" {
		sq, exists := rt.svc.backend.GetStorageQueue(ctx, account, queueName)
		if !exists {
			writeQueueStorageError(w, r, storageQueueNotFoundErr(queueName))
			return
		}

		switch r.Method {
		case http.MethodPost:
			maxBytes := rt.svc.cfg.MaxQueueMessageBytes
			raw, err := io.ReadAll(io.LimitReader(r.Body, int64(maxBytes)+256))
			if err != nil {
				writeQueueStorageError(w, r, &errmap.DomainError{
					Kind:       errmap.KindInvalidArgument,
					HTTPStatus: http.StatusBadRequest,
					Code:       "InvalidXmlDocument",
					Message:    "Failed to read queue message body.",
				})
				return
			}
			if len(raw) > maxBytes {
				writeQueueStorageError(w, r, &errmap.DomainError{
					Kind:       errmap.KindPayloadTooLarge,
					HTTPStatus: http.StatusBadRequest,
					Code:       "RequestBodyTooLarge",
					Message:    fmt.Sprintf("The request body is too large and exceeds the maximum permissible limit (%d bytes).", maxBytes),
				})
				return
			}
			var reqMsg xmlQueueMessageReq
			if err := xml.Unmarshal(raw, &reqMsg); err != nil {
				writeQueueStorageError(w, r, &errmap.DomainError{
					Kind:       errmap.KindInvalidArgument,
					HTTPStatus: http.StatusBadRequest,
					Code:       "InvalidXmlDocument",
					Message:    "Invalid QueueMessage XML document.",
				})
				return
			}
			if len(reqMsg.MessageText) > maxBytes {
				writeQueueStorageError(w, r, &errmap.DomainError{
					Kind:       errmap.KindPayloadTooLarge,
					HTTPStatus: http.StatusBadRequest,
					Code:       "RequestBodyTooLarge",
					Message:    fmt.Sprintf("MessageText exceeds maximum limit (%d bytes).", maxBytes),
				})
				return
			}

			visTimeout := 0
			if rawV := strings.TrimSpace(q.Get("visibilitytimeout")); rawV != "" {
				if v, err := strconv.Atoi(rawV); err == nil && v >= 0 {
					visTimeout = v
				}
			}
			msgTTL := sq.MessageTTL
			if rawT := strings.TrimSpace(q.Get("messagettl")); rawT != "" {
				if v, err := strconv.Atoi(rawT); err == nil && v > 0 {
					msgTTL = time.Duration(v) * time.Second
				}
			}

			now := rt.svc.clock().UTC()
			generatedID := uuid.NewString()
			expTime := now.Add(msgTTL)
			nextVis := now.Add(time.Duration(visTimeout) * time.Second)
			m := Message{
				MessageID: generatedID,
				Body:      []byte(reqMsg.MessageText),
				Properties: BrokerProperties{
					MessageId: generatedID,
				},
				Attributes: rt.svc.injectActorAttrs(ctx, map[string]string{
					"_qs_account":    account,
					"_qs_queue":      queueName,
					"_qs_expiration": expTime.Format(time.RFC3339),
				}),
				EnqueuedTimeUtc: now,
			}

			if visTimeout > 0 {
				err = rt.svc.checkFaultAndObserve(ctx, "EnqueueMessage", func() error {
					_, serr := rt.svc.backend.ScheduleMessage(ctx, sq.PubSubTopic, m, nextVis)
					return serr
				})
			} else {
				err = rt.svc.checkFaultAndObserve(ctx, "EnqueueMessage", func() error {
					_, perr := rt.svc.backend.Publish(ctx, sq.PubSubTopic, m)
					return perr
				})
			}
			if err != nil {
				writeQueueStorageError(w, r, err)
				return
			}

			pop := rt.svc.popReceipts.Issue(PopReceiptEntry{
				Queue:           queueName,
				MessageID:       generatedID,
				MessageText:     reqMsg.MessageText,
				InsertionTime:   now,
				ExpirationTime:  expTime,
				TimeNextVisible: nextVis,
			})
			xmlBody := fmt.Sprintf(
				`<?xml version="1.0" encoding="utf-8"?><QueueMessagesList><QueueMessage>`+
					`<MessageId>%s</MessageId>`+
					`<InsertionTime>%s</InsertionTime>`+
					`<ExpirationTime>%s</ExpirationTime>`+
					`<PopReceipt>%s</PopReceipt>`+
					`<TimeNextVisible>%s</TimeNextVisible>`+
					`</QueueMessage></QueueMessagesList>`,
				escapeXMLText(generatedID),
				escapeXMLText(formatRFC1123UTC(now)),
				escapeXMLText(formatRFC1123UTC(expTime)),
				escapeXMLText(pop.PopReceipt),
				escapeXMLText(formatRFC1123UTC(nextVis)),
			)
			writeQueueStorageXML(w, r, http.StatusCreated, xmlBody)
			return

		case http.MethodGet:
			numMsgs := 1
			if rawN := strings.TrimSpace(q.Get("numofmessages")); rawN != "" {
				n, err := strconv.Atoi(rawN)
				if err != nil || n < 1 || n > 32 {
					writeQueueStorageError(w, r, &errmap.DomainError{
						Kind:       errmap.KindInvalidArgument,
						HTTPStatus: http.StatusBadRequest,
						Code:       "OutOfRangeInput",
						Message:    "numofmessages must be between 1 and 32.",
					})
					return
				}
				numMsgs = n
			}
			visSecs := 30
			if rawV := strings.TrimSpace(q.Get("visibilitytimeout")); rawV != "" {
				if v, err := strconv.Atoi(rawV); err == nil && v >= 0 {
					visSecs = v
				}
			}
			peekOnly := strings.EqualFold(q.Get("peekonly"), "true")

			target := SubTarget{
				Entity:       sq.Name,
				QueueOrTopic: sq.Name,
				TopicShort:   sq.PubSubTopic,
				SubShort:     sq.PubSubSub,
			}

			if peekOnly {
				var msgs []Message
				err := rt.svc.checkFaultAndObserve(ctx, "PeekMessages", func() error {
					var perr error
					msgs, perr = rt.svc.backend.PeekMessages(ctx, target, 0, numMsgs)
					return perr
				})
				if err != nil {
					writeQueueStorageError(w, r, err)
					return
				}
				var b strings.Builder
				b.WriteString(`<?xml version="1.0" encoding="utf-8"?><QueueMessagesList>`)
				for _, m := range msgs {
					ins := m.EnqueuedTimeUtc
					if ins.IsZero() {
						ins = rt.svc.clock().UTC()
					}
					exp := ins.Add(sq.MessageTTL)
					fmt.Fprintf(&b, `<QueueMessage><MessageId>%s</MessageId><InsertionTime>%s</InsertionTime><ExpirationTime>%s</ExpirationTime><DequeueCount>%d</DequeueCount><MessageText>%s</MessageText></QueueMessage>`,
						escapeXMLText(m.MessageID),
						escapeXMLText(formatRFC1123UTC(ins)),
						escapeXMLText(formatRFC1123UTC(exp)),
						max(1, m.DeliveryCount),
						escapeXMLText(string(m.Body)),
					)
				}
				b.WriteString(`</QueueMessagesList>`)
				writeQueueStorageXML(w, r, http.StatusOK, b.String())
				return
			}

			var pulled []PulledMessage
			err := rt.svc.checkFaultAndObserve(ctx, "DequeueMessages", func() error {
				var perr error
				pulled, perr = rt.svc.backend.Pull(ctx, target, numMsgs, "", 0)
				return perr
			})
			if err != nil {
				writeQueueStorageError(w, r, err)
				return
			}

			visDur := time.Duration(visSecs) * time.Second
			now := rt.svc.clock().UTC()
			nextVis := now.Add(visDur)

			var b strings.Builder
			b.WriteString(`<?xml version="1.0" encoding="utf-8"?><QueueMessagesList>`)
			for _, pm := range pulled {
				if lease.NeedsBackgroundLease(visDur, lease.DefaultExtendDuration) {
					_, _ = rt.svc.leases.Acquire(ctx, lease.AcquireRequest{
						LeaseID:       pm.AckID,
						Subscription:  pm.SubName,
						AckID:         pm.AckID,
						Duration:      visDur,
						InitialExtend: true,
					})
				} else {
					_ = rt.svc.backend.ModifyAckDeadline(ctx, pm.SubName, pm.AckID, clampPubSubAckDeadline(visDur))
				}
				ins := pm.Message.EnqueuedTimeUtc
				if ins.IsZero() {
					ins = now
				}
				exp := ins.Add(sq.MessageTTL)
				if rawExp := pm.Message.Attributes["_qs_expiration"]; rawExp != "" {
					if parsedExp, perr := time.Parse(time.RFC3339, rawExp); perr == nil {
						exp = parsedExp
					}
				}
				pop := rt.svc.popReceipts.Issue(PopReceiptEntry{
					Queue:           queueName,
					MessageID:       pm.Message.MessageID,
					AckID:           pm.AckID,
					MessageText:     string(pm.Message.Body),
					DequeueCount:    pm.DeliveryAttempt,
					InsertionTime:   ins,
					ExpirationTime:  exp,
					TimeNextVisible: nextVis,
				})
				fmt.Fprintf(&b,
					`<QueueMessage><MessageId>%s</MessageId><InsertionTime>%s</InsertionTime><ExpirationTime>%s</ExpirationTime><PopReceipt>%s</PopReceipt><TimeNextVisible>%s</TimeNextVisible><DequeueCount>%d</DequeueCount><MessageText>%s</MessageText></QueueMessage>`,
					escapeXMLText(pm.Message.MessageID),
					escapeXMLText(formatRFC1123UTC(ins)),
					escapeXMLText(formatRFC1123UTC(exp)),
					escapeXMLText(pop.PopReceipt),
					escapeXMLText(formatRFC1123UTC(nextVis)),
					pm.DeliveryAttempt,
					escapeXMLText(string(pm.Message.Body)),
				)
			}
			b.WriteString(`</QueueMessagesList>`)
			writeQueueStorageXML(w, r, http.StatusOK, b.String())
			return

		case http.MethodDelete:
			err := rt.svc.checkFaultAndObserve(ctx, "ClearMessages", func() error {
				return rt.svc.backend.Seek(ctx, sq.PubSubSub, rt.svc.clock().UTC())
			})
			if err != nil {
				writeQueueStorageError(w, r, err)
				return
			}
			stampAzureQueueHeaders(w, r)
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}

	// Single message operations: /{account}/{queue}/messages/{msgId}
	if isMessages && msgID != "" {
		sq, exists := rt.svc.backend.GetStorageQueue(ctx, account, queueName)
		if !exists {
			writeQueueStorageError(w, r, storageQueueNotFoundErr(queueName))
			return
		}
		popReceipt := q.Get("popreceipt")
		if popReceipt == "" {
			writeQueueStorageError(w, r, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				HTTPStatus: http.StatusBadRequest,
				Code:       "MissingRequiredQueryParameter",
				Message:    "Missing required query parameter: popreceipt.",
			})
			return
		}

		switch r.Method {
		case http.MethodPut:
			visSecs := 0
			if rawV := strings.TrimSpace(q.Get("visibilitytimeout")); rawV != "" {
				if v, err := strconv.Atoi(rawV); err == nil && v >= 0 {
					visSecs = v
				}
			}
			maxBytes := rt.svc.cfg.MaxQueueMessageBytes
			raw, err := io.ReadAll(io.LimitReader(r.Body, int64(maxBytes)+256))
			if err != nil {
				writeQueueStorageError(w, r, &errmap.DomainError{
					Kind:       errmap.KindInvalidArgument,
					HTTPStatus: http.StatusBadRequest,
					Code:       "InvalidXmlDocument",
					Message:    "Failed to read queue message body.",
				})
				return
			}
			if len(raw) > maxBytes {
				writeQueueStorageError(w, r, &errmap.DomainError{
					Kind:       errmap.KindPayloadTooLarge,
					HTTPStatus: http.StatusBadRequest,
					Code:       "RequestBodyTooLarge",
					Message:    fmt.Sprintf("The request body is too large and exceeds the maximum permissible limit (%d bytes).", maxBytes),
				})
				return
			}
			var newText string
			hasBody := false
			if len(strings.TrimSpace(string(raw))) > 0 {
				var reqMsg xmlQueueMessageReq
				if err := xml.Unmarshal(raw, &reqMsg); err != nil {
					writeQueueStorageError(w, r, &errmap.DomainError{
						Kind:       errmap.KindInvalidArgument,
						HTTPStatus: http.StatusBadRequest,
						Code:       "InvalidXmlDocument",
						Message:    "Invalid QueueMessage XML document.",
					})
					return
				}
				if len(reqMsg.MessageText) > maxBytes {
					writeQueueStorageError(w, r, &errmap.DomainError{
						Kind:       errmap.KindPayloadTooLarge,
						HTTPStatus: http.StatusBadRequest,
						Code:       "RequestBodyTooLarge",
						Message:    fmt.Sprintf("MessageText exceeds maximum limit (%d bytes).", maxBytes),
					})
					return
				}
				newText = reqMsg.MessageText
				hasBody = true
			}

			nextVis := rt.svc.clock().UTC().Add(time.Duration(visSecs) * time.Second)
			prev, err := rt.svc.popReceipts.ValidateAndRotate(queueName, msgID, popReceipt, "", newText, nextVis)
			if err != nil {
				writeQueueStorageError(w, r, &errmap.DomainError{
					Kind:       errmap.KindLockLost,
					HTTPStatus: http.StatusNotFound,
					Code:       "PopReceiptMismatch",
					Message:    "The specified pop receipt did not match or has expired.",
				})
				return
			}
			textChanged := hasBody && prev.PrevMessageText != newText
			visDur := time.Duration(visSecs) * time.Second
			err = rt.svc.checkFaultAndObserve(ctx, "UpdateMessage", func() error {
				if visDur > 0 && lease.NeedsBackgroundLease(visDur, lease.DefaultExtendDuration) {
					if hasBody {
						if uerr := rt.svc.backend.UpdateStorageQueueMessage(ctx, account, queueName, sq.PubSubSub, prev.AckID, newText, true, textChanged, visDur); uerr != nil {
							return uerr
						}
					}
					_, uerr := rt.svc.leases.Update(ctx, prev.AckID, visDur)
					return uerr
				}
				return rt.svc.backend.UpdateStorageQueueMessage(ctx, account, queueName, sq.PubSubSub, prev.AckID, newText, hasBody, textChanged, visDur)
			})
			if err != nil {
				writeQueueStorageError(w, r, err)
				return
			}

			stampAzureQueueHeaders(w, r)
			w.Header().Set("x-ms-popreceipt", prev.PopReceipt)
			w.Header().Set("x-ms-time-next-visible", formatRFC1123UTC(nextVis))
			w.WriteHeader(http.StatusNoContent)
			return

		case http.MethodDelete:
			consumed, err := rt.svc.popReceipts.ValidateAndConsume(queueName, msgID, popReceipt)
			if err != nil {
				writeQueueStorageError(w, r, &errmap.DomainError{
					Kind:       errmap.KindLockLost,
					HTTPStatus: http.StatusNotFound,
					Code:       "PopReceiptMismatch",
					Message:    "The specified pop receipt did not match or message was not found.",
				})
				return
			}
			_ = rt.svc.leases.Release(ctx, consumed.AckID)
			err = rt.svc.checkFaultAndObserve(ctx, "DeleteMessage", func() error {
				return rt.svc.backend.Acknowledge(ctx, sq.PubSubSub, consumed.AckID)
			})
			if err != nil {
				writeQueueStorageError(w, r, err)
				return
			}
			stampAzureQueueHeaders(w, r)
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}

	writeQueueStorageError(w, r, &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		HTTPStatus: http.StatusMethodNotAllowed,
		Code:       "UnsupportedHttpVerb",
		Message:    "Unsupported HTTP verb for Queue Storage resource.",
	})
}

func parseQueueStoragePath(rawPath, defaultAccount string) (account, queueName string, isMessages bool, msgID string, ok bool) {
	trimmed := strings.Trim(rawPath, "/")
	if trimmed == "" {
		return "", "", false, "", false
	}
	parts := strings.Split(trimmed, "/")
	switch len(parts) {
	case 1:
		return parts[0], "", false, "", true
	case 2:
		return parts[0], parts[1], false, "", true
	case 3:
		if strings.EqualFold(parts[2], "messages") {
			return parts[0], parts[1], true, "", true
		}
		return "", "", false, "", false
	case 4:
		if strings.EqualFold(parts[2], "messages") {
			return parts[0], parts[1], true, parts[3], true
		}
		return "", "", false, "", false
	default:
		_ = defaultAccount
		return "", "", false, "", false
	}
}

func stampAzureQueueHeaders(w http.ResponseWriter, r *http.Request) {
	opts := protocol.AzureHeaderOptions{
		Version:         r.Header.Get("x-ms-version"),
		ClientRequestID: r.Header.Get("x-ms-client-request-id"),
	}
	_, _, _ = protocol.SetAzureCommonHeaders(w.Header(), r, opts)
}

func writeQueueStorageXML(w http.ResponseWriter, r *http.Request, status int, body string) {
	stampAzureQueueHeaders(w, r)
	w.Header().Set("Content-Type", protocol.ContentTypeAzureXML)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte(body))
	}
}

func writeQueueStorageError(w http.ResponseWriter, r *http.Request, err error) {
	_ = errmap.WriteAzureREST(w, r, err, errmap.AzureRESTOptions{
		Flavor: errmap.AzureFlavorStorageXML,
	})
}

var _ context.Context = nil
