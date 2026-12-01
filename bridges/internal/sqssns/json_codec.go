package sqssns

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const maxJSONBodyBytes = 16 << 20 // 16 MiB bound for safe request reading

func (h *Router) handleSQSJSON(w http.ResponseWriter, r *http.Request, op string) error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxJSONBodyBytes+1))
	if err != nil {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusBadRequest,
			Code:       "SerializationException",
			Message:    "Failed to read request body.",
		}
	}
	if len(raw) > maxJSONBodyBytes {
		return batchTooLongErr("Request body exceeds maximum allowed size.")
	}
	if len(raw) == 0 {
		raw = []byte("{}")
	}

	writeOK := func(resp any) error {
		return protocol.WriteAWSJSONResponse(w, http.StatusOK, resp, protocol.AWSJSONResponseOptions{
			Version:      "1.0",
			IncludeCRC32: false,
		})
	}

	ctx := h.svc.withRequestEndpoint(r)
	switch op {
	case "CreateQueue":
		var req struct {
			QueueName  string            `json:"QueueName"`
			Attributes map[string]string `json:"Attributes"`
			Tags       map[string]string `json:"tags"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qURL, err := h.svc.CreateQueue(ctx, req.QueueName, req.Attributes, req.Tags)
		if err != nil {
			return err
		}
		return writeOK(map[string]string{"QueueUrl": qURL})

	case "DeleteQueue":
		var req struct {
			QueueURL string `json:"QueueUrl"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		if err := h.svc.DeleteQueue(ctx, qName); err != nil {
			return err
		}
		return writeOK(struct{}{})

	case "GetQueueUrl":
		var req struct {
			QueueName string `json:"QueueName"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qURL, err := h.svc.GetQueueURL(ctx, req.QueueName)
		if err != nil {
			return err
		}
		return writeOK(map[string]string{"QueueUrl": qURL})

	case "GetQueueAttributes":
		var req struct {
			QueueURL       string   `json:"QueueUrl"`
			AttributeNames []string `json:"AttributeNames"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		attrs, err := h.svc.GetQueueAttributes(ctx, qName, req.AttributeNames)
		if err != nil {
			return err
		}
		return writeOK(map[string]any{"Attributes": attrs})

	case "SetQueueAttributes":
		var req struct {
			QueueURL   string            `json:"QueueUrl"`
			Attributes map[string]string `json:"Attributes"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		if err := h.svc.SetQueueAttributes(ctx, qName, req.Attributes); err != nil {
			return err
		}
		return writeOK(struct{}{})

	case "ListQueues":
		var req struct {
			QueueNamePrefix string `json:"QueueNamePrefix"`
			MaxResults      int    `json:"MaxResults"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		urls, err := h.svc.ListQueues(ctx, req.QueueNamePrefix, req.MaxResults)
		if err != nil {
			return err
		}
		return writeOK(map[string]any{"QueueUrls": urls})

	case "ListDeadLetterSourceQueues":
		var req struct {
			QueueURL string `json:"QueueUrl"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		urls, err := h.svc.ListDeadLetterSourceQueues(ctx, qName)
		if err != nil {
			return err
		}
		return writeOK(map[string]any{"queueUrls": urls})

	case "TagQueue":
		var req struct {
			QueueURL string            `json:"QueueUrl"`
			Tags     map[string]string `json:"Tags"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		if err := h.svc.TagQueue(ctx, qName, req.Tags); err != nil {
			return err
		}
		return writeOK(struct{}{})

	case "UntagQueue":
		var req struct {
			QueueURL string   `json:"QueueUrl"`
			TagKeys  []string `json:"TagKeys"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		if err := h.svc.UntagQueue(ctx, qName, req.TagKeys); err != nil {
			return err
		}
		return writeOK(struct{}{})

	case "ListQueueTags":
		var req struct {
			QueueURL string `json:"QueueUrl"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		tags, err := h.svc.ListQueueTags(ctx, qName)
		if err != nil {
			return err
		}
		return writeOK(map[string]any{"Tags": tags})

	case "PurgeQueue":
		var req struct {
			QueueURL string `json:"QueueUrl"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		if err := h.svc.PurgeQueue(ctx, qName); err != nil {
			return err
		}
		return writeOK(struct{}{})

	case "SendMessage":
		var req struct {
			QueueURL               string                      `json:"QueueUrl"`
			MessageBody            string                      `json:"MessageBody"`
			DelaySeconds           *int                        `json:"DelaySeconds"`
			MessageAttributes      map[string]MessageAttribute `json:"MessageAttributes"`
			MessageGroupID         string                      `json:"MessageGroupId"`
			MessageDeduplicationID string                      `json:"MessageDeduplicationId"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		out, err := h.svc.SendMessage(ctx, SendMessageInput{
			QueueName:              qName,
			Body:                   req.MessageBody,
			DelaySeconds:           req.DelaySeconds,
			MessageAttributes:      req.MessageAttributes,
			MessageGroupID:         req.MessageGroupID,
			MessageDeduplicationID: req.MessageDeduplicationID,
		})
		if err != nil {
			return err
		}
		return writeOK(out)

	case "SendMessageBatch":
		var req struct {
			QueueURL string `json:"QueueUrl"`
			Entries  []struct {
				ID                     string                      `json:"Id"`
				MessageBody            string                      `json:"MessageBody"`
				DelaySeconds           *int                        `json:"DelaySeconds"`
				MessageAttributes      map[string]MessageAttribute `json:"MessageAttributes"`
				MessageGroupID         string                      `json:"MessageGroupId"`
				MessageDeduplicationID string                      `json:"MessageDeduplicationId"`
			} `json:"Entries"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		entries := make([]SendMessageBatchEntryInput, len(req.Entries))
		for i, e := range req.Entries {
			entries[i] = SendMessageBatchEntryInput{
				ID:                     e.ID,
				Body:                   e.MessageBody,
				DelaySeconds:           e.DelaySeconds,
				MessageAttributes:      e.MessageAttributes,
				MessageGroupID:         e.MessageGroupID,
				MessageDeduplicationID: e.MessageDeduplicationID,
			}
		}
		out, err := h.svc.SendMessageBatch(ctx, qName, entries)
		if err != nil {
			return err
		}
		return writeOK(out)

	case "ReceiveMessage":
		var req struct {
			QueueURL            string   `json:"QueueUrl"`
			MaxNumberOfMessages *int     `json:"MaxNumberOfMessages"`
			VisibilityTimeout   *int     `json:"VisibilityTimeout"`
			WaitTimeSeconds     *int     `json:"WaitTimeSeconds"`
			AttributeNames      []string `json:"AttributeNames"`
			MessageAttrNames    []string `json:"MessageAttributeNames"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		out, err := h.svc.ReceiveMessage(ctx, ReceiveMessageInput{
			QueueName:           qName,
			MaxNumberOfMessages: req.MaxNumberOfMessages,
			VisibilityTimeout:   req.VisibilityTimeout,
			WaitTimeSeconds:     req.WaitTimeSeconds,
			AttributeNames:      req.AttributeNames,
			MessageAttrNames:    req.MessageAttrNames,
		})
		if err != nil {
			return err
		}
		return writeOK(out)

	case "DeleteMessage":
		var req struct {
			QueueURL      string `json:"QueueUrl"`
			ReceiptHandle string `json:"ReceiptHandle"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		if err := h.svc.DeleteMessage(ctx, qName, req.ReceiptHandle); err != nil {
			return err
		}
		return writeOK(struct{}{})

	case "DeleteMessageBatch":
		var req struct {
			QueueURL string `json:"QueueUrl"`
			Entries  []struct {
				ID            string `json:"Id"`
				ReceiptHandle string `json:"ReceiptHandle"`
			} `json:"Entries"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		entries := make([]struct {
			ID            string
			ReceiptHandle string
		}, len(req.Entries))
		for i, e := range req.Entries {
			entries[i] = struct {
				ID            string
				ReceiptHandle string
			}{ID: e.ID, ReceiptHandle: e.ReceiptHandle}
		}
		okIDs, failed, err := h.svc.DeleteMessageBatch(ctx, qName, entries)
		if err != nil {
			return err
		}
		succ := make([]map[string]string, len(okIDs))
		for i, id := range okIDs {
			succ[i] = map[string]string{"Id": id}
		}
		return writeOK(map[string]any{"Successful": succ, "Failed": failed})

	case "ChangeMessageVisibility":
		var req struct {
			QueueURL          string `json:"QueueUrl"`
			ReceiptHandle     string `json:"ReceiptHandle"`
			VisibilityTimeout int    `json:"VisibilityTimeout"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		if err := h.svc.ChangeMessageVisibility(ctx, qName, req.ReceiptHandle, req.VisibilityTimeout); err != nil {
			return err
		}
		return writeOK(struct{}{})

	case "ChangeMessageVisibilityBatch":
		var req struct {
			QueueURL string `json:"QueueUrl"`
			Entries  []struct {
				ID                string `json:"Id"`
				ReceiptHandle     string `json:"ReceiptHandle"`
				VisibilityTimeout int    `json:"VisibilityTimeout"`
			} `json:"Entries"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return serializationErr()
		}
		qName := extractQueueNameFromURLOrName(req.QueueURL, "", r.URL.Path)
		entries := make([]struct {
			ID                string
			ReceiptHandle     string
			VisibilityTimeout int
		}, len(req.Entries))
		for i, e := range req.Entries {
			entries[i] = struct {
				ID                string
				ReceiptHandle     string
				VisibilityTimeout int
			}{ID: e.ID, ReceiptHandle: e.ReceiptHandle, VisibilityTimeout: e.VisibilityTimeout}
		}
		okIDs, failed, err := h.svc.ChangeMessageVisibilityBatch(ctx, qName, entries)
		if err != nil {
			return err
		}
		succ := make([]map[string]string, len(okIDs))
		for i, id := range okIDs {
			succ[i] = map[string]string{"Id": id}
		}
		return writeOK(map[string]any{"Successful": succ, "Failed": failed})

	default:
		return &errmap.DomainError{
			Kind:           errmap.KindInvalidArgument,
			HTTPStatus:     http.StatusBadRequest,
			Code:           "InvalidAction",
			QueryErrorCode: "InvalidAction;Sender",
			Message:        "Unsupported SQS JSON operation: " + op,
		}
	}
}

func serializationErr() error {
	return &errmap.DomainError{
		Kind:           errmap.KindInvalidArgument,
		HTTPStatus:     http.StatusBadRequest,
		Code:           "SerializationException",
		QueryErrorCode: "SerializationException;Sender",
		Message:        "Invalid JSON payload.",
	}
}
