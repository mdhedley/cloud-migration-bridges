package sqssns

import (
	"encoding/base64"
	"encoding/xml"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const (
	sqsXMLNS = "http://queue.amazonaws.com/doc/2012-11-05/"
	snsXMLNS = "http://sns.amazonaws.com/doc/2010-03-31/"
)

func parseQueryParams(r *http.Request) (url.Values, error) {
	vals := url.Values{}
	if r.URL != nil {
		for k, vs := range r.URL.Query() {
			vals[k] = append(vals[k], vs...)
		}
	}
	if r.Method == http.MethodPost && r.Body != nil {
		raw, err := io.ReadAll(io.LimitReader(r.Body, protocol.MaxQueryFormBytes+1))
		if err != nil {
			return nil, err
		}
		if int64(len(raw)) > protocol.MaxQueryFormBytes {
			return nil, protocol.ErrQueryFormTooLarge
		}
		if len(raw) > 0 {
			formVals, err := url.ParseQuery(string(raw))
			if err != nil {
				return nil, err
			}
			for k, vs := range formVals {
				vals[k] = vs
			}
		}
	}
	return vals, nil
}

func parseIndexedNames(vals url.Values, prefixes ...string) []string {
	type item struct {
		idx int
		val string
	}
	var items []item
	for k, vs := range vals {
		for _, pfx := range prefixes {
			if strings.HasPrefix(k, pfx) && len(vs) > 0 {
				numStr := strings.TrimPrefix(k, pfx)
				if n, err := strconv.Atoi(numStr); err == nil {
					items = append(items, item{idx: n, val: vs[0]})
				}
			}
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].idx < items[j].idx })
	out := make([]string, 0, len(items))
	for _, it := range items {
		out = append(out, it.val)
	}
	return out
}

func parseIndexedKV(vals url.Values, prefix, keyField, valField string) map[string]string {
	out := make(map[string]string)
	indices := collectSortedIndices(vals, prefix)
	for _, idx := range indices {
		base := prefix + idx + "."
		k := vals.Get(base + keyField)
		if k != "" {
			out[k] = vals.Get(base + valField)
		}
	}
	return out
}

func parseQueryMessageAttributes(vals url.Values, prefixes ...string) map[string]MessageAttribute {
	out := make(map[string]MessageAttribute)
	for _, pfx := range prefixes {
		for _, idx := range collectSortedIndices(vals, pfx) {
			base := pfx + idx + "."
			name := vals.Get(base + "Name")
			if name == "" {
				continue
			}
			dt := vals.Get(base + "Value.DataType")
			sv := vals.Get(base + "Value.StringValue")
			bvRaw := vals.Get(base + "Value.BinaryValue")
			var bv []byte
			if bvRaw != "" {
				if decoded, err := base64.StdEncoding.DecodeString(bvRaw); err == nil {
					bv = decoded
				}
			}
			out[name] = MessageAttribute{
				DataType:    dt,
				StringValue: sv,
				BinaryValue: bv,
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func collectSortedIndices(vals url.Values, prefix string) []string {
	seen := make(map[string]bool)
	for k := range vals {
		if strings.HasPrefix(k, prefix) {
			rest := strings.TrimPrefix(k, prefix)
			if dot := strings.IndexByte(rest, '.'); dot > 0 {
				seen[rest[:dot]] = true
			}
		}
	}
	indices := make([]string, 0, len(seen))
	for k := range seen {
		indices = append(indices, k)
	}
	sort.Slice(indices, func(i, j int) bool {
		ni, ei := strconv.Atoi(indices[i])
		nj, ej := strconv.Atoi(indices[j])
		if ei == nil && ej == nil {
			return ni < nj
		}
		return indices[i] < indices[j]
	})
	return indices
}

func writeXMLOK(w http.ResponseWriter, doc any) error {
	return protocol.WriteAWSQueryXMLResponse(w, http.StatusOK, doc, protocol.AWSQueryXMLOptions{
		RequestID: uuid.NewString(),
	})
}

func newMeta() protocol.AWSResponseMetadata {
	return protocol.AWSResponseMetadata{RequestID: uuid.NewString()}
}

// --- SQS Query/XML Handler (2012-11-05) ---

func (h *Router) handleSQSQuery(w http.ResponseWriter, r *http.Request, op string, vals url.Values) error {
	ctx := h.svc.withRequestEndpoint(r)
	qName := extractQueueNameFromURLOrName(vals.Get("QueueUrl"), vals.Get("QueueName"), r.URL.Path)

	switch op {
	case "CreateQueue":
		attrs := parseIndexedKV(vals, "Attribute.", "Name", "Value")
		tags := parseIndexedKV(vals, "Tag.", "Key", "Value")
		qURL, err := h.svc.CreateQueue(ctx, qName, attrs, tags)
		if err != nil {
			return sqsXMLErr(err)
		}
		type resp struct {
			XMLName  xml.Name                     `xml:"CreateQueueResponse"`
			Xmlns    string                       `xml:"xmlns,attr"`
			Result   struct{ QueueUrl string }    `xml:"CreateQueueResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: sqsXMLNS, Metadata: newMeta()}
		out.Result.QueueUrl = qURL
		return writeXMLOK(w, out)

	case "DeleteQueue":
		if err := h.svc.DeleteQueue(ctx, qName); err != nil {
			return sqsXMLErr(err)
		}
		return writeSQSEmptyXML(w, "DeleteQueueResponse")

	case "GetQueueUrl":
		qURL, err := h.svc.GetQueueURL(ctx, qName)
		if err != nil {
			return sqsXMLErr(err)
		}
		type resp struct {
			XMLName  xml.Name                     `xml:"GetQueueUrlResponse"`
			Xmlns    string                       `xml:"xmlns,attr"`
			Result   struct{ QueueUrl string }    `xml:"GetQueueUrlResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: sqsXMLNS, Metadata: newMeta()}
		out.Result.QueueUrl = qURL
		return writeXMLOK(w, out)

	case "GetQueueAttributes":
		names := parseIndexedNames(vals, "AttributeName.")
		attrs, err := h.svc.GetQueueAttributes(ctx, qName, names)
		if err != nil {
			return sqsXMLErr(err)
		}
		type kv struct {
			Name  string `xml:"Name"`
			Value string `xml:"Value"`
		}
		type resp struct {
			XMLName xml.Name `xml:"GetQueueAttributesResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				Attributes []kv `xml:"Attribute"`
			} `xml:"GetQueueAttributesResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: sqsXMLNS, Metadata: newMeta()}
		keys := make([]string, 0, len(attrs))
		for k := range attrs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			out.Result.Attributes = append(out.Result.Attributes, kv{Name: k, Value: attrs[k]})
		}
		return writeXMLOK(w, out)

	case "SetQueueAttributes":
		attrs := parseIndexedKV(vals, "Attribute.", "Name", "Value")
		if err := h.svc.SetQueueAttributes(ctx, qName, attrs); err != nil {
			return sqsXMLErr(err)
		}
		return writeSQSEmptyXML(w, "SetQueueAttributesResponse")

	case "ListQueues":
		maxRes, _ := strconv.Atoi(vals.Get("MaxResults"))
		urls, err := h.svc.ListQueues(ctx, vals.Get("QueueNamePrefix"), maxRes)
		if err != nil {
			return sqsXMLErr(err)
		}
		type resp struct {
			XMLName xml.Name `xml:"ListQueuesResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				QueueUrls []string `xml:"QueueUrl"`
			} `xml:"ListQueuesResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: sqsXMLNS, Metadata: newMeta()}
		out.Result.QueueUrls = urls
		return writeXMLOK(w, out)

	case "ListDeadLetterSourceQueues":
		urls, err := h.svc.ListDeadLetterSourceQueues(ctx, qName)
		if err != nil {
			return sqsXMLErr(err)
		}
		type resp struct {
			XMLName xml.Name `xml:"ListDeadLetterSourceQueuesResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				QueueUrls []string `xml:"QueueUrl"`
			} `xml:"ListDeadLetterSourceQueuesResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: sqsXMLNS, Metadata: newMeta()}
		out.Result.QueueUrls = urls
		return writeXMLOK(w, out)

	case "TagQueue":
		tags := parseIndexedKV(vals, "Tag.", "Key", "Value")
		if err := h.svc.TagQueue(ctx, qName, tags); err != nil {
			return sqsXMLErr(err)
		}
		return writeSQSEmptyXML(w, "TagQueueResponse")

	case "UntagQueue":
		keys := parseIndexedNames(vals, "TagKey.")
		if err := h.svc.UntagQueue(ctx, qName, keys); err != nil {
			return sqsXMLErr(err)
		}
		return writeSQSEmptyXML(w, "UntagQueueResponse")

	case "ListQueueTags":
		tags, err := h.svc.ListQueueTags(ctx, qName)
		if err != nil {
			return sqsXMLErr(err)
		}
		type kv struct {
			Key   string `xml:"Key"`
			Value string `xml:"Value"`
		}
		type resp struct {
			XMLName xml.Name `xml:"ListQueueTagsResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				Tags []kv `xml:"Tag"`
			} `xml:"ListQueueTagsResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: sqsXMLNS, Metadata: newMeta()}
		for k, v := range tags {
			out.Result.Tags = append(out.Result.Tags, kv{Key: k, Value: v})
		}
		return writeXMLOK(w, out)

	case "PurgeQueue":
		if err := h.svc.PurgeQueue(ctx, qName); err != nil {
			return sqsXMLErr(err)
		}
		return writeSQSEmptyXML(w, "PurgeQueueResponse")

	case "SendMessage":
		var delayPtr *int
		if rawD := vals.Get("DelaySeconds"); rawD != "" {
			d, err := strconv.Atoi(rawD)
			if err != nil {
				return invalidParamErr("Invalid DelaySeconds.")
			}
			delayPtr = &d
		}
		attrs := parseQueryMessageAttributes(vals, "MessageAttribute.", "MessageAttributes.entry.")
		out, err := h.svc.SendMessage(ctx, SendMessageInput{
			QueueName:              qName,
			Body:                   vals.Get("MessageBody"),
			DelaySeconds:           delayPtr,
			MessageAttributes:      attrs,
			MessageGroupID:         vals.Get("MessageGroupId"),
			MessageDeduplicationID: vals.Get("MessageDeduplicationId"),
		})
		if err != nil {
			return sqsXMLErr(err)
		}
		type resp struct {
			XMLName xml.Name `xml:"SendMessageResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				MD5OfMessageBody       string `xml:"MD5OfMessageBody"`
				MD5OfMessageAttributes string `xml:"MD5OfMessageAttributes,omitempty"`
				MessageId              string `xml:"MessageId"`
				SequenceNumber         string `xml:"SequenceNumber,omitempty"`
			} `xml:"SendMessageResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		rXML := resp{Xmlns: sqsXMLNS, Metadata: newMeta()}
		rXML.Result.MD5OfMessageBody = out.MD5OfMessageBody
		rXML.Result.MD5OfMessageAttributes = out.MD5OfMessageAttributes
		rXML.Result.MessageId = out.MessageID
		rXML.Result.SequenceNumber = out.SequenceNumber
		return writeXMLOK(w, rXML)

	case "SendMessageBatch":
		indices := collectSortedIndices(vals, "SendMessageBatchRequestEntry.")
		entries := make([]SendMessageBatchEntryInput, 0, len(indices))
		for _, idx := range indices {
			base := "SendMessageBatchRequestEntry." + idx + "."
			var delayPtr *int
			if rawD := vals.Get(base + "DelaySeconds"); rawD != "" {
				d, err := strconv.Atoi(rawD)
				if err != nil {
					return invalidParamErr("Invalid DelaySeconds.")
				}
				delayPtr = &d
			}
			attrVals := url.Values{}
			attrPrefix := base + "MessageAttribute."
			for k, vs := range vals {
				if strings.HasPrefix(k, attrPrefix) {
					attrVals["MessageAttribute."+strings.TrimPrefix(k, attrPrefix)] = vs
				}
			}
			entries = append(entries, SendMessageBatchEntryInput{
				ID:                     vals.Get(base + "Id"),
				Body:                   vals.Get(base + "MessageBody"),
				DelaySeconds:           delayPtr,
				MessageAttributes:      parseQueryMessageAttributes(attrVals, "MessageAttribute."),
				MessageGroupID:         vals.Get(base + "MessageGroupId"),
				MessageDeduplicationID: vals.Get(base + "MessageDeduplicationId"),
			})
		}
		out, err := h.svc.SendMessageBatch(ctx, qName, entries)
		if err != nil {
			return sqsXMLErr(err)
		}
		type okEntry struct {
			Id                     string `xml:"Id"`
			MessageId              string `xml:"MessageId"`
			MD5OfMessageBody       string `xml:"MD5OfMessageBody"`
			MD5OfMessageAttributes string `xml:"MD5OfMessageAttributes,omitempty"`
			SequenceNumber         string `xml:"SequenceNumber,omitempty"`
		}
		type failEntry struct {
			Id          string `xml:"Id"`
			SenderFault bool   `xml:"SenderFault"`
			Code        string `xml:"Code"`
			Message     string `xml:"Message"`
		}
		type resp struct {
			XMLName xml.Name `xml:"SendMessageBatchResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				Successful []okEntry   `xml:"SendMessageBatchResultEntry"`
				Failed     []failEntry `xml:"BatchResultErrorEntry"`
			} `xml:"SendMessageBatchResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		rXML := resp{Xmlns: sqsXMLNS, Metadata: newMeta()}
		for _, s := range out.Successful {
			rXML.Result.Successful = append(rXML.Result.Successful, okEntry{
				Id:                     s.ID,
				MessageId:              s.MessageID,
				MD5OfMessageBody:       s.MD5OfMessageBody,
				MD5OfMessageAttributes: s.MD5OfMessageAttributes,
				SequenceNumber:         s.SequenceNumber,
			})
		}
		for _, f := range out.Failed {
			rXML.Result.Failed = append(rXML.Result.Failed, failEntry{
				Id:          f.ID,
				SenderFault: f.SenderFault,
				Code:        f.Code,
				Message:     f.Message,
			})
		}
		return writeXMLOK(w, rXML)

	case "ReceiveMessage":
		var maxPtr, visPtr, waitPtr *int
		if raw := vals.Get("MaxNumberOfMessages"); raw != "" {
			v, err := strconv.Atoi(raw)
			if err != nil {
				return invalidParamErr("Invalid MaxNumberOfMessages.")
			}
			maxPtr = &v
		}
		if raw := vals.Get("VisibilityTimeout"); raw != "" {
			v, err := strconv.Atoi(raw)
			if err != nil {
				return invalidParamErr("Invalid VisibilityTimeout.")
			}
			visPtr = &v
		}
		if raw := vals.Get("WaitTimeSeconds"); raw != "" {
			v, err := strconv.Atoi(raw)
			if err != nil {
				return invalidParamErr("Invalid WaitTimeSeconds.")
			}
			waitPtr = &v
		}
		attrNames := parseIndexedNames(vals, "AttributeName.")
		msgAttrNames := parseIndexedNames(vals, "MessageAttributeName.")
		out, err := h.svc.ReceiveMessage(ctx, ReceiveMessageInput{
			QueueName:           qName,
			MaxNumberOfMessages: maxPtr,
			VisibilityTimeout:   visPtr,
			WaitTimeSeconds:     waitPtr,
			AttributeNames:      attrNames,
			MessageAttrNames:    msgAttrNames,
		})
		if err != nil {
			return sqsXMLErr(err)
		}
		type xmlAttr struct {
			Name  string `xml:"Name"`
			Value string `xml:"Value"`
		}
		type xmlMsgAttrVal struct {
			DataType    string `xml:"DataType"`
			StringValue string `xml:"StringValue,omitempty"`
			BinaryValue string `xml:"BinaryValue,omitempty"`
		}
		type xmlMsgAttr struct {
			Name  string        `xml:"Name"`
			Value xmlMsgAttrVal `xml:"Value"`
		}
		type xmlMsg struct {
			MessageId              string       `xml:"MessageId"`
			ReceiptHandle          string       `xml:"ReceiptHandle"`
			MD5OfBody              string       `xml:"MD5OfBody"`
			Body                   string       `xml:"Body"`
			Attributes             []xmlAttr    `xml:"Attribute,omitempty"`
			MD5OfMessageAttributes string       `xml:"MD5OfMessageAttributes,omitempty"`
			MessageAttributes      []xmlMsgAttr `xml:"MessageAttribute,omitempty"`
		}
		type resp struct {
			XMLName xml.Name `xml:"ReceiveMessageResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				Messages []xmlMsg `xml:"Message"`
			} `xml:"ReceiveMessageResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		rXML := resp{Xmlns: sqsXMLNS, Metadata: newMeta()}
		for _, m := range out.Messages {
			xm := xmlMsg{
				MessageId:              m.MessageID,
				ReceiptHandle:          m.ReceiptHandle,
				MD5OfBody:              m.MD5OfBody,
				Body:                   m.Body,
				MD5OfMessageAttributes: m.MD5OfMessageAttributes,
			}
			for k, v := range m.Attributes {
				xm.Attributes = append(xm.Attributes, xmlAttr{Name: k, Value: v})
			}
			sort.Slice(xm.Attributes, func(i, j int) bool { return xm.Attributes[i].Name < xm.Attributes[j].Name })
			for k, v := range m.MessageAttributes {
				val := xmlMsgAttrVal{DataType: v.DataType, StringValue: v.StringValue}
				if len(v.BinaryValue) > 0 {
					val.BinaryValue = base64.StdEncoding.EncodeToString(v.BinaryValue)
				}
				xm.MessageAttributes = append(xm.MessageAttributes, xmlMsgAttr{Name: k, Value: val})
			}
			sort.Slice(xm.MessageAttributes, func(i, j int) bool { return xm.MessageAttributes[i].Name < xm.MessageAttributes[j].Name })
			rXML.Result.Messages = append(rXML.Result.Messages, xm)
		}
		return writeXMLOK(w, rXML)

	case "DeleteMessage":
		if err := h.svc.DeleteMessage(ctx, qName, vals.Get("ReceiptHandle")); err != nil {
			return sqsXMLErr(err)
		}
		return writeSQSEmptyXML(w, "DeleteMessageResponse")

	case "DeleteMessageBatch":
		indices := collectSortedIndices(vals, "DeleteMessageBatchRequestEntry.")
		entries := make([]struct {
			ID            string
			ReceiptHandle string
		}, 0, len(indices))
		for _, idx := range indices {
			base := "DeleteMessageBatchRequestEntry." + idx + "."
			entries = append(entries, struct {
				ID            string
				ReceiptHandle string
			}{
				ID:            vals.Get(base + "Id"),
				ReceiptHandle: vals.Get(base + "ReceiptHandle"),
			})
		}
		okIDs, failed, err := h.svc.DeleteMessageBatch(ctx, qName, entries)
		if err != nil {
			return sqsXMLErr(err)
		}
		type okEntry struct {
			Id string `xml:"Id"`
		}
		type failEntry struct {
			Id          string `xml:"Id"`
			SenderFault bool   `xml:"SenderFault"`
			Code        string `xml:"Code"`
			Message     string `xml:"Message"`
		}
		type resp struct {
			XMLName xml.Name `xml:"DeleteMessageBatchResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				Successful []okEntry   `xml:"DeleteMessageBatchResultEntry"`
				Failed     []failEntry `xml:"BatchResultErrorEntry"`
			} `xml:"DeleteMessageBatchResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		rXML := resp{Xmlns: sqsXMLNS, Metadata: newMeta()}
		for _, id := range okIDs {
			rXML.Result.Successful = append(rXML.Result.Successful, okEntry{Id: id})
		}
		for _, f := range failed {
			rXML.Result.Failed = append(rXML.Result.Failed, failEntry{Id: f.ID, SenderFault: f.SenderFault, Code: f.Code, Message: f.Message})
		}
		return writeXMLOK(w, rXML)

	case "ChangeMessageVisibility":
		vis, err := strconv.Atoi(vals.Get("VisibilityTimeout"))
		if err != nil {
			return invalidParamErr("Invalid VisibilityTimeout.")
		}
		if err := h.svc.ChangeMessageVisibility(ctx, qName, vals.Get("ReceiptHandle"), vis); err != nil {
			return sqsXMLErr(err)
		}
		return writeSQSEmptyXML(w, "ChangeMessageVisibilityResponse")

	case "ChangeMessageVisibilityBatch":
		indices := collectSortedIndices(vals, "ChangeMessageVisibilityBatchRequestEntry.")
		entries := make([]struct {
			ID                string
			ReceiptHandle     string
			VisibilityTimeout int
		}, 0, len(indices))
		for _, idx := range indices {
			base := "ChangeMessageVisibilityBatchRequestEntry." + idx + "."
			vis, err := strconv.Atoi(vals.Get(base + "VisibilityTimeout"))
			if err != nil {
				return invalidParamErr("Invalid VisibilityTimeout.")
			}
			entries = append(entries, struct {
				ID                string
				ReceiptHandle     string
				VisibilityTimeout int
			}{
				ID:                vals.Get(base + "Id"),
				ReceiptHandle:     vals.Get(base + "ReceiptHandle"),
				VisibilityTimeout: vis,
			})
		}
		okIDs, failed, err := h.svc.ChangeMessageVisibilityBatch(ctx, qName, entries)
		if err != nil {
			return sqsXMLErr(err)
		}
		type okEntry struct {
			Id string `xml:"Id"`
		}
		type failEntry struct {
			Id          string `xml:"Id"`
			SenderFault bool   `xml:"SenderFault"`
			Code        string `xml:"Code"`
			Message     string `xml:"Message"`
		}
		type resp struct {
			XMLName xml.Name `xml:"ChangeMessageVisibilityBatchResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				Successful []okEntry   `xml:"ChangeMessageVisibilityBatchResultEntry"`
				Failed     []failEntry `xml:"BatchResultErrorEntry"`
			} `xml:"ChangeMessageVisibilityBatchResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		rXML := resp{Xmlns: sqsXMLNS, Metadata: newMeta()}
		for _, id := range okIDs {
			rXML.Result.Successful = append(rXML.Result.Successful, okEntry{Id: id})
		}
		for _, f := range failed {
			rXML.Result.Failed = append(rXML.Result.Failed, failEntry{Id: f.ID, SenderFault: f.SenderFault, Code: f.Code, Message: f.Message})
		}
		return writeXMLOK(w, rXML)

	default:
		return invalidParamErr("Unsupported SQS Query operation: " + op)
	}
}

func writeSQSEmptyXML(w http.ResponseWriter, rootName string) error {
	type resp struct {
		XMLName  xml.Name
		Xmlns    string                       `xml:"xmlns,attr"`
		Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
	}
	return writeXMLOK(w, resp{
		XMLName:  xml.Name{Local: rootName},
		Xmlns:    sqsXMLNS,
		Metadata: newMeta(),
	})
}

func sqsXMLErr(err error) error {
	de := errmap.FromError(err)
	if de.Code == "QueueDoesNotExist" {
		cp := *de
		cp.Code = "AWS.SimpleQueueService.NonExistentQueue"
		cp.HTTPStatus = http.StatusBadRequest
		return &cp
	}
	return err
}

// --- SNS Query/XML Handler (2010-03-31) ---

func (h *Router) handleSNSQuery(w http.ResponseWriter, r *http.Request, op string, vals url.Values) error {
	ctx := r.Context()

	switch op {
	case "CreateTopic":
		name := vals.Get("Name")
		if name == "" {
			return snsInvalidParamErr("Name is required.")
		}
		attrs := parseIndexedKV(vals, "Attributes.entry.", "key", "value")
		tags := parseIndexedKV(vals, "Tags.member.", "Key", "Value")
		seed := TopicSeed{
			Name: name,
			Fifo: strings.HasSuffix(name, ".fifo") || strings.EqualFold(attrs["FifoTopic"], "true"),
		}
		meta, err := h.svc.CreateTopic(ctx, seed, tags)
		if err != nil {
			return err
		}
		type resp struct {
			XMLName  xml.Name                     `xml:"CreateTopicResponse"`
			Xmlns    string                       `xml:"xmlns,attr"`
			Result   struct{ TopicArn string }    `xml:"CreateTopicResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: snsXMLNS, Metadata: newMeta()}
		out.Result.TopicArn = h.svc.topicARN(meta.Name)
		return writeXMLOK(w, out)

	case "DeleteTopic":
		tName := extractTopicNameFromARN(vals.Get("TopicArn"))
		if err := h.svc.DeleteTopic(ctx, tName); err != nil {
			return err
		}
		return writeSNSEmptyXML(w, "DeleteTopicResponse")

	case "ListTopics":
		topics, err := h.svc.ListTopics(ctx)
		if err != nil {
			return err
		}
		type member struct {
			TopicArn string `xml:"TopicArn"`
		}
		type resp struct {
			XMLName xml.Name `xml:"ListTopicsResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				Topics struct {
					Members []member `xml:"member"`
				} `xml:"Topics"`
			} `xml:"ListTopicsResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: snsXMLNS, Metadata: newMeta()}
		for _, t := range topics {
			out.Result.Topics.Members = append(out.Result.Topics.Members, member{TopicArn: h.svc.topicARN(t.Name)})
		}
		return writeXMLOK(w, out)

	case "GetTopicAttributes":
		tName := extractTopicNameFromARN(vals.Get("TopicArn"))
		meta, err := h.svc.GetTopicAttributes(ctx, tName)
		if err != nil {
			return err
		}
		attrs := map[string]string{
			"TopicArn":    h.svc.topicARN(meta.Name),
			"DisplayName": meta.DisplayName,
			"Owner":       h.svc.cfg.AWSAccountID,
			"FifoTopic":   strconv.FormatBool(meta.Fifo),
		}
		return writeSNSAttrMap(w, "GetTopicAttributesResponse", "GetTopicAttributesResult", attrs)

	case "SetTopicAttributes":
		tName := extractTopicNameFromARN(vals.Get("TopicArn"))
		if err := h.svc.SetTopicAttributes(ctx, tName, vals.Get("AttributeName"), vals.Get("AttributeValue")); err != nil {
			return err
		}
		return writeSNSEmptyXML(w, "SetTopicAttributesResponse")

	case "Subscribe":
		tName := extractTopicNameFromARN(vals.Get("TopicArn"))
		attrs := parseIndexedKV(vals, "Attributes.entry.", "key", "value")
		sub, err := h.svc.Subscribe(ctx, tName, vals.Get("Protocol"), vals.Get("Endpoint"), attrs)
		if err != nil {
			return err
		}
		type resp struct {
			XMLName  xml.Name                         `xml:"SubscribeResponse"`
			Xmlns    string                           `xml:"xmlns,attr"`
			Result   struct{ SubscriptionArn string } `xml:"SubscribeResult"`
			Metadata protocol.AWSResponseMetadata     `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: snsXMLNS, Metadata: newMeta()}
		out.Result.SubscriptionArn = sub.ARN
		return writeXMLOK(w, out)

	case "ConfirmSubscription":
		tName := extractTopicNameFromARN(vals.Get("TopicArn"))
		sub, err := h.svc.ConfirmSubscription(ctx, tName, vals.Get("Token"))
		if err != nil {
			return err
		}
		type resp struct {
			XMLName  xml.Name                         `xml:"ConfirmSubscriptionResponse"`
			Xmlns    string                           `xml:"xmlns,attr"`
			Result   struct{ SubscriptionArn string } `xml:"ConfirmSubscriptionResult"`
			Metadata protocol.AWSResponseMetadata     `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: snsXMLNS, Metadata: newMeta()}
		out.Result.SubscriptionArn = sub.ARN
		return writeXMLOK(w, out)

	case "Unsubscribe":
		if err := h.svc.Unsubscribe(ctx, vals.Get("SubscriptionArn")); err != nil {
			return err
		}
		return writeSNSEmptyXML(w, "UnsubscribeResponse")

	case "ListSubscriptions", "ListSubscriptionsByTopic":
		tName := extractTopicNameFromARN(vals.Get("TopicArn"))
		subs, err := h.svc.ListSubscriptions(ctx, tName)
		if err != nil {
			return err
		}
		type member struct {
			TopicArn        string `xml:"TopicArn"`
			Protocol        string `xml:"Protocol"`
			SubscriptionArn string `xml:"SubscriptionArn"`
			Owner           string `xml:"Owner"`
			Endpoint        string `xml:"Endpoint"`
		}
		type subList struct {
			Members []member `xml:"member"`
		}
		members := make([]member, 0, len(subs))
		for _, s := range subs {
			members = append(members, member{
				TopicArn:        h.svc.topicARN(s.TopicName),
				Protocol:        s.Protocol,
				SubscriptionArn: s.ARN,
				Owner:           h.svc.cfg.AWSAccountID,
				Endpoint:        s.Endpoint,
			})
		}
		if op == "ListSubscriptionsByTopic" {
			type resp struct {
				XMLName xml.Name `xml:"ListSubscriptionsByTopicResponse"`
				Xmlns   string   `xml:"xmlns,attr"`
				Result  struct {
					Subscriptions subList `xml:"Subscriptions"`
				} `xml:"ListSubscriptionsByTopicResult"`
				Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
			}
			out := resp{Xmlns: snsXMLNS, Metadata: newMeta()}
			out.Result.Subscriptions.Members = members
			return writeXMLOK(w, out)
		}
		type resp struct {
			XMLName xml.Name `xml:"ListSubscriptionsResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				Subscriptions subList `xml:"Subscriptions"`
			} `xml:"ListSubscriptionsResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: snsXMLNS, Metadata: newMeta()}
		out.Result.Subscriptions.Members = members
		return writeXMLOK(w, out)

	case "GetSubscriptionAttributes":
		subARN := vals.Get("SubscriptionArn")
		sub, err := h.svc.GetSubscriptionAttributes(ctx, subARN)
		if err != nil {
			return err
		}
		attrs := map[string]string{
			"SubscriptionArn":    sub.ARN,
			"TopicArn":           h.svc.topicARN(sub.TopicName),
			"Protocol":           sub.Protocol,
			"Endpoint":           sub.Endpoint,
			"Owner":              h.svc.cfg.AWSAccountID,
			"RawMessageDelivery": strconv.FormatBool(sub.RawMessageDelivery),
		}
		if sub.FilterPolicyJSON != "" {
			attrs["FilterPolicy"] = sub.FilterPolicyJSON
		}
		if sub.FilterPolicyScope != "" {
			attrs["FilterPolicyScope"] = sub.FilterPolicyScope
		}
		return writeSNSAttrMap(w, "GetSubscriptionAttributesResponse", "GetSubscriptionAttributesResult", attrs)

	case "SetSubscriptionAttributes":
		if err := h.svc.SetSubscriptionAttributes(ctx, vals.Get("SubscriptionArn"), vals.Get("AttributeName"), vals.Get("AttributeValue")); err != nil {
			return err
		}
		return writeSNSEmptyXML(w, "SetSubscriptionAttributesResponse")

	case "TagResource":
		tags := parseIndexedKV(vals, "Tags.member.", "Key", "Value")
		if err := h.svc.TagResource(ctx, vals.Get("ResourceArn"), tags); err != nil {
			return err
		}
		return writeSNSEmptyXML(w, "TagResourceResponse")

	case "UntagResource":
		keys := parseIndexedNames(vals, "TagKeys.member.")
		if err := h.svc.UntagResource(ctx, vals.Get("ResourceArn"), keys); err != nil {
			return err
		}
		return writeSNSEmptyXML(w, "UntagResourceResponse")

	case "ListTagsForResource":
		tags, err := h.svc.ListTagsForResource(ctx, vals.Get("ResourceArn"))
		if err != nil {
			return err
		}
		type member struct {
			Key   string `xml:"Key"`
			Value string `xml:"Value"`
		}
		type resp struct {
			XMLName xml.Name `xml:"ListTagsForResourceResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				Tags struct {
					Members []member `xml:"member"`
				} `xml:"Tags"`
			} `xml:"ListTagsForResourceResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: snsXMLNS, Metadata: newMeta()}
		for k, v := range tags {
			out.Result.Tags.Members = append(out.Result.Tags.Members, member{Key: k, Value: v})
		}
		return writeXMLOK(w, out)

	case "Publish", "PublishSMSOrMobilePush":
		attrs := parseQueryMessageAttributes(vals, "MessageAttributes.entry.", "MessageAttribute.")
		msgID, err := h.svc.Publish(ctx, PublishInput{
			TopicARN:          vals.Get("TopicArn"),
			TargetARN:         vals.Get("TargetArn"),
			PhoneNumber:       vals.Get("PhoneNumber"),
			Subject:           vals.Get("Subject"),
			Message:           vals.Get("Message"),
			MessageAttributes: attrs,
			MessageGroupID:    vals.Get("MessageGroupId"),
			MessageDedupID:    vals.Get("MessageDeduplicationId"),
		})
		if err != nil {
			return err
		}
		type resp struct {
			XMLName  xml.Name                     `xml:"PublishResponse"`
			Xmlns    string                       `xml:"xmlns,attr"`
			Result   struct{ MessageId string }   `xml:"PublishResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		out := resp{Xmlns: snsXMLNS, Metadata: newMeta()}
		out.Result.MessageId = msgID
		return writeXMLOK(w, out)

	case "PublishBatch":
		indices := collectSortedIndices(vals, "PublishBatchRequestEntries.member.")
		entries := make([]PublishBatchEntryInput, 0, len(indices))
		for _, idx := range indices {
			base := "PublishBatchRequestEntries.member." + idx + "."
			attrVals := url.Values{}
			attrPrefix := base + "MessageAttributes.entry."
			for k, vs := range vals {
				if strings.HasPrefix(k, attrPrefix) {
					attrVals["MessageAttributes.entry."+strings.TrimPrefix(k, attrPrefix)] = vs
				}
			}
			entries = append(entries, PublishBatchEntryInput{
				ID:                vals.Get(base + "Id"),
				Subject:           vals.Get(base + "Subject"),
				Message:           vals.Get(base + "Message"),
				MessageAttributes: parseQueryMessageAttributes(attrVals, "MessageAttributes.entry."),
				MessageGroupID:    vals.Get(base + "MessageGroupId"),
				MessageDedupID:    vals.Get(base + "MessageDeduplicationId"),
			})
		}
		out, err := h.svc.PublishBatch(ctx, vals.Get("TopicArn"), entries)
		if err != nil {
			return err
		}
		type okMember struct {
			Id        string `xml:"Id"`
			MessageId string `xml:"MessageId"`
		}
		type failMember struct {
			Id          string `xml:"Id"`
			Code        string `xml:"Code"`
			Message     string `xml:"Message"`
			SenderFault bool   `xml:"SenderFault"`
		}
		type resp struct {
			XMLName xml.Name `xml:"PublishBatchResponse"`
			Xmlns   string   `xml:"xmlns,attr"`
			Result  struct {
				Successful struct {
					Members []okMember `xml:"member"`
				} `xml:"Successful"`
				Failed struct {
					Members []failMember `xml:"member"`
				} `xml:"Failed"`
			} `xml:"PublishBatchResult"`
			Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
		}
		rXML := resp{Xmlns: snsXMLNS, Metadata: newMeta()}
		for _, s := range out.Successful {
			rXML.Result.Successful.Members = append(rXML.Result.Successful.Members, okMember{Id: s.ID, MessageId: s.MessageID})
		}
		for _, f := range out.Failed {
			rXML.Result.Failed.Members = append(rXML.Result.Failed.Members, failMember{Id: f.ID, Code: f.Code, Message: f.Message, SenderFault: f.SenderFault})
		}
		return writeXMLOK(w, rXML)

	default:
		return snsInvalidParamErr("Unsupported SNS operation: " + op)
	}
}

func writeSNSEmptyXML(w http.ResponseWriter, rootName string) error {
	type resp struct {
		XMLName  xml.Name
		Xmlns    string                       `xml:"xmlns,attr"`
		Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
	}
	return writeXMLOK(w, resp{
		XMLName:  xml.Name{Local: rootName},
		Xmlns:    snsXMLNS,
		Metadata: newMeta(),
	})
}

func writeSNSAttrMap(w http.ResponseWriter, rootName, resultName string, attrs map[string]string) error {
	type entry struct {
		Key   string `xml:"key"`
		Value string `xml:"value"`
	}
	type result struct {
		XMLName    xml.Name
		Attributes struct {
			Entries []entry `xml:"entry"`
		} `xml:"Attributes"`
	}
	type resp struct {
		XMLName  xml.Name
		Xmlns    string `xml:"xmlns,attr"`
		Result   result
		Metadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
	}
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := resp{
		XMLName:  xml.Name{Local: rootName},
		Xmlns:    snsXMLNS,
		Result:   result{XMLName: xml.Name{Local: resultName}},
		Metadata: newMeta(),
	}
	for _, k := range keys {
		out.Result.Attributes.Entries = append(out.Result.Attributes.Entries, entry{Key: k, Value: attrs[k]})
	}
	return writeXMLOK(w, out)
}
