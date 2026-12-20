package kinesis

import (
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

type cwMetricDatum struct {
	MetricName string  `json:"MetricName" cbor:"MetricName"`
	Value      float64 `json:"Value,omitempty" cbor:"Value,omitempty"`
	Unit       string  `json:"Unit,omitempty" cbor:"Unit,omitempty"`
}

type cwPutMetricDataRequest struct {
	Namespace  string          `json:"Namespace" cbor:"Namespace"`
	MetricData []cwMetricDatum `json:"MetricData" cbor:"MetricData"`
}

type cwPutMetricDataXMLResponse struct {
	XMLName          xml.Name                     `xml:"PutMetricDataResponse"`
	Xmlns            string                       `xml:"xmlns,attr"`
	ResponseMetadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
}

func (h *Handler) handleCloudWatchPutMetricData(w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	if cls.Protocol == protocol.ProtocolAWSQuery {
		if err := r.ParseForm(); err != nil {
			return &errmap.DomainError{
				Kind: errmap.KindInvalidArgument, Code: "InvalidParameterValue", HTTPStatus: http.StatusBadRequest,
				Message: "Invalid form body for CloudWatch PutMetricData.",
			}
		}
		ns := strings.TrimSpace(r.Form.Get("Namespace"))
		if ns == "" {
			return &errmap.DomainError{
				Kind: errmap.KindInvalidArgument, Code: "InvalidParameterValue", HTTPStatus: http.StatusBadRequest,
				Message: "Namespace is required.",
			}
		}
		count := 0
		for i := 1; i <= 1000; i++ {
			prefix := "MetricData.member." + strconv.Itoa(i) + "."
			name := strings.TrimSpace(r.Form.Get(prefix + "MetricName"))
			if name == "" {
				if i > 1 {
					break
				}
				continue
			}
			val, _ := strconv.ParseFloat(strings.TrimSpace(r.Form.Get(prefix+"Value")), 64)
			h.recordCloudWatchDatum(ns, name, val, "query")
			count++
		}
		if count == 0 && h.metrics != nil {
			h.metrics.CloudWatchMetrics.WithLabelValues("query").Inc()
		}
		return protocol.WriteAWSQueryXMLResponse(w, http.StatusOK, cwPutMetricDataXMLResponse{
			Xmlns:            "http://monitoring.amazonaws.com/doc/2010-08-01/",
			ResponseMetadata: protocol.AWSResponseMetadata{RequestID: uuid.NewString()},
		}, protocol.AWSQueryXMLOptions{})
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil {
		return &errmap.DomainError{Kind: errmap.KindInvalidArgument, Code: "SerializationException", HTTPStatus: http.StatusBadRequest, Message: "Failed reading request body."}
	}
	if len(body) > maxRequestBodyBytes {
		return &errmap.DomainError{Kind: errmap.KindPayloadTooLarge, Code: "RequestEntityTooLarge", HTTPStatus: http.StatusRequestEntityTooLarge, Message: "Request body too large."}
	}

	var req cwPutMetricDataRequest
	if len(body) > 0 {
		if cls.Protocol == protocol.ProtocolAWSCBOR11 || cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR {
			mode := protocol.CBORModeAWS11
			if cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR {
				mode = protocol.CBORModeSmithyRPCv2
			}
			if err := protocol.UnmarshalCBOR(mode, body, &req); err != nil {
				return &errmap.DomainError{Kind: errmap.KindInvalidArgument, Code: "SerializationException", HTTPStatus: http.StatusBadRequest, Message: "Malformed CBOR CloudWatch PutMetricData payload."}
			}
		} else {
			if err := json.Unmarshal(body, &req); err != nil {
				return &errmap.DomainError{Kind: errmap.KindInvalidArgument, Code: "SerializationException", HTTPStatus: http.StatusBadRequest, Message: "Malformed JSON CloudWatch PutMetricData payload."}
			}
		}
	}
	if strings.TrimSpace(req.Namespace) == "" {
		return &errmap.DomainError{Kind: errmap.KindInvalidArgument, Code: "InvalidParameterValue", HTTPStatus: http.StatusBadRequest, Message: "Namespace is required."}
	}
	for _, d := range req.MetricData {
		h.recordCloudWatchDatum(req.Namespace, d.MetricName, d.Value, "json")
	}
	if len(req.MetricData) == 0 && h.metrics != nil {
		h.metrics.CloudWatchMetrics.WithLabelValues("json").Inc()
	}

	if cls.Protocol == protocol.ProtocolAWSCBOR11 {
		return protocol.WriteCBORResponseWithOptions(w, protocol.CBORModeAWS11, http.StatusOK, map[string]any{}, protocol.CBORResponseOptions{})
	}
	ver := "1.0"
	if cls.Protocol == protocol.ProtocolAWSJSON11 {
		ver = "1.1"
	}
	return protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{}, protocol.AWSJSONResponseOptions{Version: ver})
}

func (h *Handler) recordCloudWatchDatum(namespace, metricName string, value float64, proto string) {
	if h.metrics == nil {
		return
	}
	h.metrics.CloudWatchMetrics.WithLabelValues(proto).Inc()
	if strings.EqualFold(metricName, "MillisBehindLatest") || strings.Contains(strings.ToLower(metricName), "millis") {
		h.metrics.KCLMillisBehind.WithLabelValues(namespace, metricName).Set(value)
	}
}
