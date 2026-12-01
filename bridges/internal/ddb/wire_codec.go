package ddb

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const maxRequestBodyBytes = 16 << 20 // 16 MiB

func decodeRequest(r *http.Request, cls protocol.Classification, dst any) error {
	if r.Body == nil {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "SerializationException",
			HTTPStatus: http.StatusBadRequest,
			Message:    "failed to read request body",
		}
	}
	if len(raw) > maxRequestBodyBytes {
		return &errmap.DomainError{
			Kind:       errmap.KindPayloadTooLarge,
			Code:       "ValidationException",
			HTTPStatus: http.StatusBadRequest,
			Message:    "request payload exceeds maximum size",
		}
	}
	if len(raw) == 0 {
		return nil
	}

	if cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR {
		if err := protocol.UnmarshalCBOR(protocol.CBORModeSmithyRPCv2, raw, dst); err != nil {
			return &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				Code:       "SerializationException",
				HTTPStatus: http.StatusBadRequest,
				Message:    "malformed CBOR request body",
			}
		}
		return nil
	}

	if err := json.Unmarshal(raw, dst); err != nil {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "SerializationException",
			HTTPStatus: http.StatusBadRequest,
			Message:    "malformed JSON request body",
		}
	}
	return nil
}

func writeResponse(w http.ResponseWriter, cls protocol.Classification, status int, v any) error {
	if cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR {
		if v == nil {
			v = map[string]any{}
		} else {
			v = toCBORWire(v)
		}
		return protocol.WriteCBORResponseWithOptions(w, protocol.CBORModeSmithyRPCv2, status, v, protocol.CBORResponseOptions{
			IncludeCRC32: true,
		})
	}
	return protocol.WriteAWSJSONResponse(w, status, v, protocol.AWSJSONResponseOptions{
		Version:      "1.0",
		IncludeCRC32: true,
	})
}
