package http

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/rakib/device-service/internal/domain"
)

// Error codes returned in errorBody.Code.
const (
	codeValidation      = "validation_failed"
	codeInvalidCursor   = "invalid_cursor"
	codeNotFound        = "not_found"
	codeDeviceInUse     = "device_in_use"
	codePayloadTooLarge = "payload_too_large"
	codeUnavailable     = "unavailable"
	codeInternal        = "internal_error"
)

// maxBodyBytes bounds request bodies.
const maxBodyBytes = 1 << 20

// errorResponse is the body of every error response.
type errorResponse struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	// Machine-readable error code.
	Code string `json:"code" example:"validation_failed" enums:"validation_failed,invalid_cursor,not_found,device_in_use,payload_too_large,unavailable,internal_error"`
	// Human-readable description.
	Message string `json:"message" example:"name: must not be empty"`
	// Offending field, for validation errors.
	Field string `json:"field,omitempty" example:"name"`
}

// httpError is an error with a fixed status and code, for failures detected
// by the transport itself.
type httpError struct {
	status  int
	code    string
	message string
}

func (e *httpError) Error() string { return e.message }

// readOnlyFields may appear in responses but never in request bodies.
var readOnlyFields = map[string]bool{"id": true, "created_at": true, "updated_at": true}

// writeError maps err onto a status code and error body:
// validation -> 400, not found -> 404, device in use -> 409, anything else ->
// 500 with a generic message (the cause is only logged).
func (s *Server) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var (
		he *httpError
		ve *domain.ValidationError
	)
	switch {
	case errors.As(err, &he):
		writeErrorBody(w, he.status, he.code, he.message, "")
	case errors.As(err, &ve):
		code := codeValidation
		if ve.Field == "cursor" {
			code = codeInvalidCursor
		}
		writeErrorBody(w, http.StatusBadRequest, code, ve.Error(), ve.Field)
	case errors.Is(err, domain.ErrValidation):
		writeErrorBody(w, http.StatusBadRequest, codeValidation, domain.ErrValidation.Error(), "")
	case errors.Is(err, domain.ErrNotFound):
		writeErrorBody(w, http.StatusNotFound, codeNotFound, domain.ErrNotFound.Error(), "")
	case errors.Is(err, domain.ErrDeviceInUse):
		writeErrorBody(w, http.StatusConflict, codeDeviceInUse, detail(err, domain.ErrDeviceInUse), "")
	default:
		if errors.Is(err, context.Canceled) && r.Context().Err() != nil {
			// The client went away; nobody reads this response.
			s.logger.DebugContext(r.Context(), "request cancelled by client", "request_id", RequestIDFrom(r.Context()))
		} else {
			s.logger.ErrorContext(r.Context(), "request failed",
				"err", err, "method", r.Method, "path", r.URL.Path, "request_id", RequestIDFrom(r.Context()))
		}
		writeErrorBody(w, http.StatusInternalServerError, codeInternal, "internal server error", "")
	}
}

// detail returns the message of the error that wraps sentinel directly (for
// example "device is in use: in-use devices cannot be deleted"), without the
// layers of context added above it.
func detail(err, sentinel error) string {
	for e := err; e != nil; e = errors.Unwrap(e) {
		if errors.Unwrap(e) == sentinel { //nolint:errorlint // identity check on the chain
			return e.Error()
		}
	}
	return sentinel.Error()
}

func writeErrorBody(w http.ResponseWriter, status int, code, message, field string) {
	writeJSON(w, status, errorResponse{Error: errorBody{Code: code, Message: message, Field: field}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// decodeJSON strictly decodes a single JSON object from the request body into
// dst: unknown or read-only fields, trailing data and oversized bodies are
// rejected with descriptive errors.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return bodyError(err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return bodyError(err)
		}
		return &domain.ValidationError{Reason: "request body must contain a single JSON object"}
	}
	return nil
}

func bodyError(err error) error {
	var (
		tooLarge  *http.MaxBytesError
		syntax    *json.SyntaxError
		typeError *json.UnmarshalTypeError
	)
	switch {
	case errors.As(err, &tooLarge):
		return &httpError{
			status:  http.StatusRequestEntityTooLarge,
			code:    codePayloadTooLarge,
			message: fmt.Sprintf("request body must not exceed %d bytes", tooLarge.Limit),
		}
	case errors.Is(err, io.EOF):
		return &domain.ValidationError{Reason: "request body is required"}
	case errors.As(err, &syntax), errors.Is(err, io.ErrUnexpectedEOF):
		return &domain.ValidationError{Reason: "request body is not valid JSON"}
	case errors.As(err, &typeError):
		if typeError.Field == "" {
			return &domain.ValidationError{Reason: "request body must be a JSON object"}
		}
		return &domain.ValidationError{Field: typeError.Field, Reason: "must be a JSON " + typeError.Type.Kind().String()}
	}
	// encoding/json reports unknown fields only through the message.
	if name, ok := strings.CutPrefix(err.Error(), "json: unknown field "); ok {
		name = strings.Trim(name, `"`)
		if readOnlyFields[name] {
			return &domain.ValidationError{Field: name, Reason: "is read-only and cannot be set"}
		}
		return &domain.ValidationError{Field: name, Reason: "is not a known field"}
	}
	return &domain.ValidationError{Reason: "request body is invalid"}
}
