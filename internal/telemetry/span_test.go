package telemetry_test

import (
	"context"
	"errors"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/rakib/device-service/internal/telemetry"
)

func TestStartEndSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	ok := func() (err error) {
		_, span := telemetry.StartSpan(context.Background(), "scope", "ok", attribute.String("k", "v"))
		defer telemetry.EndSpan(span, &err)
		return nil
	}
	failing := func() (err error) {
		_, span := telemetry.StartSpan(context.Background(), "scope", "failing")
		defer telemetry.EndSpan(span, &err)
		return errors.New("boom")
	}
	_ = ok()
	_ = failing()

	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("ended spans = %d, want 2", len(spans))
	}
	if spans[0].Name() != "ok" || spans[0].Status().Code != codes.Unset {
		t.Errorf("ok span: name=%s status=%v", spans[0].Name(), spans[0].Status())
	}
	if spans[1].Status().Code != codes.Error || spans[1].Status().Description != "boom" {
		t.Errorf("failing span status = %+v, want Error/boom", spans[1].Status())
	}
	if len(spans[1].Events()) == 0 {
		t.Error("failing span should record the error event")
	}
}
