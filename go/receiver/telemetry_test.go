package main

// The service's telemetry setup, as tests/services/test_telemetry.py checks Python's.

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
)

func TestEveryAttributeIsCutAt300Characters(t *testing.T) {
	c := newCapture(t)
	_, span := c.p.traces.Tracer("tests").Start(context.Background(), "long")
	span.SetAttributes(attribute.String("note", strings.Repeat("x", 1000)))
	span.End()
	spans := c.spans.GetSpans()
	if len(spans) != 1 || len(spans[0].Attributes[0].Value.AsString()) != 300 {
		t.Fatalf("spans %v", spans)
	}
}

func TestTheResourceNamesTheServiceAsThePythonServicesDo(t *testing.T) {
	c := newCapture(t)
	_, span := c.p.traces.Tracer("tests").Start(context.Background(), "any")
	span.End()
	resource := c.spans.GetSpans()[0].Resource
	want := map[attribute.Key]string{
		"service.name": "webhook-receiver", "service.namespace": "klaxon-patient", "deployment.environment.name": "local",
	}
	for key, value := range want {
		if got, ok := resource.Set().Value(key); !ok || got.AsString() != value {
			t.Errorf("%s: %q", key, got.AsString()) // Prometheus names the job klaxon-patient/webhook-receiver from them
		}
	}
}

func TestTelemetryIsSentOnlyWhenAnEndpointIsSetAndTheSDKIsOn(t *testing.T) {
	cases := []struct {
		endpoint, disabled string
		sent               bool
	}{
		{"", "", false},
		{"http://127.0.0.1:1", "", true}, // nothing is sent until a span ends: no connection here
		{"http://127.0.0.1:1", "TRUE", false},
		{"http://127.0.0.1:1", "false", true},
	}
	t.Setenv("TELEMETRY_USERNAME", service) // its own login (known gap 20)
	t.Setenv("TELEMETRY_PASSWORD", "webhook-receiver-otel-dev-only")
	for _, c := range cases {
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", c.endpoint)
		t.Setenv("OTEL_SDK_DISABLED", c.disabled)
		p, err := setupTelemetry(context.Background(), service)
		if err != nil {
			t.Fatal(err)
		}
		_, span := p.traces.Tracer("tests").Start(context.Background(), "any")
		if span.IsRecording() != c.sent {
			t.Errorf("%+v: recording %v", c, span.IsRecording())
		}
		finish, cancel := context.WithTimeout(context.Background(), time.Second)
		p.shutdown(finish) // nothing listens on port 1: an export that fails is the SDK's to report, not ours
		cancel()
	}
}

// Known gap 20: the collector takes telemetry only with a login, and keeps it only under the login's own name.

func TestTheTelemetryLoginNeedsBothSettingsAndIsTheServicesOwn(t *testing.T) {
	cases := []struct{ username, password, refusal string }{
		{"", "", "both needed"},
		{service, "", "both needed"},
		{"", "webhook-receiver-otel-dev-only", "both needed"},
		{"payments-api", "payments-api-otel-dev-only", `not "webhook-receiver"`},
	}
	for _, c := range cases {
		settings := map[string]string{"TELEMETRY_USERNAME": c.username, "TELEMETRY_PASSWORD": c.password}
		lookup := func(name string) (string, bool) {
			value, ok := settings[name]
			return value, ok
		}
		if login, err := telemetryLogin(lookup, service); err == nil || !strings.Contains(err.Error(), c.refusal) {
			t.Errorf("%+v: %v %v", c, login, err)
		}
	}
	settings := map[string]string{"TELEMETRY_USERNAME": service, "TELEMETRY_PASSWORD": "webhook-receiver-otel-dev-only"}
	lookup := func(name string) (string, bool) {
		value, ok := settings[name]
		return value, ok
	}
	login, err := telemetryLogin(lookup, service)
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("webhook-receiver:webhook-receiver-otel-dev-only"))
	if err != nil || len(login) != 1 || login["Authorization"] != want {
		t.Fatalf("%v %v", login, err)
	}
}

func TestTheReceiverSendsNoTelemetryWithAnotherServicesLogin(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
	t.Setenv("OTEL_SDK_DISABLED", "")
	t.Setenv("TELEMETRY_USERNAME", "payments-api")
	t.Setenv("TELEMETRY_PASSWORD", "payments-api-otel-dev-only")
	if p, err := setupTelemetry(context.Background(), service); err == nil || p != nil {
		t.Fatalf("set up with another service's login: %v", err) // the collector would drop all it sent
	}
}

func TestEveryExportCarriesTheReceiversOwnLogin(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]string{}
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[r.URL.Path] = r.Header.Get("Authorization")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
	t.Setenv("OTEL_SDK_DISABLED", "")
	t.Setenv("TELEMETRY_USERNAME", service)
	t.Setenv("TELEMETRY_PASSWORD", "webhook-receiver-otel-dev-only")
	p, err := setupTelemetry(context.Background(), service)
	if err != nil {
		t.Fatal(err)
	}
	_, span := p.traces.Tracer("tests").Start(context.Background(), "any")
	span.End()
	counter, err := p.metrics.Meter("tests").Int64Counter("klaxon.tests")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(context.Background(), 1)
	var record otellog.Record
	record.SetBody(attribute.StringValue("a line"))
	p.logs.Logger("tests").Emit(context.Background(), record)
	finish, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.shutdown(finish); err != nil { // sends what is buffered: a span, a metric, a log line
		t.Fatal(err)
	}
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("webhook-receiver:webhook-receiver-otel-dev-only"))
	mu.Lock()
	defer mu.Unlock()
	for _, path := range []string{"/v1/traces", "/v1/metrics", "/v1/logs"} {
		if seen[path] != want {
			t.Errorf("%s: %q", path, seen[path])
		}
	}
}
