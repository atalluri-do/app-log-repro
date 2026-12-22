package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHealthzAndStatusAreSilent(t *testing.T) {
	var buf bytes.Buffer
	app := &loggerApp{
		role:              "comp-quiet",
		pod:               "comp-quiet-abc123",
		runID:             "test-run",
		heartbeatInterval: 0,
		startedAt:         time.Unix(1700000000, 0).UTC(),
		out:               &buf,
	}
	app.emit("BOOT_CANARY", "")
	before := buf.String()

	h := app.routes()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /, got %d", rec.Code)
	}

	if buf.String() != before {
		t.Fatalf("expected /healthz and / to produce zero stdout output, got %q", buf.String())
	}
}

func TestEmitIncrementsSeqAndSanitizesTag(t *testing.T) {
	var buf bytes.Buffer
	app := &loggerApp{
		role:      "comp-quiet",
		pod:       "comp-quiet-abc123",
		runID:     "test-run",
		startedAt: time.Unix(1700000000, 0).UTC(),
		out:       &buf,
	}
	app.emit("BOOT_CANARY", "")

	h := app.routes()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/emit?tag=wake_1!bad", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /emit, got %d", rec.Code)
	}

	var resp map[string]string
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !strings.Contains(resp["emitted"], "MANUAL_CANARY role=comp-quiet pod=comp-quiet-abc123 run=test-run seq=1 tag=wake_1bad") {
		t.Fatalf("unexpected emitted line: %q", resp["emitted"])
	}
}
