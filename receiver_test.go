package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestBulkReceiverCountsDuplicatesAndLogsFeed(t *testing.T) {
	var stdoutBuf bytes.Buffer
	rx := newBulkReceiver()
	rx.out = &stdoutBuf
	h := rx.routes()

	ndjson := strings.Join([]string{
		`{"create":{"_index":"repro","_id":"1"}}`,
		`{"@timestamp":"2026-12-22T18:00:00Z","log":"BOOT_CANARY role=comp-cron seq=0","do_app_name":"log-dup-target","do_component_name":"comp-cron"}`,
		`{"create":{"_index":"repro","_id":"2"}}`,
		`{"@timestamp":"2026-12-22T18:00:00Z","log":"BOOT_CANARY role=comp-cron seq=0","do_app_name":"log-dup-target","do_component_name":"comp-cron"}`,
		`{"create":{"_index":"repro","_id":"3"}}`,
		`{"@timestamp":"2026-12-22T18:00:30Z","log":"HEARTBEAT role=comp-active seq=1","do_app_name":"log-dup-target","do_component_name":"comp-active"}`,
		"",
	}, "\n")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/_bulk", strings.NewReader(ndjson)))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /_bulk, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"errors":false`) {
		t.Fatalf("expected errors:false in bulk response, got %q", rec.Body.String())
	}

	if strings.Count(stdoutBuf.String(), "BOOT_CANARY role=comp-cron seq=0") != 2 {
		t.Fatalf("expected 2 stdout prints of BOOT_CANARY, got %q", stdoutBuf.String())
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/logs?component=comp-cron", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /logs, got %d", rec.Code)
	}
	lines := strings.Split(strings.TrimSpace(rec.Body.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 raw log lines for comp-cron, got %d: %q", len(lines), rec.Body.String())
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/stats?only_dupes=true", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /stats, got %d", rec.Code)
	}

	var stats struct {
		TotalRecords        int         `json:"total_records"`
		DuplicateLinesCount int         `json:"duplicate_lines_count"`
		Records             []lineStats `json:"records"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if stats.TotalRecords != 3 || stats.DuplicateLinesCount != 1 || len(stats.Records) != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if stats.Records[0].Count != 2 || stats.Records[0].Component != "comp-cron" {
		t.Fatalf("unexpected duplicate record: %+v", stats.Records[0])
	}
}
