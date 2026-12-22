package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const maxRawLogLines = 5000

type rawLogEntry struct {
	ReceivedAt string
	RecordTS   string
	App        string
	Component  string
	Log        string
}

type lineStats struct {
	App              string   `json:"app"`
	Component        string   `json:"component"`
	Log              string   `json:"log"`
	Count            int      `json:"count"`
	FirstReceivedAt  string   `json:"first_received_at"`
	LastReceivedAt   string   `json:"last_received_at"`
	RecordTimestamps []string `json:"record_timestamps"`
	ReceivedAtTimes  []string `json:"received_at_times"`
}

type bulkReceiver struct {
	mu           sync.Mutex
	out          io.Writer
	bulkRequests int64
	totalRecords int64
	byKey        map[string]*lineStats
	rawLogs      []rawLogEntry
}

func newBulkReceiver() *bulkReceiver {
	return &bulkReceiver{
		out:   os.Stdout,
		byKey: make(map[string]*lineStats),
	}
}

func (r *bulkReceiver) handleBulk(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost && req.Method != http.MethodPut {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	defer req.Body.Close()

	now := time.Now().UTC().Format(time.RFC3339Nano)
	scanner := bufio.NewScanner(req.Body)
	// Support large Fluent Bit bulk batches up to 4 MiB per line.
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)

	var docs []map[string]any
	expectDoc := false
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if !expectDoc {
			// First line of each NDJSON pair is the action metadata ({index/create:...}).
			expectDoc = true
			continue
		}
		expectDoc = false
		var doc map[string]any
		if err := json.Unmarshal([]byte(line), &doc); err == nil {
			docs = append(docs, doc)
		}
	}

	r.mu.Lock()
	r.bulkRequests++
	for _, doc := range docs {
		r.totalRecords++
		appName, _ := doc["do_app_name"].(string)
		compName, _ := doc["do_component_name"].(string)
		logMsg, _ := doc["log"].(string)
		recTS, _ := doc["@timestamp"].(string)
		if recTS == "" {
			recTS, _ = doc["time"].(string)
		}

		entry := rawLogEntry{
			ReceivedAt: now,
			RecordTS:   recTS,
			App:        appName,
			Component:  compName,
			Log:        logMsg,
		}
		r.rawLogs = append(r.rawLogs, entry)
		if len(r.rawLogs) > maxRawLogLines {
			r.rawLogs = r.rawLogs[len(r.rawLogs)-maxRawLogLines:]
		}
		if r.out != nil {
			_, _ = fmt.Fprintf(r.out, "[RX %s] app=%s comp=%s ts=%s log=%s\n", now, appName, compName, recTS, logMsg)
		}

		key := appName + "\x00" + compName + "\x00" + logMsg
		st, ok := r.byKey[key]
		if !ok {
			st = &lineStats{
				App:             appName,
				Component:       compName,
				Log:             logMsg,
				FirstReceivedAt: now,
			}
			r.byKey[key] = st
		}
		st.Count++
		st.LastReceivedAt = now
		if len(st.RecordTimestamps) < 50 {
			st.RecordTimestamps = append(st.RecordTimestamps, recTS)
		}
		if len(st.ReceivedAtTimes) < 50 {
			st.ReceivedAtTimes = append(st.ReceivedAtTimes, now)
		}
	}
	r.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, `{"took":1,"errors":false,"items":[]}`+"\n")
}

func (r *bulkReceiver) routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})

	mux.HandleFunc("/_bulk", r.handleBulk)

	// Plain-text chronological log feed of every received record as it arrived.
	mux.HandleFunc("/logs", func(w http.ResponseWriter, req *http.Request) {
		compFilter := strings.TrimSpace(req.URL.Query().Get("component"))
		tailN := 0
		if rawTail := strings.TrimSpace(req.URL.Query().Get("tail")); rawTail != "" {
			if n, err := strconv.Atoi(rawTail); err == nil && n > 0 {
				tailN = n
			}
		}

		r.mu.Lock()
		entries := make([]rawLogEntry, 0, len(r.rawLogs))
		for _, e := range r.rawLogs {
			if compFilter != "" && e.Component != compFilter {
				continue
			}
			entries = append(entries, e)
		}
		r.mu.Unlock()

		if tailN > 0 && len(entries) > tailN {
			entries = entries[len(entries)-tailN:]
		}

		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		for _, e := range entries {
			_, _ = fmt.Fprintf(w, "%s | ts=%s | %s/%s | %s\n", e.ReceivedAt, e.RecordTS, e.App, e.Component, e.Log)
		}
	})

	mux.HandleFunc("/stats", func(w http.ResponseWriter, req *http.Request) {
		compFilter := strings.TrimSpace(req.URL.Query().Get("component"))
		onlyDupes := req.URL.Query().Get("only_dupes") == "true"

		r.mu.Lock()
		bulkReqs := r.bulkRequests
		totalRecs := r.totalRecords
		records := make([]lineStats, 0, len(r.byKey))
		dupeLines := 0
		for _, st := range r.byKey {
			if st.Count > 1 {
				dupeLines++
			}
			if compFilter != "" && st.Component != compFilter {
				continue
			}
			if onlyDupes && st.Count <= 1 {
				continue
			}
			cp := *st
			cp.RecordTimestamps = append([]string(nil), st.RecordTimestamps...)
			cp.ReceivedAtTimes = append([]string(nil), st.ReceivedAtTimes...)
			records = append(records, cp)
		}
		r.mu.Unlock()

		sort.Slice(records, func(i, j int) bool {
			if records[i].App != records[j].App {
				return records[i].App < records[j].App
			}
			if records[i].Component != records[j].Component {
				return records[i].Component < records[j].Component
			}
			return records[i].FirstReceivedAt < records[j].FirstReceivedAt
		})

		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(map[string]any{
			"mode":                  "receiver",
			"total_bulk_requests":   bulkReqs,
			"total_records":         totalRecs,
			"unique_lines":          len(records),
			"duplicate_lines_count": dupeLines,
			"records":               records,
		})
	})

	mux.HandleFunc("/reset", func(w http.ResponseWriter, _ *http.Request) {
		r.mu.Lock()
		r.bulkRequests = 0
		r.totalRecords = 0
		r.byKey = make(map[string]*lineStats)
		r.rawLogs = nil
		r.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"reset":true}`+"\n")
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/_bulk") {
			r.handleBulk(w, req)
			return
		}
		r.mu.Lock()
		bulkReqs := r.bulkRequests
		totalRecs := r.totalRecords
		unique := len(r.byKey)
		r.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"mode":                "receiver",
			"total_bulk_requests": bulkReqs,
			"total_records":       totalRecs,
			"unique_lines":        unique,
		})
	})

	return mux
}
