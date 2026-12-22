package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"net/http"
	"net/url"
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
	Pod        string
	Log        string
	Occurrence int
}

type lineStats struct {
	App              string   `json:"app"`
	Component        string   `json:"component"`
	Pod              string   `json:"pod,omitempty"`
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

func uiURL(component, pod string, autoRefresh bool) string {
	q := url.Values{}
	if component != "" {
		q.Set("component", component)
	}
	if pod != "" {
		q.Set("pod", pod)
	}
	if autoRefresh {
		q.Set("refresh", "1")
	}
	if encoded := q.Encode(); encoded != "" {
		return "/ui?" + encoded
	}
	return "/ui"
}

func extractPod(doc map[string]any, logMsg string) string {
	if v, ok := doc["pod_name"].(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	if v, ok := doc["pod"].(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	if k8sMap, ok := doc["kubernetes"].(map[string]any); ok {
		if v, ok := k8sMap["pod_name"].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	for _, field := range strings.Fields(logMsg) {
		if strings.HasPrefix(field, "pod=") {
			val := strings.Trim(strings.TrimPrefix(field, "pod="), `",;`)
			if val != "" {
				return val
			}
		}
	}
	return ""
}

func matchesPod(pod, filter string) bool {
	if filter == "" {
		return true
	}
	return strings.Contains(pod, filter)
}

var uiTemplate = template.Must(template.New("ui").Funcs(template.FuncMap{
	"uiURL": uiURL,
}).Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Log Receiver — Duplicate Viewer</title>
<style>
  :root {
    --bg: #0f172a;
    --panel: #1e293b;
    --border: #334155;
    --text: #e2e8f0;
    --muted: #94a3b8;
    --dup-bg: rgba(245, 158, 11, 0.18);
    --dup-border: #f59e0b;
    --dup-badge-bg: #f59e0b;
    --dup-badge-text: #0f172a;
    --ok-badge-bg: #334155;
    --ok-badge-text: #cbd5e1;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    padding: 20px;
    background: var(--bg);
    color: var(--text);
    font-family: ui-sans-serif, system-ui, -apple-system, sans-serif;
  }
  .header {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    margin-bottom: 16px;
  }
  h1 { margin: 0; font-size: 20px; }
  .stats {
    display: flex;
    flex-wrap: wrap;
    gap: 10px;
    margin-bottom: 14px;
  }
  .stat {
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 8px 14px;
    font-size: 13px;
  }
  .stat strong { font-size: 18px; display: block; margin-top: 2px; }
  .stat.dup { border-color: var(--dup-border); background: var(--dup-bg); }
  .stat.dup strong { color: #fbbf24; }
  .controls {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 8px;
    margin-bottom: 10px;
    font-size: 13px;
  }
  .filter-label {
    color: var(--muted);
    min-width: 78px;
  }
  .pill {
    display: inline-block;
    padding: 4px 10px;
    border-radius: 999px;
    background: var(--panel);
    border: 1px solid var(--border);
    color: var(--text);
    text-decoration: none;
  }
  .pill.active {
    background: #38bdf8;
    border-color: #38bdf8;
    color: #0f172a;
    font-weight: 600;
  }
  .pill.pod.active {
    background: #a78bfa;
    border-color: #a78bfa;
    color: #0f172a;
  }
  button {
    background: var(--panel);
    color: var(--text);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 5px 12px;
    cursor: pointer;
    font-size: 13px;
  }
  button:hover { border-color: #94a3b8; }
  .logs {
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 8px;
    overflow-x: auto;
    margin-top: 6px;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 12.5px;
  }
  .row {
    display: grid;
    grid-template-columns: 78px 180px 180px 160px 210px minmax(260px, 1fr);
    gap: 10px;
    padding: 7px 12px;
    border-bottom: 1px solid rgba(51, 65, 85, 0.6);
    border-left: 4px solid transparent;
    align-items: baseline;
  }
  .row.head {
    background: #0b1220;
    color: var(--muted);
    font-weight: 600;
    font-size: 11.5px;
    text-transform: uppercase;
    letter-spacing: 0.04em;
  }
  .row.dup {
    background: var(--dup-bg);
    border-left-color: var(--dup-border);
  }
  .badge {
    display: inline-block;
    padding: 1px 7px;
    border-radius: 999px;
    font-size: 11px;
    font-weight: 700;
    text-align: center;
    background: var(--ok-badge-bg);
    color: var(--ok-badge-text);
  }
  .row.dup .badge {
    background: var(--dup-badge-bg);
    color: var(--dup-badge-text);
  }
  .ts { color: var(--muted); white-space: nowrap; }
  .comp { color: #7dd3fc; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .pod { color: #c4b5fd; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .pod a { color: inherit; text-decoration: none; }
  .pod a:hover { text-decoration: underline; }
  .msg { word-break: break-word; }
  .empty { padding: 24px; text-align: center; color: var(--muted); }
</style>
</head>
<body>
  <div class="header">
    <h1>Log Receiver — Live Duplicate Viewer</h1>
    <div class="controls" style="margin:0">
      <label><input type="checkbox" id="autoRefresh" {{if .AutoRefresh}}checked{{end}}> Auto-refresh (3s)</label>
      <button onclick="location.reload()">Refresh</button>
      <button onclick="resetLogs()">Reset</button>
    </div>
  </div>

  <div class="stats">
    <div class="stat">Total Received<strong>{{.TotalRecords}}</strong></div>
    <div class="stat">Unique Lines<strong>{{.UniqueLines}}</strong></div>
    <div class="stat dup">Duplicate Replays<strong>{{.DuplicateReplays}}</strong></div>
  </div>

  <div class="controls">
    <span class="filter-label">Component:</span>
    <a class="pill {{if eq .Component ""}}active{{end}}" href="{{uiURL "" "" .AutoRefresh}}">All</a>
    {{range .Components}}
      <a class="pill {{if eq $.Component .}}active{{end}}" href="{{uiURL . "" $.AutoRefresh}}">{{.}}</a>
    {{end}}
  </div>

  {{if .Pods}}
  <div class="controls">
    <span class="filter-label">Pod:</span>
    <a class="pill pod {{if eq .Pod ""}}active{{end}}" href="{{uiURL .Component "" .AutoRefresh}}">All</a>
    {{range .Pods}}
      <a class="pill pod {{if eq $.Pod .}}active{{end}}" href="{{uiURL $.Component . $.AutoRefresh}}">{{.}}</a>
    {{end}}
  </div>
  {{end}}

  <div class="logs">
    <div class="row head">
      <div>Status</div>
      <div>Received At (UTC)</div>
      <div>Original Log TS</div>
      <div>App / Component</div>
      <div>Pod</div>
      <div>Log Line</div>
    </div>
    {{if not .Entries}}
      <div class="empty">No log lines received yet.</div>
    {{end}}
    {{range .Entries}}
      <div class="row {{if gt .Occurrence 1}}dup{{end}}">
        <div>
          {{if gt .Occurrence 1}}
            <span class="badge">DUP #{{.Occurrence}}</span>
          {{else}}
            <span class="badge">#1</span>
          {{end}}
        </div>
        <div class="ts">{{.ReceivedAt}}</div>
        <div class="ts">{{.RecordTS}}</div>
        <div class="comp" title="{{.App}}/{{.Component}}">{{.App}}/{{.Component}}</div>
        <div class="pod" title="{{.Pod}}">{{if .Pod}}<a href="{{uiURL $.Component .Pod $.AutoRefresh}}">{{.Pod}}</a>{{else}}-{{end}}</div>
        <div class="msg">{{.Log}}</div>
      </div>
    {{end}}
  </div>

<script>
  const cb = document.getElementById('autoRefresh');
  let timer = null;
  function syncTimer() {
    if (timer) { clearInterval(timer); timer = null; }
    if (cb.checked) {
      timer = setInterval(() => location.reload(), 3000);
    }
  }
  cb.addEventListener('change', () => {
    const url = new URL(location.href);
    if (cb.checked) url.searchParams.set('refresh', '1');
    else url.searchParams.delete('refresh');
    history.replaceState(null, '', url.toString());
    syncTimer();
  });
  syncTimer();

  async function resetLogs() {
    await fetch('/reset', { method: 'POST' });
    location.reload();
  }
</script>
</body>
</html>
`))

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
		podName := extractPod(doc, logMsg)
		recTS, _ := doc["@timestamp"].(string)
		if recTS == "" {
			recTS, _ = doc["time"].(string)
		}

		key := appName + "\x00" + compName + "\x00" + podName + "\x00" + logMsg
		st, ok := r.byKey[key]
		if !ok {
			st = &lineStats{
				App:             appName,
				Component:       compName,
				Pod:             podName,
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

		entry := rawLogEntry{
			ReceivedAt: now,
			RecordTS:   recTS,
			App:        appName,
			Component:  compName,
			Pod:        podName,
			Log:        logMsg,
			Occurrence: st.Count,
		}
		r.rawLogs = append(r.rawLogs, entry)
		if len(r.rawLogs) > maxRawLogLines {
			r.rawLogs = r.rawLogs[len(r.rawLogs)-maxRawLogLines:]
		}
		if r.out != nil {
			dupTag := ""
			if entry.Occurrence > 1 {
				dupTag = fmt.Sprintf(" [DUP #%d]", entry.Occurrence)
			}
			podTag := ""
			if podName != "" {
				podTag = " pod=" + podName
			}
			_, _ = fmt.Fprintf(r.out, "[RX %s]%s app=%s comp=%s%s ts=%s log=%s\n", now, dupTag, appName, compName, podTag, recTS, logMsg)
		}
	}
	r.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, `{"took":1,"errors":false,"items":[]}`+"\n")
}

func shortTS(raw string) string {
	if len(raw) >= 23 && strings.Contains(raw, "T") {
		return strings.TrimSuffix(raw[:23], ".") + "Z"
	}
	return raw
}

func (r *bulkReceiver) routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})

	mux.HandleFunc("/_bulk", r.handleBulk)

	// HTML viewer highlighting duplicate lines in amber/orange with DUP #N badges.
	mux.HandleFunc("/ui", func(w http.ResponseWriter, req *http.Request) {
		compFilter := strings.TrimSpace(req.URL.Query().Get("component"))
		podFilter := strings.TrimSpace(req.URL.Query().Get("pod"))
		autoRefresh := req.URL.Query().Get("refresh") == "1"

		r.mu.Lock()
		compSet := make(map[string]struct{})
		podSet := make(map[string]struct{})
		entries := make([]rawLogEntry, 0, len(r.rawLogs))
		totalFiltered := 0
		uniqueFiltered := 0
		dupFiltered := 0
		for _, e := range r.rawLogs {
			if e.Component != "" {
				compSet[e.Component] = struct{}{}
			}
			if compFilter != "" && e.Component != compFilter {
				continue
			}
			if e.Pod != "" {
				podSet[e.Pod] = struct{}{}
			}
			if !matchesPod(e.Pod, podFilter) {
				continue
			}
			totalFiltered++
			if e.Occurrence == 1 {
				uniqueFiltered++
			} else {
				dupFiltered++
			}
			e.ReceivedAt = shortTS(e.ReceivedAt)
			e.RecordTS = shortTS(e.RecordTS)
			entries = append(entries, e)
		}
		r.mu.Unlock()

		components := make([]string, 0, len(compSet))
		for c := range compSet {
			components = append(components, c)
		}
		sort.Strings(components)

		pods := make([]string, 0, len(podSet))
		for p := range podSet {
			pods = append(pods, p)
		}
		sort.Strings(pods)

		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = uiTemplate.Execute(w, map[string]any{
			"Component":        compFilter,
			"Components":       components,
			"Pod":              podFilter,
			"Pods":             pods,
			"AutoRefresh":      autoRefresh,
			"TotalRecords":     totalFiltered,
			"UniqueLines":      uniqueFiltered,
			"DuplicateReplays": dupFiltered,
			"Entries":          entries,
		})
	})

	// Plain-text chronological log feed of every received record as it arrived.
	mux.HandleFunc("/logs", func(w http.ResponseWriter, req *http.Request) {
		compFilter := strings.TrimSpace(req.URL.Query().Get("component"))
		podFilter := strings.TrimSpace(req.URL.Query().Get("pod"))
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
			if !matchesPod(e.Pod, podFilter) {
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
			dupTag := ""
			if e.Occurrence > 1 {
				dupTag = fmt.Sprintf(" [DUP #%d]", e.Occurrence)
			}
			podTag := ""
			if e.Pod != "" {
				podTag = " | pod=" + e.Pod
			}
			_, _ = fmt.Fprintf(w, "%s | ts=%s | %s/%s%s%s | %s\n", e.ReceivedAt, e.RecordTS, e.App, e.Component, podTag, dupTag, e.Log)
		}
	})

	mux.HandleFunc("/stats", func(w http.ResponseWriter, req *http.Request) {
		compFilter := strings.TrimSpace(req.URL.Query().Get("component"))
		podFilter := strings.TrimSpace(req.URL.Query().Get("pod"))
		onlyDupes := req.URL.Query().Get("only_dupes") == "true"

		r.mu.Lock()
		bulkReqs := r.bulkRequests
		totalRecs := r.totalRecords
		records := make([]lineStats, 0, len(r.byKey))
		dupeLines := 0
		for _, st := range r.byKey {
			if compFilter != "" && st.Component != compFilter {
				continue
			}
			if !matchesPod(st.Pod, podFilter) {
				continue
			}
			if st.Count > 1 {
				dupeLines++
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
			"ui":                  "/ui",
		})
	})

	return mux
}
