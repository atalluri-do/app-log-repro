package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

type loggerApp struct {
	role              string
	pod               string
	runID             string
	heartbeatInterval time.Duration
	startedAt         time.Time
	out               io.Writer
	seq               atomic.Int64
}

func (a *loggerApp) emit(kind, tag string) string {
	n := a.seq.Add(1) - 1
	ts := time.Now().UTC().Format(time.RFC3339)
	var b strings.Builder
	fmt.Fprintf(&b, "[%s] %s role=%s pod=%s run=%s seq=%d", ts, kind, a.role, a.pod, a.runID, n)
	if tag != "" {
		fmt.Fprintf(&b, " tag=%s", sanitizeTag(tag))
	}
	line := b.String()
	_, _ = fmt.Fprintln(a.out, line)
	return line
}

func sanitizeTag(raw string) string {
	cleaned := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '-', r == '_', r == '.':
			return r
		default:
			return -1
		}
	}, raw)
	if len(cleaned) > 64 {
		return cleaned[:64]
	}
	return cleaned
}

func (a *loggerApp) routes() http.Handler {
	mux := http.NewServeMux()

	// Silent health probe so readiness/liveness checks never modify stdout or file mtime.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})

	// Silent status endpoint for verifying pod identity without emitting log lines.
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"role":               a.role,
			"pod":                a.pod,
			"run_id":             a.runID,
			"started_at":         a.startedAt.UTC().Format(time.RFC3339),
			"lines_emitted":      a.seq.Load(),
			"heartbeat_interval": a.heartbeatInterval.String(),
		})
	})

	mux.HandleFunc("/emit", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		tag := r.URL.Query().Get("tag")
		line := a.emit("MANUAL_CANARY", tag)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"emitted": line,
		})
	})

	return mux
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	mode := strings.ToLower(envOr("MODE", "service"))
	port := envOr("PORT", "8080")

	if mode == "receiver" {
		rx := newBulkReceiver()
		runHTTPServer(ctx, port, rx.routes())
		return
	}

	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "unknown-pod"
	}

	var hbInterval time.Duration
	if raw := strings.TrimSpace(os.Getenv("HEARTBEAT_INTERVAL")); raw != "" && raw != "0" && raw != "0s" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			fmt.Fprintf(os.Stderr, "invalid HEARTBEAT_INTERVAL %q: %v\n", raw, err)
			os.Exit(1)
		}
		hbInterval = d
	}

	app := &loggerApp{
		role:              envOr("COMPONENT_ROLE", "demo"),
		pod:               hostname,
		runID:             envOr("RUN_ID", "default"),
		heartbeatInterval: hbInterval,
		startedAt:         time.Now().UTC(),
		out:               os.Stdout,
	}

	// Deterministic byte-0 canary printed once on startup.
	app.emit("BOOT_CANARY", "")

	if app.heartbeatInterval > 0 {
		go func() {
			ticker := time.NewTicker(app.heartbeatInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					app.emit("HEARTBEAT", "")
				}
			}
		}()
	}

	if mode == "worker" {
		<-ctx.Done()
		return
	}

	runHTTPServer(ctx, port, app.routes())
}

func runHTTPServer(ctx context.Context, port string, handler http.Handler) {
	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintf(os.Stderr, "server error: %v\n", err)
		os.Exit(1)
	}
}
