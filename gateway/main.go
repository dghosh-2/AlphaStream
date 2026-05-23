package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"
)

func main() {
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})
	slog.SetDefault(slog.New(h))

	upstream := getenv("API_UPSTREAM", "http://127.0.0.1:8000")
	addr := getenv("LISTEN_ADDR", ":8080")

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	metrics := newMetrics()
	cache := newTTLCache(30*time.Second, metrics)
	limiter := newPerIPRateLimiter(100, time.Minute, metrics)

	mux.HandleFunc("/metrics", metrics.handler())

	proxy := newReverseProxy(upstream)
	handler := loggingMiddleware(metrics.wrapRequests(cache.wrap(limiter.wrap(proxy))))
	mux.Handle("/api/v1/", handler)

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	slog.Info("gateway listening", slog.String("addr", addr), slog.String("upstream", upstream))
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error("server failed", slog.Any("err", err))
		os.Exit(1)
	}
}

func getenv(key, def string) string {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	return v
}
