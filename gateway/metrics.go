package main

import (
	"encoding/json"
	"net/http"
	"sync/atomic"
)

type Metrics struct {
	Requests     atomic.Int64
	CacheHits    atomic.Int64
	CacheMisses  atomic.Int64
	RateLimited  atomic.Int64
}

func newMetrics() *Metrics {
	return &Metrics{}
}

func (m *Metrics) wrapRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.Requests.Add(1)
		next.ServeHTTP(w, r)
	})
}

func (m *Metrics) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		out := map[string]any{
			"requests_total":     m.Requests.Load(),
			"cache_hits_total":   m.CacheHits.Load(),
			"cache_misses_total": m.CacheMisses.Load(),
			"rate_limited_total": m.RateLimited.Load(),
		}
		enc := json.NewEncoder(w)
		_ = enc.Encode(out)
	}
}
