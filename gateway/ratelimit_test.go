package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRateLimiterAllowsBurstWithinWindow(t *testing.T) {
	m := newMetrics()
	lim := newPerIPRateLimiter(3, time.Minute, m)
	called := 0
	h := lim.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { called++ }))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "127.0.0.1:1234"

	for i := 0; i < 3; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 got %d", rec.Code)
		}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 got %d", rec.Code)
	}
	if called != 3 {
		t.Fatalf("expected 3 successful calls got %d", called)
	}
}
