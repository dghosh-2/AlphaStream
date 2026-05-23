package main

import (
	"net"
	"net/http"
	"sync"
	"time"
)

type perIPRateLimiter struct {
	mu       sync.Mutex
	capacity int
	window   time.Duration
	buckets  map[string]*ipBucket
	metrics  *Metrics
}

type ipBucket struct {
	windowStart time.Time
	count       int
}

func newPerIPRateLimiter(capacity int, window time.Duration, m *Metrics) *perIPRateLimiter {
	return &perIPRateLimiter{
		capacity: capacity,
		window:   window,
		buckets:  make(map[string]*ipBucket),
		metrics:  m,
	}
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func (l *perIPRateLimiter) allow(ip string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	b, ok := l.buckets[ip]
	if !ok || now.Sub(b.windowStart) >= l.window {
		l.buckets[ip] = &ipBucket{windowStart: now, count: 1}
		return true
	}
	if b.count >= l.capacity {
		return false
	}
	b.count++
	return true
}

func (l *perIPRateLimiter) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip := clientIP(r)
		if !l.allow(ip, time.Now()) {
			if l.metrics != nil {
				l.metrics.RateLimited.Add(1)
			}
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		next.ServeHTTP(w, r)
	})
}
