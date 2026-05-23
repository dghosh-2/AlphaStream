package main

import (
	"net/http"
	"sync"
	"time"
)

type cachedResp struct {
	status  int
	headers http.Header
	body    []byte
	expires time.Time
}

type ttlCache struct {
	mu      sync.Mutex
	ttl     time.Duration
	items   map[string]*cachedResp
	metrics *Metrics
}

func newTTLCache(ttl time.Duration, m *Metrics) *ttlCache {
	return &ttlCache{ttl: ttl, items: make(map[string]*cachedResp), metrics: m}
}

func (c *ttlCache) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			next.ServeHTTP(w, r)
			return
		}

		key := r.Method + " " + r.URL.RequestURI()
		now := time.Now()

		c.mu.Lock()
		if it, ok := c.items[key]; ok && now.Before(it.expires) {
			if c.metrics != nil {
				c.metrics.CacheHits.Add(1)
			}
			for hk, hv := range it.headers {
				if hk == "Content-Length" {
					continue
				}
				w.Header()[hk] = hv
			}
			w.WriteHeader(it.status)
			_, _ = w.Write(it.body)
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()

		if c.metrics != nil {
			c.metrics.CacheMisses.Add(1)
		}

		rec := httptestLikeRecorder{HeaderMap: make(http.Header)}
		next.ServeHTTP(&rec, r)

		// Only cache successful GET responses with small bodies.
		if rec.status >= 200 && rec.status < 300 && len(rec.body) <= 2<<20 {
			cpHdr := rec.HeaderMap.Clone()
			cpBody := append([]byte(nil), rec.body...)
			c.mu.Lock()
			c.items[key] = &cachedResp{
				status:  rec.status,
				headers: cpHdr,
				body:    cpBody,
				expires: now.Add(c.ttl),
			}
			c.mu.Unlock()
		}

		for hk, hv := range rec.HeaderMap {
			w.Header()[hk] = hv
		}
		w.WriteHeader(rec.status)
		_, _ = w.Write(rec.body)
	})
}

// httptestLikeRecorder is a tiny response recorder to capture proxied responses.
type httptestLikeRecorder struct {
	status   int
	body     []byte
	HeaderMap http.Header
}

func (r *httptestLikeRecorder) Header() http.Header {
	return r.HeaderMap
}

func (r *httptestLikeRecorder) WriteHeader(statusCode int) {
	r.status = statusCode
	if r.status == 0 {
		r.status = http.StatusOK
	}
}

func (r *httptestLikeRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	r.body = append(r.body, b...)
	return len(b), nil
}
