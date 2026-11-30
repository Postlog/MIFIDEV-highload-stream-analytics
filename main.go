package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

var (
	requests   = promauto.NewCounterVec(prometheus.CounterOpts{Name: "stream_requests_total", Help: "Completed analysis requests."}, []string{"method", "code"})
	latency    = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "stream_request_duration_seconds", Help: "Analysis request duration.", Buckets: []float64{.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, 1, 3}}, []string{"method"})
	events     = promauto.NewCounter(prometheus.CounterOpts{Name: "stream_events_total", Help: "Analyzed input events."})
	anomalies  = promauto.NewCounter(prometheus.CounterOpts{Name: "stream_anomalies_total", Help: "Events outside the two-sigma threshold."})
	cache      = promauto.NewCounterVec(prometheus.CounterOpts{Name: "stream_cache_requests_total", Help: "Read result cache outcomes."}, []string{"result"})
	streamName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
)

type output struct {
	result Result
	err    error
}

type job struct {
	rows []string
	done chan output
}

type service struct {
	store *redis.Client
	jobs  chan job
}

func (s *service) worker() {
	for j := range s.jobs {
		res, err := Analyze(j.rows)
		j.done <- output{res, err}
	}
}

func (s *service) compute(ctx context.Context, rows []string) (Result, error) {
	j := job{rows, make(chan output, 1)}
	select {
	case s.jobs <- j:
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
	out := <-j.done
	return out.result, out.err
}

func readEvent(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	var raw struct {
		Timestamp time.Time `json:"timestamp"`
		CPU       *float64  `json:"cpu"`
		RPS       *float64  `json:"rps"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&raw); err != nil {
		return nil, err
	}
	if decoder.Decode(&struct{}{}) != io.EOF {
		return nil, errors.New("expected one JSON object")
	}
	if raw.Timestamp.IsZero() || raw.CPU == nil || *raw.CPU < 0 || *raw.CPU > 100 || raw.RPS == nil || *raw.RPS < 0 || *raw.RPS > 1e12 {
		return nil, errors.New("expected RFC3339 timestamp, CPU 0..100 and RPS 0..1e12")
	}
	return json.Marshal(Event{raw.Timestamp.UTC(), *raw.CPU, *raw.RPS})
}

func (s *service) handle(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	body, status, err := s.process(w, r)
	if err != nil {
		if status >= 500 {
			log.Printf("analyze: %v", err)
			err = errors.New(http.StatusText(status))
		}
		http.Error(w, err.Error(), status)
	} else {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write(body)
	}
	requests.WithLabelValues(r.Method, strconv.Itoa(status)).Inc()
	latency.WithLabelValues(r.Method).Observe(time.Since(start).Seconds())
}

func (s *service) process(w http.ResponseWriter, r *http.Request) ([]byte, int, error) {
	name := cmp.Or(r.URL.Query().Get("stream"), "default")
	if !streamName.MatchString(name) {
		return nil, 400, errors.New("invalid stream name")
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	prefix := "stream:{" + name + "}:"
	keys := []string{prefix + "events", prefix + "cache", prefix + "revision"}
	var rows []string
	var revision string
	var err error
	bypass := r.URL.Query().Get("cache") == "off"
	switch r.Method {
	case http.MethodPost:
		body, err := readEvent(w, r)
		if err != nil {
			return nil, 400, err
		}
		rows, err = appendEvent.Run(ctx, s.store, keys, body, window).StringSlice()
		if err != nil {
			return nil, 503, err
		}
	case http.MethodGet:
		rows, err = snapshot.Run(ctx, s.store, keys, r.URL.Query().Get("cache")).StringSlice()
		if err != nil {
			return nil, 503, err
		}
		if len(rows) < 2 {
			return nil, 404, errors.New("stream has no events")
		}
		if rows[0] == "hit" {
			cache.WithLabelValues("hit").Inc()
			return []byte(rows[1]), 200, nil
		}
		revision, rows = rows[0], rows[1:]
		if bypass {
			cache.WithLabelValues("bypass").Inc()
		} else {
			cache.WithLabelValues("miss").Inc()
		}
	default:
		w.Header().Set("Allow", "GET, POST")
		return nil, 405, errors.New("use GET or POST")
	}
	result, err := s.compute(ctx, rows)
	if err != nil {
		return nil, 503, err
	}
	body, err := json.Marshal(result)
	if err != nil {
		return nil, 500, err
	}
	if r.Method == http.MethodPost {
		events.Inc()
		if result.Anomaly {
			anomalies.Inc()
		}
	} else if !bypass {
		if err := saveCache.Run(ctx, s.store, keys, revision, body).Err(); err != nil {
			log.Printf("cache write: %v", err)
		}
	}
	return body, 200, nil
}

func main() {
	store := redis.NewClient(&redis.Options{Addr: cmp.Or(os.Getenv("REDIS_ADDR"), "127.0.0.1:6379"), Password: os.Getenv("REDIS_PASSWORD")})
	s := service{store, make(chan job, 128)}
	for i := 0; i < runtime.GOMAXPROCS(0); i++ {
		go s.worker()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/analyze", s.handle)
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := store.Ping(ctx).Err(); err != nil {
			http.Error(w, "Redis unavailable", 503)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("/debug/pprof/", http.DefaultServeMux)
	server := &http.Server{Addr: cmp.Or(os.Getenv("HTTP_ADDR"), ":8080"), Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second}
	log.Fatal(server.ListenAndServe())
}
