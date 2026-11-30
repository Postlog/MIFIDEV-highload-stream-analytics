// Load sends requests at a fixed offered rate and writes one JSON record per second.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type settings struct {
	url, mode, host, stream, out string
	rate, workers, streams       int
	duration                     time.Duration
}

type job struct {
	id  int
	due time.Time
}

type result struct {
	second, code      int
	service, endToEnd time.Duration
	err               string
}

type bucket struct {
	offered, success, failed, dropped int
	networkErrors                     map[string]int
	status                            map[int]int
	service, endToEnd                 []int64
}

func (b *bucket) add(r result) {
	if r.code == 0 && r.err == "" {
		b.dropped++
		return
	}
	if r.err != "" || r.code != 200 {
		b.failed++
		if r.err != "" {
			if b.networkErrors == nil {
				b.networkErrors = make(map[string]int)
			}
			b.networkErrors[r.err]++
		}
	} else {
		b.success++
		b.service = append(b.service, r.service.Microseconds())
		b.endToEnd = append(b.endToEnd, r.endToEnd.Microseconds())
	}
	if r.code != 0 {
		if b.status == nil {
			b.status = make(map[int]int)
		}
		b.status[r.code]++
	}
}

func latency(values []int64) map[string]float64 {
	if len(values) == 0 {
		return nil
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	var sum int64
	for _, v := range values {
		sum += v
	}
	p := func(q float64) float64 { return float64(values[int(math.Ceil(q*float64(len(values))))-1]) / 1000 }
	return map[string]float64{"mean": float64(sum) / float64(len(values)) / 1000, "p50": p(.5), "p95": p(.95), "p99": p(.99), "max": p(1)}
}

func (c settings) endpoint(j job) (string, string, io.Reader) {
	stream := c.stream
	if c.streams > 1 {
		stream += "-" + strconv.Itoa(j.id%c.streams)
	}
	addr := strings.TrimRight(c.url, "/") + "/analyze?stream=" + url.QueryEscape(stream)
	if c.mode == "off" {
		return http.MethodGet, addr + "&cache=off", nil
	}
	if c.mode == "hot" {
		return http.MethodGet, addr, nil
	}
	i := j.id / c.streams
	wave := math.Sin(float64(i)*.19) * 2
	cpu, rps := 42+wave, 500+5*wave
	if i >= 50 && i%97 == 0 {
		cpu, rps = 90, 940
	}
	b := fmt.Appendf(nil, `{"timestamp":"%s","cpu":%.3f,"rps":%.3f}`, j.due.UTC().Format(time.RFC3339Nano), cpu, rps)
	return http.MethodPost, addr, bytes.NewReader(b)
}

func (c settings) request(client *http.Client, j job, start time.Time) result {
	method, addr, body := c.endpoint(j)
	req, err := http.NewRequest(method, addr, body)
	r := result{second: int(j.due.Sub(start) / time.Second)}
	if err != nil {
		r.err = "request"
		return r
	}
	if c.host != "" {
		req.Host = c.host
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	begin := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		r.err = "transport"
		return r
	}
	r.code = resp.StatusCode
	_, err = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if err != nil {
		r.err = "response_body"
		return r
	}
	end := time.Now()
	r.service = end.Sub(begin)
	r.endToEnd = end.Sub(j.due)
	return r
}

func run(c settings) error {
	u, err := url.ParseRequestURI(c.url)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return fmt.Errorf("invalid HTTP base URL")
	}
	if c.mode != "ingest" && c.mode != "off" && c.mode != "hot" {
		return fmt.Errorf("mode must be ingest, hot or off")
	}
	if c.duration <= 0 || c.rate <= 0 || c.workers <= 0 || c.streams <= 0 {
		return fmt.Errorf("rate, duration, streams and workers must be positive")
	}
	num := int(c.duration.Seconds() * float64(c.rate))
	if num == 0 {
		return fmt.Errorf("duration is too short for requested rate")
	}
	f, err := os.Create(c.out)
	if err != nil {
		return err
	}
	defer f.Close()
	out := bufio.NewWriter(f)
	enc := json.NewEncoder(out)
	write := func(row map[string]any) error {
		if err := enc.Encode(row); err != nil {
			return err
		}
		return out.Flush()
	}
	httpTransport := &http.Transport{MaxIdleConns: c.workers, MaxIdleConnsPerHost: c.workers, MaxConnsPerHost: c.workers, IdleConnTimeout: 10 * time.Second}
	defer httpTransport.CloseIdleConnections()
	client := &http.Client{Transport: httpTransport, Timeout: 3 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}
	count := int(math.Ceil(c.duration.Seconds()))
	bins := make([]bucket, count)
	var all bucket
	jobs := make(chan job, c.workers)
	results := make(chan result, c.workers*2)
	var wg sync.WaitGroup
	start := time.Now().Add(30 * time.Millisecond)
	if err := write(map[string]any{"kind": "settings", "start": start.UTC(), "url": c.url, "host": c.host, "mode": c.mode, "stream": c.stream, "streams": c.streams, "workers": c.workers, "offered_rps": c.rate, "duration_s": c.duration.Seconds()}); err != nil {
		return err
	}
	for i := 0; i < c.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				results <- c.request(client, j, start)
			}
		}()
	}
	go func() {
		for i := 0; i < num; i++ {
			due := start.Add(time.Duration(int64(i) * int64(time.Second) / int64(c.rate)))
			if delay := time.Until(due); delay > 0 {
				time.Sleep(delay)
			}
			select {
			case jobs <- job{i, due}:
			default:
				results <- result{second: int(due.Sub(start) / time.Second)}
			}
		}
		close(jobs)
		wg.Wait()
		close(results)
	}()
	for r := range results {
		b := &bins[r.second]
		b.offered++
		all.offered++
		b.add(r)
		all.add(r)
	}
	elapsed := max(time.Since(start), c.duration)
	record := func(kind string, b *bucket) map[string]any {
		return map[string]any{"kind": kind, "offered": b.offered, "success": b.success, "failed": b.failed, "dropped": b.dropped, "http": b.status, "network_errors": b.networkErrors, "service_ms": latency(b.service), "scheduled_ms": latency(b.endToEnd)}
	}
	for i := range bins {
		row := record("second", &bins[i])
		row["second"] = i
		if err := write(row); err != nil {
			return err
		}
	}
	summary := record("total", &all)
	summary["elapsed_s"] = elapsed.Seconds()
	summary["successful_rps"] = float64(all.success) / elapsed.Seconds()
	summary["availability_pct"] = 100 * float64(all.success) / float64(all.offered)
	if err := write(summary); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(summary)
}

func main() {
	var c settings
	flag.StringVar(&c.url, "url", "", "base URL of the service")
	flag.StringVar(&c.host, "host", "", "optional ingress Host header")
	flag.StringVar(&c.mode, "mode", "ingest", "ingest (POST), hot (GET), off (GET bypassing cache)")
	flag.StringVar(&c.stream, "stream", "load", "stream name or prefix")
	flag.StringVar(&c.out, "out", "load.jsonl", "output JSONL file")
	flag.IntVar(&c.streams, "streams", 1, "number of independent streams")
	flag.IntVar(&c.rate, "rps", 500, "offered requests per second")
	flag.IntVar(&c.workers, "workers", 48, "max concurrent requests")
	flag.DurationVar(&c.duration, "duration", time.Minute, "load duration")
	flag.Parse()
	if err := run(c); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
