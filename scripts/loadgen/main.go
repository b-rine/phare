// Command loadgen drives ingest load at any implementation of the contract and
// reports throughput and latency percentiles. It speaks only the documented
// contract, so the same binary benchmarks Phare and Balise.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type config struct {
	target      string
	apiKey      string
	stream      string
	concurrency int
	duration    time.Duration
	batchSize   int
	warmup      time.Duration
	label       string
}

func main() {
	var c config
	flag.StringVar(&c.target, "target", "http://127.0.0.1:8090", "base URL of the ingest backend")
	flag.StringVar(&c.apiKey, "api-key", "phare-dev-key", "X-API-Key value")
	flag.StringVar(&c.stream, "stream", "poses", "stream to write: poses or imu")
	flag.IntVar(&c.concurrency, "concurrency", 8, "concurrent writers")
	flag.DurationVar(&c.duration, "duration", 20*time.Second, "measured duration")
	flag.DurationVar(&c.warmup, "warmup", 3*time.Second, "unmeasured warmup duration")
	flag.IntVar(&c.batchSize, "batch-size", 50, "records per batch")
	flag.StringVar(&c.label, "label", "", "label printed with the results")
	flag.Parse()

	if err := run(c); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

type result struct {
	latencies []time.Duration
	batches   int64
	records   int64
	errors    int64
	dup       int64
}

func run(c config) error {
	client := &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        c.concurrency * 2,
			MaxIdleConnsPerHost: c.concurrency * 2,
			MaxConnsPerHost:     c.concurrency * 2,
		},
	}

	runID, err := createRun(client, c)
	if err != nil {
		return err
	}

	var errors, dup atomic.Int64
	var mu sync.Mutex
	var latencies []time.Duration
	var batches, records int64

	measuring := make(chan struct{})
	stop := make(chan struct{})

	var wg sync.WaitGroup
	for w := 0; w < c.concurrency; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(worker)*7919 + 13))
			local := make([]time.Duration, 0, 4096)
			var localBatches, localRecords int64
			for {
				select {
				case <-stop:
					mu.Lock()
					latencies = append(latencies, local...)
					batches += localBatches
					records += localRecords
					mu.Unlock()
					return
				default:
				}

				body := buildBatch(c.stream, c.batchSize, rng)
				start := time.Now()
				status, err := postBatch(client, c, runID, body)
				elapsed := time.Since(start)
				if err != nil || status >= 300 {
					errors.Add(1)
					continue
				}

				select {
				case <-measuring:
					local = append(local, elapsed)
					localBatches++
					localRecords += int64(c.batchSize)
				default:
				}
			}
		}(w)
	}

	time.Sleep(c.warmup)
	close(measuring)
	measuredStart := time.Now()
	time.Sleep(c.duration)
	close(stop)
	wg.Wait()
	measured := time.Since(measuredStart)

	res := result{latencies: latencies, batches: batches, records: records, errors: errors.Load(), dup: dup.Load()}
	report(c, res, measured)
	return nil
}

func createRun(client *http.Client, c config) (int64, error) {
	payload, _ := json.Marshal(map[string]any{
		"platform":    "loadgen",
		"source_type": "sim",
		"config_json": map[string]any{"tool": "phare-loadgen", "stream": c.stream},
	})
	req, _ := http.NewRequest("POST", c.target+"/runs", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", c.apiKey)
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 201 {
		return 0, fmt.Errorf("create run: %d %s", resp.StatusCode, raw)
	}
	var out struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return 0, err
	}
	return out.ID, nil
}

func postBatch(client *http.Client, c config, runID int64, body []byte) (int, error) {
	req, err := http.NewRequest("POST", fmt.Sprintf("%s/runs/%d/%s", c.target, runID, c.stream), bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", c.apiKey)
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

func buildBatch(stream string, n int, rng *rand.Rand) []byte {
	records := make([]map[string]any, n)
	for i := range records {
		t := rng.Float64() * 1000
		if stream == "imu" {
			records[i] = map[string]any{
				"seq": i, "t": t,
				"ax": rng.NormFloat64(), "ay": rng.NormFloat64(), "az": 9.81 + rng.NormFloat64(),
				"gx": rng.NormFloat64(), "gy": rng.NormFloat64(), "gz": rng.NormFloat64(),
			}
			continue
		}
		records[i] = map[string]any{
			"seq": i, "t": t,
			"x": rng.NormFloat64(), "y": rng.NormFloat64(), "z": rng.NormFloat64(),
			"qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0,
		}
	}
	body, _ := json.Marshal(map[string]any{"batch_id": newUUID(rng), "records": records})
	return body
}

// newUUID builds a v4-shaped id from the worker's own rng: batch ids only have
// to be unique within this process, and crypto/rand would show up in the
// client-side latency being measured.
func newUUID(rng *rand.Rand) string {
	var b [16]byte
	rng.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func report(c config, res result, measured time.Duration) {
	sort.Slice(res.latencies, func(i, j int) bool { return res.latencies[i] < res.latencies[j] })
	pct := func(p float64) time.Duration {
		if len(res.latencies) == 0 {
			return 0
		}
		i := int(p * float64(len(res.latencies)))
		if i >= len(res.latencies) {
			i = len(res.latencies) - 1
		}
		return res.latencies[i]
	}
	secs := measured.Seconds()
	out := map[string]any{
		"label":         c.label,
		"target":        c.target,
		"stream":        c.stream,
		"concurrency":   c.concurrency,
		"batch_size":    c.batchSize,
		"duration_s":    secs,
		"batches":       res.batches,
		"records":       res.records,
		"batches_per_s": float64(res.batches) / secs,
		"records_per_s": float64(res.records) / secs,
		"errors":        res.errors,
		"p50_ms":        float64(pct(0.50).Microseconds()) / 1000,
		"p95_ms":        float64(pct(0.95).Microseconds()) / 1000,
		"p99_ms":        float64(pct(0.99).Microseconds()) / 1000,
		"max_ms":        float64(pct(1.0).Microseconds()) / 1000,
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
}
