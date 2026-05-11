// Package benchmarks runs YCSB-style point-write / point-read workloads
// against a running Nimbus-KV cluster.
//
// Run against a local single node:
//
//   go run ./benchmarks -addr http://localhost:7070 -ops 100000 -workload mixed
//
// Run against the docker-compose cluster:
//
//   go run ./benchmarks -addr http://localhost:7071 -ops 100000 -workload write
package main

import (
	"bytes"
	"crypto/rand"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type latencies struct {
	mu sync.Mutex
	ns []int64
}

func (l *latencies) add(d time.Duration) {
	l.mu.Lock()
	l.ns = append(l.ns, d.Nanoseconds())
	l.mu.Unlock()
}

func (l *latencies) summary() (p50, p99 time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.ns) == 0 {
		return 0, 0
	}
	sort.Slice(l.ns, func(i, j int) bool { return l.ns[i] < l.ns[j] })
	p50 = time.Duration(l.ns[len(l.ns)*50/100])
	p99 = time.Duration(l.ns[len(l.ns)*99/100])
	return
}

func main() {
	addr := flag.String("addr", "http://localhost:7070", "server base URL")
	ops := flag.Int("ops", 10000, "total operations")
	conc := flag.Int("concurrency", 32, "concurrent workers")
	workload := flag.String("workload", "mixed", "write | read | mixed (80/20)")
	valueSize := flag.Int("value", 256, "value size in bytes")
	flag.Parse()

	value := make([]byte, *valueSize)
	rand.Read(value)

	// Pre-load some keys so reads have data to hit.
	preload := *ops
	if preload > 50000 {
		preload = 50000
	}
	fmt.Printf("preloading %d keys…\n", preload)
	loadKeys(*addr, preload, value)

	client := &http.Client{Timeout: 5 * time.Second}
	lat := &latencies{}
	var done atomic.Int64

	start := time.Now()
	var wg sync.WaitGroup
	perWorker := *ops / *conc
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				key := fmt.Sprintf("k-%d-%d", workerID, i%preload)
				op := chooseOp(*workload, i)
				t0 := time.Now()
				do(client, *addr, op, key, value)
				lat.add(time.Since(t0))
				done.Add(1)
			}
		}(w)
	}
	wg.Wait()
	total := done.Load()
	elapsed := time.Since(start)
	p50, p99 := lat.summary()

	fmt.Printf("\nworkload=%s  ops=%d  concurrency=%d\n", *workload, total, *conc)
	fmt.Printf("throughput: %d ops/s\n", int64(float64(total)/elapsed.Seconds()))
	fmt.Printf("p50: %v\np99: %v\n", p50, p99)
}

func loadKeys(addr string, n int, value []byte) {
	client := &http.Client{Timeout: 5 * time.Second}
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("preload-%d", i)
		req, _ := http.NewRequest(http.MethodPut, addr+"/kv/"+key, bytes.NewReader(value))
		resp, err := client.Do(req)
		if err != nil {
			continue
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}

type opType int

const (
	opPut opType = iota
	opGet
)

func chooseOp(mode string, i int) opType {
	switch mode {
	case "write":
		return opPut
	case "read":
		return opGet
	case "mixed":
		if i%5 == 0 {
			return opPut
		}
		return opGet
	}
	return opGet
}

func do(client *http.Client, addr string, op opType, key string, value []byte) {
	var req *http.Request
	switch op {
	case opPut:
		req, _ = http.NewRequest(http.MethodPut, addr+"/kv/"+key, bytes.NewReader(value))
	case opGet:
		req, _ = http.NewRequest(http.MethodGet, addr+"/kv/"+key, nil)
	}
	resp, err := client.Do(req)
	if err != nil {
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}
