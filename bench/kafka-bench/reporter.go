package main

import (
	"encoding/json"
	"fmt"
)

type ProduceResult struct {
	Mode          string  `json:"mode"`
	Target        string  `json:"target"`
	Records       int64   `json:"records"`
	DurationSec   float64 `json:"duration_sec"`
	RecordsPerSec float64 `json:"records_per_sec"`
	MBPerSec      float64 `json:"mb_per_sec"`
	LatencyP50us  float64 `json:"latency_p50_us"`
	LatencyP95us  float64 `json:"latency_p95_us"`
	LatencyP99us  float64 `json:"latency_p99_us"`
	LatencyP999us float64 `json:"latency_p999_us"`
}

type ConsumeResult struct {
	Mode          string  `json:"mode"`
	Target        string  `json:"target"`
	Records       int64   `json:"records"`
	DurationSec   float64 `json:"duration_sec"`
	RecordsPerSec float64 `json:"records_per_sec"`
	MBPerSec      float64 `json:"mb_per_sec"`
}

func printProduceResult(r ProduceResult) {
	// Human-readable
	fmt.Printf("\n--- Produce Results ---\n")
	fmt.Printf("Target:        %s\n", r.Target)
	fmt.Printf("Records:       %d\n", r.Records)
	fmt.Printf("Duration:      %.2fs\n", r.DurationSec)
	fmt.Printf("Throughput:    %.0f records/sec (%.1f MB/sec)\n", r.RecordsPerSec, r.MBPerSec)
	fmt.Printf("Latency p50:   %.0f µs\n", r.LatencyP50us)
	fmt.Printf("Latency p95:   %.0f µs\n", r.LatencyP95us)
	fmt.Printf("Latency p99:   %.0f µs\n", r.LatencyP99us)
	fmt.Printf("Latency p99.9: %.0f µs\n", r.LatencyP999us)

	// JSON on last line for automated collection
	data, _ := json.Marshal(r)
	fmt.Printf("\n%s\n", string(data))
}

func printConsumeResult(r ConsumeResult) {
	// Human-readable
	fmt.Printf("\n--- Consume Results ---\n")
	fmt.Printf("Target:     %s\n", r.Target)
	fmt.Printf("Records:    %d\n", r.Records)
	fmt.Printf("Duration:   %.2fs\n", r.DurationSec)
	fmt.Printf("Throughput: %.0f records/sec (%.1f MB/sec)\n", r.RecordsPerSec, r.MBPerSec)

	// JSON on last line
	data, _ := json.Marshal(r)
	fmt.Printf("\n%s\n", string(data))
}
