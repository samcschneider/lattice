package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

func runProduce(cfg ProduceConfig) {
	brokers := strings.Split(cfg.Brokers, ",")

	// Batch-size sanity check: franz-go treats BatchSize as max bytes per batch.
	// If it's smaller than a single record + framing overhead, no records will fit.
	minBatch := cfg.RecordSize + 512
	if cfg.BatchSize < minBatch {
		fmt.Printf("WARNING: --batch-size %d is too small for --record-size %d (need >= %d bytes for record + RecordBatch framing)\n",
			cfg.BatchSize, cfg.RecordSize, minBatch)
		fmt.Printf("  Note: --batch-size is bytes (not record count). Clamping to %d.\n", minBatch)
		cfg.BatchSize = minBatch
	}

	// Pre-generate payload
	payload := make([]byte, cfg.RecordSize)
	rand.Read(payload)

	recordsPerProducer := cfg.NumRecords / cfg.Producers
	remainder := cfg.NumRecords % cfg.Producers

	var wg sync.WaitGroup
	var totalRecords atomic.Int64
	histograms := make([]*hdrhistogram.Histogram, cfg.Producers)

	start := time.Now()

	for i := 0; i < cfg.Producers; i++ {
		count := recordsPerProducer
		if i < remainder {
			count++
		}

		histograms[i] = hdrhistogram.New(1, 60000000, 3) // 1µs to 60s, 3 sig figs

		wg.Add(1)
		go func(producerID int, numRecs int, hist *hdrhistogram.Histogram) {
			defer wg.Done()

			acks := kgo.LeaderAck()
			switch cfg.Acks {
			case -1:
				acks = kgo.AllISRAcks()
			case 0:
				acks = kgo.NoAck()
			}

			opts := []kgo.Opt{
				kgo.SeedBrokers(brokers...),
				kgo.DefaultProduceTopic(cfg.Topic),
				kgo.RequiredAcks(acks),
				kgo.ProducerBatchMaxBytes(int32(cfg.BatchSize)),
				kgo.ProducerLinger(time.Duration(cfg.LingerMs) * time.Millisecond),
				kgo.MaxBufferedRecords(100000),
				kgo.DisableIdempotentWrite(),
				kgo.ProducerBatchCompression(kgo.NoCompression()),
			}

			client, err := kgo.NewClient(opts...)
			if err != nil {
				fmt.Printf("Producer %d: failed to create client: %v\n", producerID, err)
				return
			}
			defer client.Close()

			ctx := context.Background()
			var pwg sync.WaitGroup

			for j := 0; j < numRecs; j++ {
				rec := &kgo.Record{
					Value: payload,
				}

				sendTime := time.Now()
				pwg.Add(1)
				client.Produce(ctx, rec, func(r *kgo.Record, err error) {
					defer pwg.Done()
					if err != nil {
						fmt.Printf("Producer %d: produce error: %v\n", producerID, err)
						return
					}
					_ = r
					latency := time.Since(sendTime).Microseconds()
					hist.RecordValue(latency)
					totalRecords.Add(1)
				})
			}

			pwg.Wait()
		}(i, count, histograms[i])
	}

	wg.Wait()
	elapsed := time.Since(start)

	// Merge histograms
	merged := hdrhistogram.New(1, 60000000, 3)
	for _, h := range histograms {
		merged.Merge(h)
	}

	total := totalRecords.Load()
	result := ProduceResult{
		Mode:          "produce",
		Target:        cfg.Brokers,
		Records:       total,
		DurationSec:   elapsed.Seconds(),
		RecordsPerSec: float64(total) / elapsed.Seconds(),
		MBPerSec:      float64(total) * float64(cfg.RecordSize) / elapsed.Seconds() / 1048576,
		LatencyP50us:  float64(merged.ValueAtPercentile(50)),
		LatencyP95us:  float64(merged.ValueAtPercentile(95)),
		LatencyP99us:  float64(merged.ValueAtPercentile(99)),
		LatencyP999us: float64(merged.ValueAtPercentile(99.9)),
	}

	printProduceResult(result)
}
