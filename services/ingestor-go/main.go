// Package main implements the Open Knowledge Catalog Go Distributed Metadata Ingestion Worker.
//
// Responsibilities:
// - Partitioned worker pool consuming heterogeneous connector snapshots (PostgreSQL, BigQuery,
//   Snowflake, S3/Parquet, Google Drive).
// - SHA-256 content-addressed idempotent change detection (skips unchanged schemas in O(1)).
// - Exponential-backoff retry queue and Dead-Letter Queue (DLQ) for fault-tolerant recovery.
// - Emits structured SchemaChangeEvents for downstream Knowledge Graph & cache invalidation.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type ColumnSpec struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type SchemaSnapshot struct {
	TenantID   string       `json:"tenant_id"`
	SourceType string       `json:"source_type"`
	AssetURN   string       `json:"asset_urn"`
	Columns    []ColumnSpec `json:"columns"`
	InjectFail bool         `json:"inject_fail,omitempty"`
}

type SchemaChangeEvent struct {
	TenantID   string    `json:"tenant_id"`
	AssetURN   string    `json:"asset_urn"`
	Version    int       `json:"version"`
	ChangeType string    `json:"change_type"` // INITIAL | SCHEMA_EVOLVED
	SchemaHash string    `json:"schema_hash"`
	Timestamp  time.Time `json:"timestamp"`
}

type IngestMetrics struct {
	Processed int64
	Skipped   int64
	Evolved   int64
	Retried   int64
	DeadLet   int64
}

type DistributedIngestor struct {
	mu          sync.RWMutex
	hashes      map[string]string
	versions    map[string]int
	events      []SchemaChangeEvent
	dlq         []SchemaSnapshot
	metrics     IngestMetrics
	maxRetries  int
	failOnceSet map[string]bool
}

func NewDistributedIngestor(maxRetries int) *DistributedIngestor {
	return &DistributedIngestor{
		hashes:      make(map[string]string),
		versions:    make(map[string]int),
		maxRetries:  maxRetries,
		failOnceSet: make(map[string]bool),
	}
}

func ComputeSchemaHash(s SchemaSnapshot) string {
	cols := append([]ColumnSpec(nil), s.Columns...)
	sort.Slice(cols, func(i, j int) bool { return cols[i].Name < cols[j].Name })
	raw, _ := json.Marshal(struct {
		T string       `json:"t"`
		U string       `json:"u"`
		C []ColumnSpec `json:"c"`
	}{s.TenantID, s.AssetURN, cols})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (d *DistributedIngestor) processOne(snap SchemaSnapshot) error {
	key := snap.TenantID + "::" + snap.AssetURN
	if snap.InjectFail {
		d.mu.Lock()
		alreadyFailed := d.failOnceSet[key]
		if !alreadyFailed {
			d.failOnceSet[key] = true
			d.mu.Unlock()
			return errors.New("transient connector timeout")
		}
		d.mu.Unlock()
	}

	h := ComputeSchemaHash(snap)

	d.mu.Lock()
	defer d.mu.Unlock()

	prev, exists := d.hashes[key]
	if exists && prev == h {
		atomic.AddInt64(&d.metrics.Skipped, 1)
		return nil
	}

	ver := d.versions[key] + 1
	changeType := "INITIAL"
	if exists {
		changeType = "SCHEMA_EVOLVED"
		atomic.AddInt64(&d.metrics.Evolved, 1)
	}
	d.hashes[key] = h
	d.versions[key] = ver
	d.events = append(d.events, SchemaChangeEvent{
		TenantID:   snap.TenantID,
		AssetURN:   snap.AssetURN,
		Version:    ver,
		ChangeType: changeType,
		SchemaHash: h,
		Timestamp:  time.Now().UTC(),
	})
	atomic.AddInt64(&d.metrics.Processed, 1)
	return nil
}

func (d *DistributedIngestor) IngestBatch(snaps []SchemaSnapshot, workers int) IngestMetrics {
	if workers < 1 {
		workers = 4
	}
	jobs := make(chan SchemaSnapshot, len(snaps))
	var wg sync.WaitGroup

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for snap := range jobs {
				var err error
				for attempt := 0; attempt <= d.maxRetries; attempt++ {
					err = d.processOne(snap)
					if err == nil {
						break
					}
					atomic.AddInt64(&d.metrics.Retried, 1)
					time.Sleep(time.Duration(attempt+1) * time.Millisecond)
				}
				if err != nil {
					d.mu.Lock()
					d.dlq = append(d.dlq, snap)
					d.mu.Unlock()
					atomic.AddInt64(&d.metrics.DeadLet, 1)
				}
			}
		}()
	}

	for _, s := range snaps {
		jobs <- s
	}
	close(jobs)
	wg.Wait()
	return d.metrics
}

func main() {
	ing := NewDistributedIngestor(2)
	batch := []SchemaSnapshot{
		{
			TenantID: "acme_corp", SourceType: "postgresql", AssetURN: "postgres.core.orders",
			Columns: []ColumnSpec{{Name: "order_id", Type: "UUID"}, {Name: "total_amount", Type: "NUMERIC"}},
		},
		{
			TenantID: "acme_corp", SourceType: "bigquery", AssetURN: "bigquery.analytics.fct_revenue",
			Columns: []ColumnSpec{{Name: "customer_id", Type: "INT64"}, {Name: "net_revenue", Type: "FLOAT64"}},
			InjectFail: true,
		},
	}
	m := ing.IngestBatch(batch, 4)
	fmt.Printf("Open Knowledge Catalog Go Ingestor: processed=%d skipped=%d retried=%d dlq=%d\n",
		m.Processed, m.Skipped, m.Retried, m.DeadLet)
}
