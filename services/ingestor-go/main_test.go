package main

import "testing"

func TestIdempotentIncrementalIngestionAndSchemaEvolution(t *testing.T) {
	ing := NewDistributedIngestor(2)
	s1 := SchemaSnapshot{
		TenantID: "acme_corp", SourceType: "postgresql", AssetURN: "postgres.core.orders",
		Columns: []ColumnSpec{{Name: "order_id", Type: "UUID"}, {Name: "total_amount", Type: "NUMERIC"}},
	}

	// First pass: INITIAL
	m1 := ing.IngestBatch([]SchemaSnapshot{s1}, 2)
	if m1.Processed != 1 || m1.Skipped != 0 {
		t.Fatalf("expected 1 processed, 0 skipped; got %+v", m1)
	}

	// Second identical pass: idempotent O(1) skip
	m2 := ing.IngestBatch([]SchemaSnapshot{s1}, 2)
	if m2.Skipped != 1 {
		t.Fatalf("expected 1 skipped on idempotent re-ingest; got %+v", m2)
	}

	// Third pass: schema evolution (rename total_amount -> gross_amount)
	s2 := s1
	s2.Columns = []ColumnSpec{{Name: "order_id", Type: "UUID"}, {Name: "gross_amount", Type: "NUMERIC"}}
	m3 := ing.IngestBatch([]SchemaSnapshot{s2}, 2)
	if m3.Evolved != 1 || ing.versions["acme_corp::postgres.core.orders"] != 2 {
		t.Fatalf("expected schema evolution to v2; got %+v", m3)
	}
}

func TestRetryQueueRecovery(t *testing.T) {
	ing := NewDistributedIngestor(2)
	s := SchemaSnapshot{
		TenantID: "acme_corp", SourceType: "snowflake", AssetURN: "snowflake.fin.ledger",
		Columns:    []ColumnSpec{{Name: "tx_id", Type: "VARCHAR"}},
		InjectFail: true,
	}
	m := ing.IngestBatch([]SchemaSnapshot{s}, 2)
	if m.Retried < 1 || m.Processed != 1 || m.DeadLet != 0 {
		t.Fatalf("expected transient failure recovery via retry queue; got %+v", m)
	}
}
