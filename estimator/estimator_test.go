package estimator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

// mockChangeFeedServer creates an httptest.Server that simulates Cosmos DB responses.
func mockChangeFeedServer(t *testing.T, handlers map[string]http.HandlerFunc) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for pattern, handler := range handlers {
			if r.URL.Path == pattern || (pattern == "" && r.URL.Path != "") {
				handler(w, r)
				return
			}
		}
		t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}))
}

func TestEstimatePartitionLag_WithItems(t *testing.T) {
	// Simulate a partition with items remaining (lag > 0)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("A-IM") == "Incremental feed" {
			w.Header().Set("x-ms-session-token", "0:0#200")
			w.WriteHeader(http.StatusOK)
			resp := map[string]interface{}{
				"Documents": []map[string]interface{}{
					{"id": "doc1", "_lsn": 150},
				},
			}
			json.NewEncoder(w).Encode(resp)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	client, err := NewCosmosClient(server.URL, "dGVzdGtleQ==", "testdb")
	if err != nil {
		t.Fatal(err)
	}

	est := NewEstimator(client, "data", "leases")
	lease := LeaseDocument{
		LeaseToken:        "0",
		ContinuationToken: `"100"`,
		Owner:             "host1",
	}

	lag, isSplit, err := est.estimatePartitionLag(context.Background(), lease)
	if err != nil {
		t.Fatalf("estimatePartitionLag failed: %v", err)
	}
	if isSplit {
		t.Error("expected isSplit=false")
	}
	// lag = sessionLSN(200) - firstItem._lsn(150) + 1 = 51
	if lag.EstimatedLag != 51 {
		t.Errorf("expected lag=51, got %d", lag.EstimatedLag)
	}
}

func TestEstimatePartitionLag_CaughtUp(t *testing.T) {
	// Simulate a partition that is caught up (304 Not Modified)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("A-IM") == "Incremental feed" {
			w.Header().Set("x-ms-session-token", "0:0#500")
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	client, err := NewCosmosClient(server.URL, "dGVzdGtleQ==", "testdb")
	if err != nil {
		t.Fatal(err)
	}

	est := NewEstimator(client, "data", "leases")
	lease := LeaseDocument{
		LeaseToken:        "0",
		ContinuationToken: `"500"`,
		Owner:             "host1",
	}

	lag, isSplit, err := est.estimatePartitionLag(context.Background(), lease)
	if err != nil {
		t.Fatalf("estimatePartitionLag failed: %v", err)
	}
	if isSplit {
		t.Error("expected isSplit=false")
	}
	if lag.EstimatedLag != 0 {
		t.Errorf("expected lag=0, got %d", lag.EstimatedLag)
	}
}

func TestEstimatePartitionLag_PartitionGone(t *testing.T) {
	// Simulate a partition split (410 Gone)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("A-IM") == "Incremental feed" {
			w.Header().Set("x-ms-session-token", "0:0#100")
			w.WriteHeader(http.StatusGone)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	client, err := NewCosmosClient(server.URL, "dGVzdGtleQ==", "testdb")
	if err != nil {
		t.Fatal(err)
	}

	est := NewEstimator(client, "data", "leases")
	lease := LeaseDocument{
		LeaseToken:        "0",
		ContinuationToken: `"50"`,
		Owner:             "host1",
	}

	lag, isSplit, err := est.estimatePartitionLag(context.Background(), lease)
	if err != nil {
		t.Fatalf("estimatePartitionLag failed: %v", err)
	}
	if !isSplit {
		t.Error("expected isSplit=true")
	}
	if lag.EstimatedLag != -1 {
		t.Errorf("expected lag=-1, got %d", lag.EstimatedLag)
	}
}

func TestEstimate_FullFlow(t *testing.T) {
	// Full flow: query lease container → read change feed → return results
	callCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Lease container query
		if r.Method == "POST" && r.Header.Get("x-ms-documentdb-isquery") == "True" {
			resp := map[string]interface{}{
				"Documents": []map[string]interface{}{
					{
						"id":                "lease-1",
						"LeaseToken":        "0",
						"ContinuationToken": `"100"`,
						"Owner":             "host1",
					},
					{
						"id":                "lease-2",
						"LeaseToken":        "1",
						"ContinuationToken": `"200"`,
						"Owner":             "host2",
					},
				},
			}
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(resp)
			return
		}

		// Change feed requests
		if r.Header.Get("A-IM") == "Incremental feed" {
			callCount++
			pkRange := r.Header.Get("x-ms-documentdb-partitionkeyrangeid")
			switch pkRange {
			case "0":
				w.Header().Set("x-ms-session-token", "0:0#300")
				w.WriteHeader(http.StatusOK)
				resp := map[string]interface{}{
					"Documents": []map[string]interface{}{
						{"id": "doc1", "_lsn": 150},
					},
				}
				json.NewEncoder(w).Encode(resp)
			case "1":
				w.Header().Set("x-ms-session-token", "1:0#500")
				w.WriteHeader(http.StatusNotModified)
			default:
				t.Errorf("unexpected partition key range: %s", pkRange)
				w.WriteHeader(http.StatusNotFound)
			}
			return
		}

		t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	client, err := NewCosmosClient(server.URL, "dGVzdGtleQ==", "testdb")
	if err != nil {
		t.Fatal(err)
	}

	est := NewEstimator(client, "data", "leases")
	result, err := est.Estimate(context.Background())
	if err != nil {
		t.Fatalf("Estimate failed: %v", err)
	}

	if result.Format != FormatJava {
		t.Errorf("expected format=%q, got %q", FormatJava, result.Format)
	}

	if len(result.Partitions) != 2 {
		t.Fatalf("expected 2 partitions, got %d", len(result.Partitions))
	}

	// Partition 0: lag = 300 - 150 + 1 = 151
	p0 := findPartition(result.Partitions, "0")
	if p0 == nil {
		t.Fatal("partition 0 not found")
	}
	if p0.EstimatedLag != 151 {
		t.Errorf("partition 0: expected lag=151, got %d", p0.EstimatedLag)
	}

	// Partition 1: caught up, lag = 0
	p1 := findPartition(result.Partitions, "1")
	if p1 == nil {
		t.Fatal("partition 1 not found")
	}
	if p1.EstimatedLag != 0 {
		t.Errorf("partition 1: expected lag=0, got %d", p1.EstimatedLag)
	}

	// Total = 151
	if result.TotalLag != 151 {
		t.Errorf("expected total lag=151, got %d", result.TotalLag)
	}

	if callCount != 2 {
		t.Errorf("expected 2 change feed requests, got %d", callCount)
	}
}

func TestEstimate_SplitRetry(t *testing.T) {
	// First call returns 410 for partition 0, second call has updated leases
	attempt := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && r.Header.Get("x-ms-documentdb-isquery") == "True" {
			attempt++
			if attempt == 1 {
				// First read: old lease with stale partition
				resp := map[string]interface{}{
					"Documents": []map[string]interface{}{
						{
							"id":                "lease-old",
							"LeaseToken":        "0",
							"ContinuationToken": `"50"`,
							"Owner":             "host1",
						},
					},
				}
				w.WriteHeader(http.StatusOK)
				json.NewEncoder(w).Encode(resp)
			} else {
				// Second read: still has stale lease (processor hasn't updated yet)
				resp := map[string]interface{}{
					"Documents": []map[string]interface{}{
						{
							"id":                "lease-old",
							"LeaseToken":        "0",
							"ContinuationToken": `"50"`,
							"Owner":             "host1",
						},
					},
				}
				w.WriteHeader(http.StatusOK)
				json.NewEncoder(w).Encode(resp)
			}
			return
		}

		if r.Header.Get("A-IM") == "Incremental feed" {
			w.Header().Set("x-ms-session-token", "0:0#100")
			w.WriteHeader(http.StatusGone)
			return
		}

		fmt.Fprintf(w, "unexpected: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	client, err := NewCosmosClient(server.URL, "dGVzdGtleQ==", "testdb")
	if err != nil {
		t.Fatal(err)
	}

	est := NewEstimator(client, "data", "leases")
	result, err := est.Estimate(context.Background())
	if err != nil {
		t.Fatalf("Estimate failed: %v", err)
	}

	// Should have retried, and still report -1 since partition is still gone
	if len(result.Partitions) != 1 {
		t.Fatalf("expected 1 partition, got %d", len(result.Partitions))
	}
	if result.Partitions[0].EstimatedLag != -1 {
		t.Errorf("expected lag=-1, got %d", result.Partitions[0].EstimatedLag)
	}
}

func findPartition(partitions []PartitionLag, token string) *PartitionLag {
	for i := range partitions {
		if partitions[i].LeaseToken == token {
			return &partitions[i]
		}
	}
	return nil
}
