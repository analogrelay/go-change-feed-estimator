package estimator

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
)

// PartitionLag represents the estimated lag for a single physical partition.
type PartitionLag struct {
	LeaseToken   string // Partition key range ID
	Owner        string // Processor instance that owns this lease
	EstimatedLag int64  // Estimated items behind (-1 = unknown/split)
}

// EstimationResult represents the complete estimation across all partitions.
type EstimationResult struct {
	Format     LeaseFormat
	Partitions []PartitionLag
	TotalLag   int64 // Sum of non-negative partition lags
}

// Estimator estimates change feed processor lag by comparing session token LSNs
// with processor continuation tokens. This matches the algorithm used by both the
// .NET SDK (ChangeFeedEstimatorIterator) and Java SDK (IncrementalChangeFeedProcessorImpl).
type Estimator struct {
	client         *CosmosClient
	dataContainer  string
	leaseContainer string
}

// NewEstimator creates a new Estimator.
func NewEstimator(client *CosmosClient, dataContainer, leaseContainer string) *Estimator {
	return &Estimator{
		client:         client,
		dataContainer:  dataContainer,
		leaseContainer: leaseContainer,
	}
}

// Estimate reads lease documents and calculates per-partition lag.
// On detecting a partition split (410 Gone), it re-reads leases and retries once.
func (e *Estimator) Estimate(ctx context.Context) (*EstimationResult, error) {
	result, splitDetected, err := e.estimateOnce(ctx)
	if err != nil {
		return nil, err
	}

	if splitDetected {
		log.Println("Split/merge detected, re-reading leases...")
		result, _, err = e.estimateOnce(ctx)
		if err != nil {
			return nil, err
		}
	}

	return result, nil
}

func (e *Estimator) estimateOnce(ctx context.Context) (*EstimationResult, bool, error) {
	rawDocs, err := e.client.QueryDocuments(ctx, e.leaseContainer, "SELECT * FROM c")
	if err != nil {
		return nil, false, fmt.Errorf("querying lease container: %w", err)
	}

	leases, format, err := ParseLeases(rawDocs)
	if err != nil {
		return nil, false, fmt.Errorf("parsing leases: %w", err)
	}

	result := &EstimationResult{
		Format: format,
	}

	splitDetected := false
	for _, lease := range leases {
		lag, isSplit, err := e.estimatePartitionLag(ctx, lease)
		if err != nil {
			return nil, false, fmt.Errorf("estimating lag for partition %s: %w", lease.LeaseToken, err)
		}
		if isSplit {
			splitDetected = true
		}

		result.Partitions = append(result.Partitions, lag)
		if lag.EstimatedLag > 0 {
			result.TotalLag += lag.EstimatedLag
		}
	}

	return result, splitDetected, nil
}

// estimatePartitionLag calculates the lag for a single partition.
// Algorithm (matching .NET/Java SDKs):
//  1. Read change feed with maxItemCount=1 starting from the lease's continuation token
//  2. Extract latest LSN from session token
//  3. If items present: lag = sessionLSN - firstItem._lsn + 1
//  4. If no items (304): lag = 0 (caught up)
//  5. If 410 Gone: report lag = -1 (split/merge)
func (e *Estimator) estimatePartitionLag(ctx context.Context, lease LeaseDocument) (PartitionLag, bool, error) {
	result := PartitionLag{
		LeaseToken: lease.LeaseToken,
		Owner:      lease.Owner,
	}

	cfResp, err := e.client.ReadChangeFeed(ctx, e.dataContainer, lease.LeaseToken, lease.ContinuationToken)
	if err != nil {
		return result, false, err
	}

	// Partition split/merge — the partition key range no longer exists
	if cfResp.StatusCode == http.StatusGone {
		result.EstimatedLag = -1
		return result, true, nil
	}

	sessionLSN, err := parseLSN(ExtractLsnFromSessionToken(cfResp.SessionToken))
	if err != nil {
		return result, false, fmt.Errorf("parsing session token LSN: %w", err)
	}

	// No items — processor is caught up
	if cfResp.StatusCode == http.StatusNotModified || len(cfResp.Items) == 0 {
		result.EstimatedLag = 0
		return result, false, nil
	}

	firstItemLSN, err := extractItemLSN(cfResp.Items[0])
	if err != nil {
		return result, false, fmt.Errorf("extracting _lsn from first item: %w", err)
	}

	lag := sessionLSN - firstItemLSN + 1
	if lag < 0 {
		lag = 0
	}
	result.EstimatedLag = lag

	return result, false, nil
}

func extractItemLSN(item json.RawMessage) (int64, error) {
	var doc struct {
		LSN json.Number `json:"_lsn"`
	}
	if err := json.Unmarshal(item, &doc); err != nil {
		return 0, fmt.Errorf("parsing item: %w", err)
	}
	return doc.LSN.Int64()
}

func parseLSN(s string) (int64, error) {
	if s == "" {
		return 0, nil
	}
	return strconv.ParseInt(s, 10, 64)
}
