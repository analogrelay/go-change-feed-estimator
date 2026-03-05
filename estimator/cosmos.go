package estimator

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// CosmosClient provides low-level access to Cosmos DB via the REST API.
type CosmosClient struct {
	endpoint   string
	key        []byte
	database   string
	httpClient *http.Client
}

// PartitionKeyRange represents a Cosmos DB physical partition key range.
type PartitionKeyRange struct {
	ID      string `json:"id"`
	MinInc  string `json:"minInclusive"`
	MaxExcl string `json:"maxExclusive"`
}

// ChangeFeedResponse holds the result of a single change feed read.
type ChangeFeedResponse struct {
	StatusCode   int
	SessionToken string
	Items        []json.RawMessage
}

// NewCosmosClient creates a new Cosmos DB REST API client.
func NewCosmosClient(endpoint, masterKey, database string) (*CosmosClient, error) {
	key, err := base64.StdEncoding.DecodeString(masterKey)
	if err != nil {
		return nil, fmt.Errorf("decoding master key: %w", err)
	}
	endpoint = strings.TrimRight(endpoint, "/")
	return &CosmosClient{
		endpoint:   endpoint,
		key:        key,
		database:   database,
		httpClient: &http.Client{Timeout: 30 * time.Second},
	}, nil
}

// generateAuthToken creates the authorization header value for a Cosmos DB REST request.
// Format: type={typeoftoken}&ver={tokenversion}&sig={hashsignature}
// The signature is HMAC-SHA256 of: {verb}\n{resourceType}\n{resourceLink}\n{date}\n\n
func (c *CosmosClient) generateAuthToken(verb, resourceType, resourceLink, date string) string {
	payload := fmt.Sprintf("%s\n%s\n%s\n%s\n\n",
		strings.ToLower(verb),
		strings.ToLower(resourceType),
		resourceLink,
		strings.ToLower(date),
	)

	mac := hmac.New(sha256.New, c.key)
	mac.Write([]byte(payload))
	signature := base64.StdEncoding.EncodeToString(mac.Sum(nil))

	return url.QueryEscape(fmt.Sprintf("type=master&ver=1.0&sig=%s", signature))
}

func (c *CosmosClient) buildBaseHeaders(verb, resourceType, resourceLink string) (http.Header, string) {
	date := time.Now().UTC().Format(http.TimeFormat)
	authToken := c.generateAuthToken(verb, resourceType, resourceLink, date)

	h := http.Header{}
	h.Set("Authorization", authToken)
	h.Set("x-ms-date", date)
	h.Set("x-ms-version", "2018-12-31")
	return h, date
}

// resourceLink returns the path for database/collection/doc addressing.
func (c *CosmosClient) collResourceLink(container string) string {
	return fmt.Sprintf("dbs/%s/colls/%s", c.database, container)
}

func (c *CosmosClient) docsURL(container string) string {
	return fmt.Sprintf("%s/%s/docs", c.endpoint, c.collResourceLink(container))
}

// QueryDocuments executes a SQL query against a container and returns raw JSON documents.
func (c *CosmosClient) QueryDocuments(ctx context.Context, container, query string) ([]json.RawMessage, error) {
	resourceLink := c.collResourceLink(container)
	headers, _ := c.buildBaseHeaders("POST", "docs", resourceLink)
	headers.Set("Content-Type", "application/query+json")
	headers.Set("x-ms-documentdb-isquery", "True")
	headers.Set("x-ms-documentdb-query-enablecrosspartition", "True")

	body := fmt.Sprintf(`{"query":"%s"}`, query)
	req, err := http.NewRequestWithContext(ctx, "POST", c.docsURL(container), strings.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("creating query request: %w", err)
	}
	req.Header = headers

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("executing query: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading query response: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("query failed with status %d: %s", resp.StatusCode, string(respBody))
	}

	var result struct {
		Documents []json.RawMessage `json:"Documents"`
	}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("parsing query response: %w", err)
	}

	return result.Documents, nil
}

// ReadChangeFeed reads one page of the change feed for a specific partition key range.
// It requests maxItemCount=1 to match the .NET/Java SDK estimator pattern.
func (c *CosmosClient) ReadChangeFeed(ctx context.Context, container, partitionKeyRangeID, continuationToken string) (*ChangeFeedResponse, error) {
	resourceLink := c.collResourceLink(container)
	headers, _ := c.buildBaseHeaders("GET", "docs", resourceLink)
	headers.Set("A-IM", "Incremental feed")
	headers.Set("x-ms-documentdb-partitionkeyrangeid", partitionKeyRangeID)
	headers.Set("x-ms-max-item-count", "1")

	if continuationToken != "" {
		headers.Set("If-None-Match", continuationToken)
	}

	req, err := http.NewRequestWithContext(ctx, "GET", c.docsURL(container), nil)
	if err != nil {
		return nil, fmt.Errorf("creating change feed request: %w", err)
	}
	req.Header = headers

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("reading change feed: %w", err)
	}
	defer resp.Body.Close()

	cfResp := &ChangeFeedResponse{
		StatusCode:   resp.StatusCode,
		SessionToken: resp.Header.Get("x-ms-session-token"),
	}

	if resp.StatusCode == http.StatusNotModified {
		return cfResp, nil
	}

	if resp.StatusCode == http.StatusGone {
		return cfResp, nil
	}

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading change feed response body: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("change feed request failed with status %d: %s", resp.StatusCode, string(respBody))
	}

	var result struct {
		Documents []json.RawMessage `json:"Documents"`
	}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("parsing change feed response: %w", err)
	}
	cfResp.Items = result.Documents

	return cfResp, nil
}

// GetPartitionKeyRanges fetches the current partition key ranges for a container.
func (c *CosmosClient) GetPartitionKeyRanges(ctx context.Context, container string) ([]PartitionKeyRange, error) {
	collLink := c.collResourceLink(container)
	pkrURL := fmt.Sprintf("%s/%s/pkranges", c.endpoint, collLink)

	headers, _ := c.buildBaseHeaders("GET", "pkranges", collLink)
	headers.Set("Content-Type", "application/json")

	req, err := http.NewRequestWithContext(ctx, "GET", pkrURL, nil)
	if err != nil {
		return nil, fmt.Errorf("creating pkranges request: %w", err)
	}
	req.Header = headers

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetching pkranges: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading pkranges response: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("pkranges request failed with status %d: %s", resp.StatusCode, string(respBody))
	}

	var result struct {
		Ranges []PartitionKeyRange `json:"PartitionKeyRanges"`
	}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("parsing pkranges response: %w", err)
	}

	return result.Ranges, nil
}

// ExtractLsnFromSessionToken parses a session token and extracts the LSN.
// Session token format: "{pkRangeId}:{lsn}" or "{pkRangeId}:{localLsn}#{globalLsn}"
// Matches the logic in both .NET SDK (ChangeFeedEstimatorIterator.ExtractLsnFromSessionToken)
// and Java SDK (IncrementalChangeFeedProcessorImpl).
func ExtractLsnFromSessionToken(sessionToken string) string {
	if sessionToken == "" {
		return ""
	}

	colonIdx := strings.IndexByte(sessionToken, ':')
	if colonIdx < 0 {
		return sessionToken
	}
	parsed := sessionToken[colonIdx+1:]

	segments := strings.Split(parsed, "#")
	if len(segments) >= 2 {
		return segments[1] // Global LSN
	}
	return segments[0]
}
