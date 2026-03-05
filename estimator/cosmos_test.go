package estimator

import (
	"testing"
)

func TestExtractLsnFromSessionToken_SimpleFormat(t *testing.T) {
	// Format: {pkRangeId}:{lsn}
	got := ExtractLsnFromSessionToken("0:123")
	if got != "123" {
		t.Errorf("ExtractLsnFromSessionToken(\"0:123\") = %q, want \"123\"", got)
	}
}

func TestExtractLsnFromSessionToken_GlobalLSN(t *testing.T) {
	// Format: {pkRangeId}:{localLsn}#{globalLsn}
	got := ExtractLsnFromSessionToken("0:1#100#2")
	if got != "100" {
		t.Errorf("ExtractLsnFromSessionToken(\"0:1#100#2\") = %q, want \"100\"", got)
	}
}

func TestExtractLsnFromSessionToken_TwoSegments(t *testing.T) {
	got := ExtractLsnFromSessionToken("5:42#999")
	if got != "999" {
		t.Errorf("ExtractLsnFromSessionToken(\"5:42#999\") = %q, want \"999\"", got)
	}
}

func TestExtractLsnFromSessionToken_Empty(t *testing.T) {
	got := ExtractLsnFromSessionToken("")
	if got != "" {
		t.Errorf("ExtractLsnFromSessionToken(\"\") = %q, want \"\"", got)
	}
}

func TestExtractLsnFromSessionToken_NoColon(t *testing.T) {
	got := ExtractLsnFromSessionToken("justanumber")
	if got != "justanumber" {
		t.Errorf("ExtractLsnFromSessionToken(\"justanumber\") = %q, want \"justanumber\"", got)
	}
}

func TestGenerateAuthToken(t *testing.T) {
	// Verify the auth token generation produces a non-empty, properly formatted result.
	// We use a known base64 key to ensure the function doesn't panic or error.
	client, err := NewCosmosClient("https://example.documents.azure.com", "dGVzdGtleQ==", "testdb")
	if err != nil {
		t.Fatalf("NewCosmosClient failed: %v", err)
	}

	token := client.generateAuthToken("GET", "docs", "dbs/testdb/colls/testcol", "Thu, 27 Apr 2017 00:51:12 GMT")
	if token == "" {
		t.Fatal("generateAuthToken returned empty token")
	}
	if !contains(token, "type%3Dmaster") {
		t.Errorf("token should contain type=master (url-encoded), got: %s", token)
	}
	if !contains(token, "ver%3D1.0") {
		t.Errorf("token should contain ver=1.0 (url-encoded), got: %s", token)
	}
	if !contains(token, "sig%3D") {
		t.Errorf("token should contain sig= (url-encoded), got: %s", token)
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && searchString(s, substr)
}

func searchString(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
