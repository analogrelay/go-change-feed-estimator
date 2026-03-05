package estimator

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestDetectFormat_DotNet(t *testing.T) {
	raw := json.RawMessage(`{"version": 0, "LeaseToken": "6", "ContinuationToken": "\"511\""}`)
	got := DetectFormat(raw)
	if got != FormatDotNet {
		t.Errorf("DetectFormat(.NET doc) = %q, want %q", got, FormatDotNet)
	}
}

func TestDetectFormat_Java(t *testing.T) {
	raw := json.RawMessage(`{"LeaseToken": "2", "ContinuationToken": "\"248\""}`)
	got := DetectFormat(raw)
	if got != FormatJava {
		t.Errorf("DetectFormat(Java doc) = %q, want %q", got, FormatJava)
	}
}

func TestDetectFormat_UnknownVersion(t *testing.T) {
	raw := json.RawMessage(`{"version": 5, "LeaseToken": "2"}`)
	got := DetectFormat(raw)
	if got != FormatUnknown {
		t.Errorf("DetectFormat(unknown version) = %q, want %q", got, FormatUnknown)
	}
}

func TestDetectFormat_InvalidJSON(t *testing.T) {
	raw := json.RawMessage(`not json`)
	got := DetectFormat(raw)
	if got != FormatUnknown {
		t.Errorf("DetectFormat(invalid JSON) = %q, want %q", got, FormatUnknown)
	}
}

func TestParseLeases_SkipsMetadata(t *testing.T) {
	docs := []json.RawMessage{
		// Valid lease
		json.RawMessage(`{"id":"lease-1","LeaseToken":"2","ContinuationToken":"\"248\"","Owner":"host1"}`),
		// Metadata doc (no LeaseToken)
		json.RawMessage(`{"id":"lock","ContinuationToken":"\"100\""}`),
		// Metadata doc (no ContinuationToken)
		json.RawMessage(`{"id":"meta","LeaseToken":"3"}`),
	}
	leases, format, err := ParseLeases(docs)
	if err != nil {
		t.Fatalf("ParseLeases failed: %v", err)
	}
	if len(leases) != 1 {
		t.Fatalf("expected 1 lease, got %d", len(leases))
	}
	if leases[0].LeaseToken != "2" {
		t.Errorf("expected LeaseToken=2, got %s", leases[0].LeaseToken)
	}
	if format != FormatJava {
		t.Errorf("expected format=%q, got %q", FormatJava, format)
	}
}

func TestParseLeases_DotNetFormat(t *testing.T) {
	// Uses inline JSON matching the structure of docs/sample-lease.dotnet.json
	// (the sample file has redacted values with missing commas, so we use a corrected inline version)
	raw := json.RawMessage(`{
		"id": "dotnet-host.documents.azure.com_abc==_def=..6",
		"version": 0,
		"_etag": "\"08000b63-0000-0800-0000-69a8c6640000\"",
		"LeaseToken": "6",
		"FeedRange": {"Range": {"min": "36DB", "max": "FF"}},
		"Owner": "dotnet-host",
		"ContinuationToken": "\"511\"",
		"properties": {},
		"timestamp": "2026-03-04T23:55:16.5233511Z",
		"Mode": "Incremental Feed"
	}`)
	docs := []json.RawMessage{raw}
	leases, format, err := ParseLeases(docs)
	if err != nil {
		t.Fatalf("ParseLeases failed: %v", err)
	}
	if len(leases) != 1 {
		t.Fatalf("expected 1 lease, got %d", len(leases))
	}
	if format != FormatDotNet {
		t.Errorf("expected format=%q, got %q", FormatDotNet, format)
	}
	if leases[0].LeaseToken != "6" {
		t.Errorf("expected LeaseToken=6, got %s", leases[0].LeaseToken)
	}
	if leases[0].ContinuationToken != `"511"` {
		t.Errorf("expected ContinuationToken=\"511\", got %s", leases[0].ContinuationToken)
	}
}

func TestParseLeases_JavaSample(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "docs", "sample-lease.java.json"))
	if err != nil {
		t.Skipf("skipping: could not read sample file: %v", err)
	}
	docs := []json.RawMessage{json.RawMessage(raw)}
	leases, format, err := ParseLeases(docs)
	if err != nil {
		t.Fatalf("ParseLeases failed: %v", err)
	}
	if len(leases) != 1 {
		t.Fatalf("expected 1 lease, got %d", len(leases))
	}
	if format != FormatJava {
		t.Errorf("expected format=%q, got %q", FormatJava, format)
	}
	if leases[0].LeaseToken != "2" {
		t.Errorf("expected LeaseToken=2, got %s", leases[0].LeaseToken)
	}
}
