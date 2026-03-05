package estimator

import (
	"encoding/json"
	"fmt"
	"log"
)

// LeaseFormat represents the detected format of lease documents.
type LeaseFormat string

const (
	FormatDotNet  LeaseFormat = "dotnet"
	FormatJava    LeaseFormat = "java"
	FormatUnknown LeaseFormat = "unknown"
)

// LeaseDocument represents a parsed change feed processor lease.
// Each lease corresponds to one physical partition.
type LeaseDocument struct {
	ID                string  `json:"id"`
	LeaseToken        string  `json:"LeaseToken"`
	ContinuationToken string  `json:"ContinuationToken"`
	Owner             string  `json:"Owner"`
	Version           *int    `json:"version,omitempty"`
}

// DetectFormat determines the lease format from a raw JSON document.
// - version absent → Java
// - version == 0   → .NET
// - other values   → Unknown (future common format)
func DetectFormat(rawDoc json.RawMessage) LeaseFormat {
	var probe struct {
		Version *int `json:"version"`
	}
	if err := json.Unmarshal(rawDoc, &probe); err != nil {
		return FormatUnknown
	}
	if probe.Version == nil {
		return FormatJava
	}
	if *probe.Version == 0 {
		return FormatDotNet
	}
	return FormatUnknown
}

// ParseLeases parses raw JSON documents into LeaseDocument values.
// It skips metadata/lock documents that lack LeaseToken or ContinuationToken.
// Returns the parsed leases and the detected format (based on the first valid lease).
func ParseLeases(rawDocs []json.RawMessage) ([]LeaseDocument, LeaseFormat, error) {
	var leases []LeaseDocument
	format := FormatUnknown

	for _, raw := range rawDocs {
		var doc LeaseDocument
		if err := json.Unmarshal(raw, &doc); err != nil {
			return nil, FormatUnknown, fmt.Errorf("parsing lease document: %w", err)
		}

		// Skip metadata documents that don't represent actual leases
		if doc.LeaseToken == "" || doc.ContinuationToken == "" {
			continue
		}

		if format == FormatUnknown {
			format = DetectFormat(raw)
			if format == FormatUnknown {
				log.Printf("WARNING: unrecognized lease format (version not 0 or absent) in document %s", doc.ID)
			}
		}

		leases = append(leases, doc)
	}

	return leases, format, nil
}
