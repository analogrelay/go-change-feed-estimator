# Change Feed Lease Document v1 — Unified Specification

## Overview

This document defines a unified lease document format (version 1) for Azure Cosmos DB Change Feed Processors across all SDK languages. The goal is to converge the divergent .NET (version 0) and Java (no version) formats into a single schema that all current and future SDKs can produce and consume.

A critical design constraint is **backward compatibility**: a v1 lease document must be readable by existing .NET and Java SDKs without modification. This is achieved by retaining all legacy field names and adding new fields alongside them.

## Motivation

The .NET and Java SDKs currently emit lease documents with different structures:

| Aspect | .NET (v0) | Java (no version) | Problem |
|---|---|---|---|
| Version field | `"version": 0` | absent | No way to identify Java leases programmatically |
| Continuation token | `"ContinuationToken": "\"511\""` | `"ContinuationToken": "\"248\""` | Opaque quoted string; LSN not explicitly named |
| Partition ID | `"LeaseToken": "6"` | `"LeaseToken": "2"` | Named "LeaseToken" rather than describing what it is |
| Feed range | `"FeedRange": { "Range": { "min": ..., "max": ... } }` | absent | .NET-only; useful for range-based processors |
| Feed mode | `"Mode": "Incremental Feed"` | absent | .NET-only |
| Custom properties | `"properties": {}` | absent | .NET-only |

This makes cross-SDK tooling (estimators, monitoring, migration) unnecessarily complex. A unified v1 format solves this by:

1. Using `"version": 1` for unambiguous identification
2. Adding explicitly-named `PartitionKeyRangeId` and `LSN` fields
3. **Retaining** `LeaseToken`, `ContinuationToken`, and `Owner` so existing SDKs can read v1 leases transparently
4. Including a superset of fields from both SDKs, with SDK-specific fields marked optional

## Backward Compatibility

A v1 lease is a **superset** of both legacy formats. Existing SDKs read v1 leases by consuming the fields they already know:

| SDK | Reads these fields from a v1 lease | Ignores |
|---|---|---|
| .NET (v0) | `LeaseToken`, `ContinuationToken`, `Owner`, `FeedRange`, `Mode`, `Properties` | `PartitionKeyRangeId`, `LSN` |
| Java (legacy) | `LeaseToken`, `ContinuationToken`, `Owner` | `PartitionKeyRangeId`, `LSN`, `FeedRange`, `Mode`, `Properties` |

The `version` field changing from `0` to `1` (or appearing where it was previously absent) does not affect existing SDKs because neither SDK validates the version value when reading leases — it is only used by tooling for format detection.

**SDKs writing v1 must always keep `LeaseToken`, `ContinuationToken`, and `Owner` in sync with their new counterparts** (`PartitionKeyRangeId`, `LSN`). This ensures that if a v1-writing processor shares a lease container with a legacy processor during a rolling upgrade, the legacy processor can still read and update the lease.

## v1 Lease Document Format

### Required Fields

| Field | Type | Description |
|---|---|---|
| `id` | string | Unique identifier for the lease document. Format is SDK-defined but must be unique within the lease container. |
| `version` | integer | Always `1` for this format. |
| `PartitionKeyRangeId` | string | The Cosmos DB physical partition key range ID this lease covers. |
| `LSN` | integer | The Log Sequence Number up to which the processor has consumed. |
| `LeaseToken` | string | Partition key range ID. **Must equal `PartitionKeyRangeId`.** Retained for backward compatibility with existing SDKs. |
| `ContinuationToken` | string | Opaque continuation token (quoted LSN string). **Must be consistent with `LSN`.** Retained for backward compatibility with existing SDKs. |
| `Owner` | string | The processor instance name that currently owns this lease. Empty string if unowned. |
| `timestamp` | string | ISO 8601 timestamp of the last lease update. |

### Optional Fields

| Field | Type | Description | Origin |
|---|---|---|---|
| `FeedRange` | object | The effective hash range for this partition. See [Feed Range](#feed-range). | .NET |
| `Mode` | string | The change feed mode. One of: `"LatestVersion"`, `"AllVersionsAndDeletes"`. | .NET |
| `Properties` | object | User-defined custom properties attached to the lease. | .NET |

### Cosmos DB System Fields (read-only)

These are managed by Cosmos DB and should not be set by SDKs:

| Field | Type | Description |
|---|---|---|
| `_etag` | string | Entity tag for optimistic concurrency. |
| `_rid` | string | Resource ID. |
| `_self` | string | Self-link. |
| `_attachments` | string | Attachments link. |
| `_ts` | integer | Last modified timestamp (Unix epoch seconds). |

### Feed Range

When present, the `FeedRange` object describes the hash range covered by this partition:

```json
{
    "FeedRange": {
        "Range": {
            "min": "36DB6DB6DB6DB6DB6DB6DB6DB6DB6DB6",
            "max": "FF"
        }
    }
}
```

The nested `Range` structure is retained for compatibility with the existing .NET SDK format.

| Field | Type | Description |
|---|---|---|
| `Range.min` | string | Minimum hash value (inclusive) |
| `Range.max` | string | Maximum hash value (exclusive) |

## Example Document

```json
{
    "id": "processor1.host1.documents.azure.com_db1_coll1..6",
    "version": 1,
    "PartitionKeyRangeId": "6",
    "LSN": 511,
    "LeaseToken": "6",
    "ContinuationToken": "\"511\"",
    "Owner": "processor1-host1",
    "timestamp": "2026-03-04T23:55:16.523Z",
    "FeedRange": {
        "Range": {
            "min": "36DB6DB6DB6DB6DB6DB6DB6DB6DB6DB6",
            "max": "FF"
        }
    },
    "Mode": "LatestVersion",
    "Properties": {}
}
```

### What each SDK sees

**Existing .NET SDK** reads the above document and sees all the fields it expects (`version`, `LeaseToken`, `ContinuationToken`, `Owner`, `FeedRange`, `Mode`, `Properties`), ignoring the new `PartitionKeyRangeId` and `LSN` fields it doesn't recognize.

**Existing Java SDK** reads the above document and sees the fields it expects (`LeaseToken`, `ContinuationToken`, `Owner`), ignoring everything else.

**v1-aware tools** (estimator, future SDKs) read `PartitionKeyRangeId` and `LSN` directly, with no need to parse opaque continuation tokens.

## Migration & Compatibility

### Detection Logic

SDKs and tools should detect the lease format using the `version` field:

| `version` value | Format |
|---|---|
| absent | Java (legacy) |
| `0` | .NET (legacy) |
| `1` | Unified v1 (this spec) |

### Upgrade Path

1. SDKs should **read** all formats (legacy Java, legacy .NET, and v1) during a transition period.
2. SDKs should **write** v1 format for new leases and when updating existing leases.
3. Existing leases are upgraded in-place by the processor on next acquisition: read the old format, write back as v1 (with legacy fields preserved).
4. Rolling upgrades are safe: legacy SDK instances can still read and update v1 leases via the retained legacy fields.
5. The estimator tool already handles format detection and can read v1 leases by preferring `PartitionKeyRangeId`/`LSN` when present.

### Invariants

When writing a v1 lease, SDKs **must** maintain these invariants:

- `LeaseToken` == `PartitionKeyRangeId`
- `ContinuationToken` is a valid continuation token that represents the same position as `LSN`
