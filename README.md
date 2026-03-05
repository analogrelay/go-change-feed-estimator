# Cosmos DB Change Feed Estimator

Test infrastructure for observing Cosmos DB change feed lease container state across .NET and Java processors, to support building a unified Go-based change feed progress estimator.

## Architecture

```
┌──────────────────┐     ┌──────────────────┐     ┌──────────────────┐
│  load-generator  │────▶│   data container  │◀────│ processor-dotnet │
│     (.NET)       │     │   (Cosmos DB)     │     │     (.NET)       │
└──────────────────┘     └──────────────────┘     └──────┬───────────┘
                                  ▲                      │
                                  │               ┌──────▼───────────┐
                         ┌────────┴───────┐       │  leases-dotnet   │
                         │ processor-java │       │   (Cosmos DB)    │
                         │    (Java)      │       └──────┬───────────┘
                         └────────┬───────┘              │
                                  │               ┌──────▼───────────┐
                         ┌────────▼────────┐      │   estimator      │◀─── reads leases,
                         │   leases-java   │      │     (Go)         │     queries change
                         │   (Cosmos DB)   │──────▶                  │     feed for lag
                         └─────────────────┘      └──────────────────┘
```

## Prerequisites

- [devenv](https://devenv.sh/) (provides .NET SDK, Java JDK 17+, Maven, and Go)
- An Azure Cosmos DB account (endpoint + key)

## Quick Start

1. **Configure your Cosmos DB connection** — copy `.env.sample` to `.env` in each app directory and fill in your credentials:
   ```bash
   cp load-generator/.env.sample load-generator/.env
   cp processor-dotnet/.env.sample processor-dotnet/.env
   cp processor-java/.env.sample processor-java/.env
   # Edit each .env file with your Cosmos DB endpoint and key
   ```

2. **Start the load generator**:
   ```bash
   cd load-generator && dotnet run
   ```

3. **Start one or both processors** (in separate terminals):
   ```bash
   # .NET processor
   cd processor-dotnet && dotnet run

   # Java processor
   cd processor-java && mvn exec:java
   ```

4. **Observe the lease containers** in your Cosmos DB account to study their formats.

5. **Run the estimator** to observe lag:
   ```bash
   cd estimator
   export COSMOS_ENDPOINT=https://your-account.documents.azure.com:443/
   export COSMOS_KEY=<your-key>
   go run ./cmd/estimator --lease-container leases-dotnet --processor-name sample-processor
   ```

## Applications

### estimator (Go)

Estimates change feed processor lag by reading lease documents and comparing continuation tokens against the latest LSN (via session tokens). Supports both .NET and Java lease formats with automatic detection. Uses the same estimation algorithm as both the .NET SDK (`ChangeFeedEstimatorIterator`) and Java SDK (`IncrementalChangeFeedProcessorImpl`).

**Usage:**
```bash
cd estimator
export COSMOS_ENDPOINT=https://your-account.documents.azure.com:443/
export COSMOS_KEY=<your-key>
go run ./cmd/estimator --lease-container leases-dotnet --processor-name sample-processor
```

| Flag | Description | Default |
|---|---|---|
| `--processor-name` | Processor name (for display) | *(lease container name)* |
| `--lease-container` | Lease container name | *(required)* |
| `--data-container` | Data container name | `data` |
| `--interval` | Polling interval | `10s` |

| Variable | Description | Default |
|---|---|---|
| `COSMOS_ENDPOINT` | Cosmos DB endpoint | *(required)* |
| `COSMOS_KEY` | Cosmos DB key | *(required)* |
| `COSMOS_DATABASE` | Database name | `changefeed-estimator` |

### load-generator (.NET)

Generates synthetic documents spread across configurable logical partitions at a configurable rate.

| Variable | Description | Default |
|---|---|---|
| `COSMOS_ENDPOINT` | Cosmos DB endpoint | *(required)* |
| `COSMOS_KEY` | Cosmos DB key | *(required)* |
| `COSMOS_DATABASE` | Database name | `changefeed-estimator` |
| `COSMOS_CONTAINER` | Data container name | `data` |
| `PARTITION_COUNT` | Number of logical partitions | `10` |
| `DOCS_PER_SECOND` | Target write throughput | `10` |
| `PARTITION_KEY_PATH` | Partition key path | `/partitionKey` |

### processor-dotnet (.NET)

Consumes the change feed using the .NET SDK's `ChangeFeedProcessor`. Creates and manages its own lease container.

| Variable | Description | Default |
|---|---|---|
| `COSMOS_ENDPOINT` | Cosmos DB endpoint | *(required)* |
| `COSMOS_KEY` | Cosmos DB key | *(required)* |
| `COSMOS_DATABASE` | Database name | `changefeed-estimator` |
| `COSMOS_CONTAINER` | Monitored container | `data` |
| `COSMOS_LEASE_CONTAINER` | Lease container | `leases-dotnet` |
| `PROCESSING_DELAY_MS` | Simulated delay per batch (ms) | `0` |
| `PROCESSOR_NAME` | Instance name | `dotnet-<hostname>` |
| `PARTITION_KEY_PATH` | Partition key path | `/partitionKey` |

### processor-java (Java)

Consumes the change feed using the Azure Cosmos Java SDK v4's `ChangeFeedProcessor`. Creates and manages its own lease container.

| Variable | Description | Default |
|---|---|---|
| `COSMOS_ENDPOINT` | Cosmos DB endpoint | *(required)* |
| `COSMOS_KEY` | Cosmos DB key | *(required)* |
| `COSMOS_DATABASE` | Database name | `changefeed-estimator` |
| `COSMOS_CONTAINER` | Monitored container | `data` |
| `COSMOS_LEASE_CONTAINER` | Lease container | `leases-java` |
| `PROCESSING_DELAY_MS` | Simulated delay per batch (ms) | `0` |
| `PROCESSOR_NAME` | Instance name | `java-<hostname>` |
| `PARTITION_KEY_PATH` | Partition key path | `/partitionKey` |

## Test Workflow

1. Start the load generator to create documents across multiple partitions
2. Start one or both processors to consume the change feed
3. Use the Azure Portal or Cosmos DB Data Explorer to inspect the lease containers:
   - `.NET leases` (`leases-dotnet`): Documents with continuation tokens in .NET SDK format
   - **Java leases** (`leases-java`): Documents with continuation tokens in Java SDK format
4. Use these observations to build a unified Go estimator that can read either format

## License

This is test/research infrastructure — use as you see fit.
