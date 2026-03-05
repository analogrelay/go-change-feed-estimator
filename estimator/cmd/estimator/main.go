package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sort"
	"syscall"
	"time"

	estimator "github.com/analogrelay/go-change-feed-estimator/estimator"
	"github.com/joho/godotenv"
)

func main() {
	// Load .env file from current directory if present (errors are ignored)
	_ = godotenv.Load()

	processorName := flag.String("processor-name", "", "Processor name (for display)")
	leaseContainer := flag.String("lease-container", "", "Lease container name (required)")
	dataContainer := flag.String("data-container", "data", "Data container name")
	interval := flag.Duration("interval", 10*time.Second, "Polling interval")
	flag.Parse()

	if *leaseContainer == "" {
		fmt.Fprintln(os.Stderr, "error: --lease-container is required")
		flag.Usage()
		os.Exit(1)
	}

	endpoint := requireEnv("COSMOS_ENDPOINT")
	key := requireEnv("COSMOS_KEY")
	database := getEnv("COSMOS_DATABASE", "changefeed-estimator")

	displayName := *processorName
	if displayName == "" {
		displayName = *leaseContainer
	}

	fmt.Printf("Cosmos endpoint:   %s\n", endpoint)
	fmt.Printf("Database:          %s\n", database)
	fmt.Printf("Data container:    %s\n", *dataContainer)
	fmt.Printf("Lease container:   %s\n", *leaseContainer)
	fmt.Printf("Processor name:    %s\n", displayName)
	fmt.Printf("Poll interval:     %s\n", *interval)
	fmt.Println()

	client, err := estimator.NewCosmosClient(endpoint, key, database)
	if err != nil {
		log.Fatalf("Failed to create Cosmos client: %v", err)
	}

	est := estimator.NewEstimator(client, *dataContainer, *leaseContainer)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\nShutdown requested...")
		cancel()
	}()

	fmt.Println("Starting change feed estimator. Press Ctrl+C to stop.")
	ticker := time.NewTicker(*interval)
	defer ticker.Stop()

	// Run immediately, then on tick
	runEstimation(ctx, est, displayName)
	for {
		select {
		case <-ctx.Done():
			fmt.Println("Stopped.")
			return
		case <-ticker.C:
			runEstimation(ctx, est, displayName)
		}
	}
}

func runEstimation(ctx context.Context, est *estimator.Estimator, name string) {
	result, err := est.Estimate(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return // shutdown
		}
		log.Printf("Estimation error: %v", err)
		return
	}

	now := time.Now().UTC().Format(time.RFC3339)
	fmt.Printf("%s [%s] Format: %s | Total lag: %d items\n", now, name, result.Format, result.TotalLag)

	// Sort partitions by lease token for consistent output
	sort.Slice(result.Partitions, func(i, j int) bool {
		return result.Partitions[i].LeaseToken < result.Partitions[j].LeaseToken
	})

	for _, p := range result.Partitions {
		lagStr := fmt.Sprintf("%d items", p.EstimatedLag)
		if p.EstimatedLag < 0 {
			lagStr = "unknown (split/merge)"
		}
		ownerStr := ""
		if p.Owner != "" {
			ownerStr = fmt.Sprintf(" (owner: %s)", p.Owner)
		}
		fmt.Printf("  Partition %s: %s%s\n", p.LeaseToken, lagStr, ownerStr)
	}
}

func requireEnv(name string) string {
	val := os.Getenv(name)
	if val == "" {
		log.Fatalf("Required environment variable %s is not set", name)
	}
	return val
}

func getEnv(name, defaultVal string) string {
	val := os.Getenv(name)
	if val == "" {
		return defaultVal
	}
	return val
}
