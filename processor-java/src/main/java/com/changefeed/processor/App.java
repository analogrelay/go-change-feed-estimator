package com.changefeed.processor;

import com.azure.cosmos.ChangeFeedProcessor;
import com.azure.cosmos.ChangeFeedProcessorBuilder;
import com.azure.cosmos.ConsistencyLevel;
import com.azure.cosmos.CosmosAsyncClient;
import com.azure.cosmos.CosmosAsyncContainer;
import com.azure.cosmos.CosmosAsyncDatabase;
import com.azure.cosmos.CosmosClientBuilder;
import com.azure.cosmos.models.CosmosContainerProperties;
import com.azure.cosmos.models.ThroughputProperties;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.cdimascio.dotenv.Dotenv;

import java.net.InetAddress;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;

public class App {

    public static void main(String[] args) throws Exception {
        Dotenv dotenv = Dotenv.configure().ignoreIfMissing().load();

        // --- Configuration ---

        String cosmosEndpoint = requireEnv(dotenv, "COSMOS_ENDPOINT");
        String cosmosKey = requireEnv(dotenv, "COSMOS_KEY");
        String databaseName = getEnv(dotenv, "COSMOS_DATABASE", "changefeed-estimator");
        String containerName = getEnv(dotenv, "COSMOS_CONTAINER", "data");
        String leaseContainerName = getEnv(dotenv, "COSMOS_LEASE_CONTAINER", "leases-java");
        int processingDelayMs = Integer.parseInt(getEnv(dotenv, "PROCESSING_DELAY_MS", "0"));
        String instanceName = getEnv(dotenv, "INSTANCE_NAME", "java-" + InetAddress.getLocalHost().getHostName());
        String processorName = getEnv(dotenv, "PROCESSOR_NAME", "sample-processor-java");
        String partitionKeyPath = getEnv(dotenv, "PARTITION_KEY_PATH", "/partitionKey");

        System.out.println("Cosmos endpoint:   " + cosmosEndpoint);
        System.out.println("Database:          " + databaseName);
        System.out.println("Container:         " + containerName);
        System.out.println("Lease container:   " + leaseContainerName);
        System.out.println("Processor name:    " + processorName);
        System.out.println("Instance name:     " + instanceName);
        System.out.println("Processing delay:  " + processingDelayMs + "ms");
        System.out.println("Partition key:     " + partitionKeyPath);

        // --- Setup Cosmos resources ---

        CosmosAsyncClient client = new CosmosClientBuilder()
                .endpoint(cosmosEndpoint)
                .key(cosmosKey)
                .consistencyLevel(ConsistencyLevel.SESSION)
                .contentResponseOnWriteEnabled(true)
                .buildAsyncClient();

        client.createDatabaseIfNotExists(databaseName).block();
        System.out.println("Database '" + databaseName + "' ready.");

        CosmosAsyncDatabase database = client.getDatabase(databaseName);

        CosmosContainerProperties dataContainerProps =
                new CosmosContainerProperties(containerName, partitionKeyPath);
        database.createContainerIfNotExists(dataContainerProps, ThroughputProperties.createManualThroughput(400)).block();
        System.out.println("Container '" + containerName + "' ready.");

        CosmosContainerProperties leaseContainerProps =
                new CosmosContainerProperties(leaseContainerName, "/id");
        database.createContainerIfNotExists(leaseContainerProps, ThroughputProperties.createManualThroughput(400)).block();
        System.out.println("Lease container '" + leaseContainerName + "' ready.");

        CosmosAsyncContainer feedContainer = database.getContainer(containerName);
        CosmosAsyncContainer leaseContainer = database.getContainer(leaseContainerName);

        // --- Build and start change feed processor ---

        ChangeFeedProcessor processor = new ChangeFeedProcessorBuilder()
                .hostName(instanceName)
                .feedContainer(feedContainer)
                .leaseContainer(leaseContainer)
                .handleChanges((List<JsonNode> changes) -> {
                    System.out.println("[" + Instant.now() + "] Batch received: " + changes.size() + " change(s)");

                    if (!changes.isEmpty()) {
                        String firstId = getDocId(changes.get(0));
                        String lastId = getDocId(changes.get(changes.size() - 1));
                        System.out.println("  First doc id: " + firstId + ", Last doc id: " + lastId);
                    }

                    if (processingDelayMs > 0) {
                        try {
                            Thread.sleep(processingDelayMs);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                })
                .buildChangeFeedProcessor();

        processor.start().block();
        System.out.println("Change feed processor started. Press Ctrl+C to stop.");

        // --- Wait for shutdown ---

        CountDownLatch latch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down...");
            processor.stop().block();
            client.close();
            System.out.println("Processor stopped.");
            latch.countDown();
        }));

        latch.await();
    }

    private static String getDocId(JsonNode doc) {
        JsonNode idNode = doc.get("id");
        return idNode != null ? idNode.asText() : "(unknown)";
    }

    private static String requireEnv(Dotenv dotenv, String name) {
        String value = dotenv.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Required environment variable '" + name + "' is not set.");
        }
        return value;
    }

    private static String getEnv(Dotenv dotenv, String name, String defaultValue) {
        String value = dotenv.get(name);
        return (value == null || value.isBlank()) ? defaultValue : value;
    }
}
