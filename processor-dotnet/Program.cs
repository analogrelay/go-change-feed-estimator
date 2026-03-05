using Newtonsoft.Json.Linq;
using Microsoft.Azure.Cosmos;

DotNetEnv.Env.Load();

// --- Configuration ---

string cosmosEndpoint = RequireEnv("COSMOS_ENDPOINT");
string cosmosKey = RequireEnv("COSMOS_KEY");
string databaseName = GetEnv("COSMOS_DATABASE", "changefeed-estimator");
string containerName = GetEnv("COSMOS_CONTAINER", "data");
string leaseContainerName = GetEnv("COSMOS_LEASE_CONTAINER", "leases-dotnet");
int processingDelayMs = int.Parse(GetEnv("PROCESSING_DELAY_MS", "0"));
string processorName = GetEnv("PROCESSOR_NAME", "sample-processor-dotnet");
string instanceName = GetEnv("INSTANCE_NAME", $"dotnet-{Environment.MachineName}");
string partitionKeyPath = GetEnv("PARTITION_KEY_PATH", "/partitionKey");

Console.WriteLine($"Cosmos endpoint:   {cosmosEndpoint}");
Console.WriteLine($"Database:          {databaseName}");
Console.WriteLine($"Container:         {containerName}");
Console.WriteLine($"Lease container:   {leaseContainerName}");
Console.WriteLine($"Processor name:    {processorName}");
Console.WriteLine($"Instance name:     {instanceName}");
Console.WriteLine($"Processing delay:  {processingDelayMs}ms");
Console.WriteLine($"Partition key:     {partitionKeyPath}");

// --- Setup Cosmos resources ---

using var client = new CosmosClient(cosmosEndpoint, cosmosKey);

Database database = await client.CreateDatabaseIfNotExistsAsync(databaseName);
Console.WriteLine($"Database '{databaseName}' ready.");

Container container = await database.CreateContainerIfNotExistsAsync(containerName, partitionKeyPath);
Console.WriteLine($"Container '{containerName}' ready.");

Container leaseContainer = await database.CreateContainerIfNotExistsAsync(leaseContainerName, "/id");
Console.WriteLine($"Lease container '{leaseContainerName}' ready.");

// --- Build and start change feed processor ---

ChangeFeedProcessor processor = container
    .GetChangeFeedProcessorBuilder<JObject>(processorName, HandleChangesAsync)
    .WithInstanceName(instanceName)
    .WithLeaseContainer(leaseContainer)
    .WithStartTime(DateTime.MinValue.ToUniversalTime())
    .Build();

await processor.StartAsync();
Console.WriteLine("Change feed processor started. Press Ctrl+C to stop.");

// --- Wait for Ctrl+C ---

var shutdownTcs = new TaskCompletionSource<bool>();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    shutdownTcs.TrySetResult(true);
};
await shutdownTcs.Task;

// --- Graceful shutdown ---

Console.WriteLine("Shutting down...");
await processor.StopAsync();
Console.WriteLine("Processor stopped.");

// --- Helpers ---

async Task HandleChangesAsync(
    ChangeFeedProcessorContext context,
    IReadOnlyCollection<JObject> changes,
    CancellationToken cancellationToken)
{
    try
    {
        Console.WriteLine($"[{DateTime.UtcNow:O}] Batch received: {changes.Count} change(s) on lease {context.LeaseToken}");

        if (changes.Count > 0)
        {
            string firstId = changes.First()["id"]?.ToString() ?? "(unknown)";
            string lastId = changes.Last()["id"]?.ToString() ?? "(unknown)";
            Console.WriteLine($"  First doc id: {firstId}, Last doc id: {lastId}");
        }

        if (processingDelayMs > 0)
        {
            await Task.Delay(processingDelayMs, cancellationToken);
        }
    }
    catch (Exception ex)
    {
        Console.Error.WriteLine($"  ERROR in handler: {ex}");
        throw;
    }
}

static string RequireEnv(string name)
{
    return Environment.GetEnvironmentVariable(name)
        ?? throw new InvalidOperationException($"Required environment variable '{name}' is not set.");
}

static string GetEnv(string name, string defaultValue)
{
    var value = Environment.GetEnvironmentVariable(name);
    return string.IsNullOrWhiteSpace(value) ? defaultValue : value;
}
