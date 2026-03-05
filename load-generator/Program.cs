using System.Diagnostics;
using System.Text;
using Microsoft.Azure.Cosmos;

DotNetEnv.Env.Load();

// --- Configuration ---

string cosmosEndpoint = RequireEnv("COSMOS_ENDPOINT");
string cosmosKey = RequireEnv("COSMOS_KEY");
string databaseName = GetEnv("COSMOS_DATABASE", "changefeed-estimator");
string containerName = GetEnv("COSMOS_CONTAINER", "data");
int partitionCount = int.Parse(GetEnv("PARTITION_COUNT", "10"));
int docsPerSecond = int.Parse(GetEnv("DOCS_PER_SECOND", "10"));
string partitionKeyPath = GetEnv("PARTITION_KEY_PATH", "/partitionKey");

Console.WriteLine($"Cosmos endpoint:     {cosmosEndpoint}");
Console.WriteLine($"Database:            {databaseName}");
Console.WriteLine($"Container:           {containerName}");
Console.WriteLine($"Partition count:     {partitionCount}");
Console.WriteLine($"Docs/sec target:     {docsPerSecond}");
Console.WriteLine($"Partition key path:  {partitionKeyPath}");

// --- Setup Cosmos resources ---

using var client = new CosmosClient(cosmosEndpoint, cosmosKey);

Database database = await client.CreateDatabaseIfNotExistsAsync(databaseName);
Console.WriteLine($"Database '{databaseName}' ready.");

Container container = await database.CreateContainerIfNotExistsAsync(
    new ContainerProperties(containerName, partitionKeyPath),
    ThroughputProperties.CreateManualThroughput(40000));
Console.WriteLine($"Container '{containerName}' ready (40,000 RU/s).");

// --- Graceful shutdown via Ctrl+C ---

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
    Console.WriteLine("\nShutdown requested...");
};

// --- Document generation loop ---

Console.WriteLine("Starting document generation. Press Ctrl+C to stop.");

var random = new Random();
int totalWritten = 0;
var stopwatch = Stopwatch.StartNew();
var intervalStopwatch = Stopwatch.StartNew();
int intervalCount = 0;
int delayMs = Math.Max(1, 1000 / docsPerSecond);

try
{
    while (!cts.Token.IsCancellationRequested)
    {
        // Pick a random partition key each iteration to spread writes across physical partitions
        string partitionKey = $"partition-{random.Next(partitionCount)}";
        var doc = new
        {
            id = Guid.NewGuid().ToString(),
            partitionKey,
            timestamp = DateTime.UtcNow.ToString("O"),
            data = GenerateRandomString(random, 100)
        };

        await container.CreateItemAsync(doc, new PartitionKey(partitionKey), cancellationToken: cts.Token);

        totalWritten++;
        intervalCount++;

        // Log progress approximately every second or every 10 docs
        if (intervalCount >= 10 || intervalStopwatch.ElapsedMilliseconds >= 1000)
        {
            double elapsed = intervalStopwatch.Elapsed.TotalSeconds;
            double rate = elapsed > 0 ? intervalCount / elapsed : 0;
            Console.WriteLine($"Written {totalWritten} docs ({rate:F1} docs/sec, last partition: {partitionKey})");
            intervalStopwatch.Restart();
            intervalCount = 0;
        }

        await Task.Delay(delayMs, cts.Token);
    }
}
catch (OperationCanceledException)
{
    // Expected on shutdown
}

// --- Shutdown summary ---

double totalElapsed = stopwatch.Elapsed.TotalSeconds;
double avgRate = totalElapsed > 0 ? totalWritten / totalElapsed : 0;
Console.WriteLine($"Stopped. Total docs written: {totalWritten} ({avgRate:F1} avg docs/sec over {totalElapsed:F1}s)");

// --- Helpers ---

static string GenerateRandomString(Random random, int length)
{
    const string chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    var sb = new StringBuilder(length);
    for (int i = 0; i < length; i++)
    {
        sb.Append(chars[random.Next(chars.Length)]);
    }
    return sb.ToString();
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
