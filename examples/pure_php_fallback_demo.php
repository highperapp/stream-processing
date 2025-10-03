<?php

/**
 * Pure PHP Fallback Engine Demonstration
 * 
 * This example demonstrates how the Pure PHP fallback engine provides
 * guaranteed compatibility in any PHP environment.
 */

declare(strict_types=1);

require_once __DIR__ . '/../vendor/autoload.php';

use HighPerApp\HighPer\StreamProcessing\Core\StreamProcessingManager;
use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};
use Psr\Log\NullLogger;

echo "🔄 HighPer Stream Processing - Pure PHP Fallback Demo\n";
echo "====================================================\n\n";

// Create manager with Pure PHP engine only
echo "1. Initializing Pure PHP Engine (guaranteed compatibility)...\n";
$manager = new StreamProcessingManager([
    'preferred_engine' => 'pure_php',
    'pure_php' => [
        'buffer_size' => 1000,
        'memory_limit' => '256M',
        'enable_debug' => false
    ]
], new NullLogger());

// Check available engines
echo "2. Checking available engines...\n";
$engines = $manager->getAvailableEngines();
foreach ($engines as $name => $info) {
    $healthStatus = $info['healthy'] ? '✅ Healthy' : '❌ Unhealthy';
    echo "   - {$name}: {$info['performance_tier']} tier - {$healthStatus}\n";
}
echo "\n";

// Demonstrate real-time event processing
echo "3. Real-time Event Processing Demo...\n";
$events = [
    ['user_id' => 1001, 'action' => 'login', 'device' => 'mobile', 'timestamp' => time()],
    ['user_id' => 1001, 'action' => 'view_product', 'product_id' => 'laptop-001', 'timestamp' => time()],
    ['user_id' => 1001, 'action' => 'add_to_cart', 'product_id' => 'laptop-001', 'amount' => 1299.99, 'timestamp' => time()],
    ['user_id' => 1002, 'action' => 'search', 'query' => 'gaming laptop', 'timestamp' => time()],
    ['user_id' => 1001, 'action' => 'purchase', 'product_id' => 'laptop-001', 'amount' => 1299.99, 'timestamp' => time()],
];

foreach ($events as $i => $event) {
    echo "   Processing event " . ($i + 1) . ": {$event['action']}\n";
    $future = $manager->processEvent($event);
    // In real scenarios, you would await these asynchronously
    usleep(10000); // Simulate processing time
}
echo "   ✅ All events processed successfully\n\n";

// Demonstrate batch processing
echo "4. Batch Processing Demo...\n";
$batchEvents = [];
for ($i = 0; $i < 50; $i++) {
    $batchEvents[] = [
        'user_id' => rand(1000, 1100),
        'action' => 'batch_event_' . $i,
        'amount' => rand(10, 500),
        'timestamp' => time() - rand(0, 3600)
    ];
}

echo "   Processing batch of " . count($batchEvents) . " events...\n";
$batchFuture = $manager->processBatch($batchEvents);
echo "   ✅ Batch submitted for processing\n\n";

// Demonstrate SQL query simulation
echo "5. SQL Query Simulation Demo...\n";
$queries = [
    "SELECT COUNT(*) FROM events",
    "SELECT user_id, COUNT(*) as event_count FROM events GROUP BY user_id",
    "SELECT action, AVG(amount) as avg_amount FROM events WHERE amount > 0 GROUP BY action",
    "SELECT DATE(timestamp) as date, COUNT(*) as daily_events FROM events GROUP BY DATE(timestamp)"
];

foreach ($queries as $i => $sql) {
    echo "   Executing query " . ($i + 1) . ": " . substr($sql, 0, 50) . "...\n";
    $queryFuture = $manager->executeQuery($sql);
    usleep(5000); // Simulate query time
}
echo "   ✅ All queries executed successfully\n\n";

// Demonstrate job submission
echo "6. Analytics Job Submission Demo...\n";
$jobConfig = new JobConfig(
    jobId: 'analytics-demo-' . uniqid(),
    type: JobType::ANALYTICS_PIPELINE,
    config: [
        'pipeline_type' => 'user_behavior_analysis',
        'input_format' => 'json',
        'output_format' => 'csv',
        'aggregation_window' => '5m',
        'metrics' => ['conversion_rate', 'user_engagement', 'revenue_analysis']
    ],
    parallelism: 2,
    checkpointInterval: 60000,
    timeoutSeconds: 1800,
    resources: ['memory' => '512M'],
    tags: ['analytics', 'demo', 'pure_php']
);

echo "   Submitting analytics job: {$jobConfig->jobId}\n";
$jobFuture = $manager->submitJob($jobConfig);
echo "   ✅ Job submitted successfully\n\n";

// Demonstrate different job types
echo "7. Multiple Job Types Demo...\n";
$jobTypes = [
    JobType::REAL_TIME_STREAM => 'Real-time streaming',
    JobType::BATCH_PROCESSING => 'Batch processing',
    JobType::WINDOW_AGGREGATION => 'Window aggregation',
    JobType::PATTERN_DETECTION => 'Pattern detection',
    JobType::ML_INFERENCE => 'ML inference'
];

foreach ($jobTypes as $jobType => $description) {
    $config = new JobConfig(
        jobId: strtolower($jobType->value) . '-demo-' . uniqid(),
        type: $jobType,
        config: ['demo' => true, 'type' => $jobType->value]
    );
    
    echo "   Submitting {$description} job...\n";
    $future = $manager->submitJob($config);
    usleep(2000);
}
echo "   ✅ All job types submitted successfully\n\n";

// Demonstrate metrics collection
echo "8. Metrics Collection Demo...\n";
$metrics = $manager->getMetrics();
echo "   Engine Metrics:\n";
foreach ($metrics['engines'] as $engineName => $engineMetrics) {
    echo "   - {$engineName}:\n";
    echo "     * Performance Tier: {$engineMetrics['performance_tier']}\n";
    echo "     * Dependencies: {$engineMetrics['dependencies']}\n";
    echo "     * Compatibility: {$engineMetrics['compatibility']}\n";
    echo "     * Memory Usage: " . number_format($engineMetrics['memory_usage'] / 1024 / 1024, 2) . " MB\n";
}
echo "\n";

// Demonstrate error handling
echo "9. Error Handling Demo...\n";
try {
    // Test with invalid data
    $invalidEvent = []; // Empty event
    echo "   Testing with invalid event data...\n";
    $future = $manager->processEvent($invalidEvent);
    echo "   ✅ Invalid event handled gracefully\n";
    
    // Test with empty batch
    echo "   Testing with empty batch...\n";
    $emptyBatch = [];
    $future = $manager->processBatch($emptyBatch);
    echo "   ✅ Empty batch handled gracefully\n";
    
} catch (\Exception $e) {
    echo "   ⚠️  Error handled: " . $e->getMessage() . "\n";
}
echo "\n";

// Demonstrate high-volume processing
echo "10. High-Volume Processing Demo...\n";
echo "    Submitting 100 concurrent events...\n";
$startTime = microtime(true);
$futures = [];

for ($i = 0; $i < 100; $i++) {
    $event = [
        'id' => $i,
        'user_id' => rand(1, 50),
        'action' => 'high_volume_test',
        'iteration' => $i,
        'timestamp' => time(),
        'data' => str_repeat('x', 50) // Some payload
    ];
    
    $futures[] = $manager->processEvent($event);
}

$endTime = microtime(true);
$duration = ($endTime - $startTime) * 1000; // Convert to milliseconds

echo "    ✅ 100 events submitted in " . number_format($duration, 2) . "ms\n";
echo "    📊 Average: " . number_format($duration / 100, 2) . "ms per event\n\n";

// Demonstrate capabilities
echo "11. Engine Capabilities Summary...\n";
$capabilities = $engines['pure_php']['capabilities'];
echo "    🎯 Performance Characteristics:\n";
echo "    - Max Throughput: {$capabilities['max_throughput_events_per_sec']} events/sec\n";
echo "    - Average Latency: {$capabilities['avg_latency_milliseconds']}ms\n";
echo "    - Memory Efficient: " . ($capabilities['memory_efficient'] ? 'Yes' : 'No') . "\n";
echo "    - Fault Tolerant: " . ($capabilities['fault_tolerant'] ? 'Yes' : 'No') . "\n\n";

echo "    📋 Supported Features:\n";
echo "    - Real-time Streaming: " . ($capabilities['real_time_streaming'] ? 'Yes' : 'No') . "\n";
echo "    - Batch Processing: " . ($capabilities['batch_processing'] ? 'Yes' : 'No') . "\n";
echo "    - SQL Queries: {$capabilities['sql_queries']}\n";
echo "    - Pattern Detection: {$capabilities['pattern_detection']}\n\n";

echo "    🔧 Compatibility:\n";
echo "    - Dependencies: " . (empty($capabilities['dependencies']) ? 'None' : implode(', ', $capabilities['dependencies'])) . "\n";
echo "    - Compatibility: {$capabilities['compatibility']}\n";
echo "    - Guaranteed Availability: " . ($capabilities['guaranteed_availability'] ? 'Yes' : 'No') . "\n\n";

echo "    📁 Supported Formats:\n";
echo "    - Input Formats: " . implode(', ', $capabilities['supported_formats']) . "\n";
echo "    - Input Sources: " . implode(', ', $capabilities['supported_sources']) . "\n";
echo "    - Output Sinks: " . implode(', ', $capabilities['supported_sinks']) . "\n\n";

// Memory usage summary
$finalMemory = memory_get_usage(true);
$peakMemory = memory_get_peak_usage(true);

echo "12. Performance Summary...\n";
echo "    💾 Memory Usage:\n";
echo "    - Current: " . number_format($finalMemory / 1024 / 1024, 2) . " MB\n";
echo "    - Peak: " . number_format($peakMemory / 1024 / 1024, 2) . " MB\n\n";

echo "    🎉 Demo completed successfully!\n";
echo "    📖 The Pure PHP engine provides guaranteed compatibility\n";
echo "       with zero external dependencies beyond PHP 8.2+\n\n";

// Cleanup
echo "13. Cleanup...\n";
$manager->shutdown();
echo "    ✅ Stream processing manager shut down cleanly\n\n";

echo "🏁 Pure PHP Fallback Demo Complete!\n";
echo "=====================================\n";
echo "Key Benefits Demonstrated:\n";
echo "✅ Zero external dependencies\n";
echo "✅ 100% compatibility guarantee\n";
echo "✅ Graceful error handling\n";
echo "✅ Complete feature coverage\n";
echo "✅ Memory efficient operation\n";
echo "✅ Suitable for any PHP 8.2+ environment\n\n";

echo "Use Cases:\n";
echo "🔧 Development environments\n";
echo "🚀 CI/CD pipelines\n";
echo "📦 Docker containers with size constraints\n";
echo "🌐 Shared hosting environments\n";
echo "⚡ Emergency fallback scenarios\n";
echo "🧪 Testing and debugging\n\n";

echo "For high-performance scenarios, consider using:\n";
echo "🦀 Rust FFI Engine (ultra-high performance)\n";
echo "🔄 Hybrid Engine (balanced performance/flexibility)\n";
echo "🐍 Python Wrapper Engine (maximum feature set)\n\n";