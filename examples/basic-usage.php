<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';

use HighPerApp\HighPer\StreamProcessing\Core\StreamProcessingManager;
use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};

echo "=== HighPer Stream Processing - Basic Usage Example ===\n\n";

// Initialize the stream processing manager
$processor = new StreamProcessingManager([
    'preferred_engine' => 'auto',  // Auto-detect best available engine
    'rust_ffi' => [
        'arroyo_lib_path' => './libs/libarroyo_php.so',
        'datafusion_lib_path' => './libs/libdatafusion_php.so'
    ],
    'python' => [
        'python_executable' => 'python3',
        'spark_home' => '/opt/spark',
        'flink_home' => '/opt/flink'
    ]
]);

// Check available engines
echo "Available engines:\n";
$engines = $processor->getAvailableEngines();
foreach ($engines as $name => $info) {
    echo "  - {$name}: " . ($info['healthy'] ? '✅ Healthy' : '❌ Unhealthy') . 
         " (Performance: {$info['performance_tier']})\n";
}
echo "\n";

// Example 1: Process a single real-time event
echo "=== Example 1: Real-time Event Processing ===\n";
$event = [
    'user_id' => 12345,
    'action' => 'purchase',
    'product_id' => 'laptop-pro-2024',
    'amount' => 1299.99,
    'timestamp' => time(),
    'metadata' => [
        'session_id' => 'sess_' . uniqid(),
        'source' => 'web_app',
        'location' => 'US-East'
    ]
];

echo "Processing event: " . json_encode($event, JSON_PRETTY_PRINT) . "\n";

try {
    $eventResult = $processor->processEvent($event);
    $result = $eventResult->await();
    echo "Event processed successfully:\n";
    echo json_encode($result, JSON_PRETTY_PRINT) . "\n\n";
} catch (Exception $e) {
    echo "Error processing event: " . $e->getMessage() . "\n\n";
}

// Example 2: Batch processing
echo "=== Example 2: Batch Processing ===\n";
$events = [
    ['user_id' => 1, 'action' => 'view', 'product_id' => 'A', 'timestamp' => time()],
    ['user_id' => 2, 'action' => 'purchase', 'amount' => 149.99, 'timestamp' => time()],
    ['user_id' => 3, 'action' => 'review', 'rating' => 5, 'timestamp' => time()],
    ['user_id' => 1, 'action' => 'wishlist', 'product_id' => 'B', 'timestamp' => time()],
    ['user_id' => 4, 'action' => 'purchase', 'amount' => 299.99, 'timestamp' => time()]
];

echo "Processing batch of " . count($events) . " events...\n";

try {
    $batchResult = $processor->processBatch($events);
    $result = $batchResult->await();
    echo "Batch processed successfully:\n";
    echo json_encode($result, JSON_PRETTY_PRINT) . "\n\n";
} catch (Exception $e) {
    echo "Error processing batch: " . $e->getMessage() . "\n\n";
}

// Example 3: SQL Query execution
echo "=== Example 3: SQL Query Execution ===\n";
$sql = "SELECT 
    user_id,
    COUNT(*) as event_count,
    SUM(CASE WHEN action = 'purchase' THEN amount ELSE 0 END) as total_spent
FROM events 
WHERE timestamp > :start_time 
GROUP BY user_id 
ORDER BY total_spent DESC";

$parameters = [
    'start_time' => time() - 3600  // Last hour
];

echo "Executing SQL query:\n{$sql}\n";
echo "Parameters: " . json_encode($parameters) . "\n";

try {
    $queryResult = $processor->executeQuery($sql, $parameters);
    $result = $queryResult->await();
    echo "Query executed successfully:\n";
    echo json_encode($result, JSON_PRETTY_PRINT) . "\n\n";
} catch (Exception $e) {
    echo "Error executing query: " . $e->getMessage() . "\n\n";
}

// Example 4: Advanced job submission
echo "=== Example 4: Advanced Job Submission ===\n";
$jobConfig = new JobConfig(
    jobId: 'analytics-pipeline-' . uniqid(),
    type: JobType::ANALYTICS_PIPELINE,
    config: [
        'input_source' => 'kafka://user-events',
        'output_sink' => 'elasticsearch://analytics-index',
        'transformations' => [
            'enrich_user_data',
            'calculate_metrics',
            'detect_anomalies'
        ],
        'window_config' => [
            'size' => '5m',
            'slide' => '1m'
        ]
    ],
    parallelism: 4,
    checkpointInterval: 60000,  // 1 minute
    timeoutSeconds: 3600,       // 1 hour
    resources: [
        'memory' => '2GB',
        'cpu_cores' => 2
    ],
    tags: ['analytics', 'real-time', 'user-behavior']
);

echo "Submitting analytics pipeline job...\n";
echo "Job ID: {$jobConfig->jobId}\n";
echo "Type: {$jobConfig->type->value}\n";

try {
    $jobResult = $processor->submitJob($jobConfig);
    $result = $jobResult->await();
    echo "Job submitted successfully:\n";
    echo json_encode($result, JSON_PRETTY_PRINT) . "\n";
    
    // Check job status
    echo "\nChecking job status...\n";
    $statusResult = $processor->getJobStatus($result['job_id']);
    $status = $statusResult->await();
    echo "Job status:\n";
    echo json_encode($status, JSON_PRETTY_PRINT) . "\n\n";
    
} catch (Exception $e) {
    echo "Error submitting job: " . $e->getMessage() . "\n\n";
}

// Example 5: Performance metrics
echo "=== Example 5: Performance Metrics ===\n";
try {
    $metricsResult = $processor->getMetrics();
    $metrics = $metricsResult->await();
    echo "System metrics:\n";
    echo json_encode($metrics, JSON_PRETTY_PRINT) . "\n\n";
} catch (Exception $e) {
    echo "Error getting metrics: " . $e->getMessage() . "\n\n";
}

// Cleanup
echo "=== Cleanup ===\n";
$processor->shutdown();
echo "Stream processing manager shut down successfully.\n";

echo "\n=== Example completed! ===\n";