<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Tests\Integration;

use HighPerApp\HighPer\StreamProcessing\Core\StreamProcessingManager;
use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};
use PHPUnit\Framework\TestCase;
use Psr\Log\Test\TestLogger;

class StreamProcessingIntegrationTest extends TestCase
{
    private StreamProcessingManager $manager;
    private TestLogger $logger;

    protected function setUp(): void
    {
        $this->logger = new TestLogger();
        $config = [
            'preferred_engine' => 'hybrid',
            'hybrid' => [
                'load_balancing_strategy' => 'round_robin'
            ]
        ];
        
        $this->manager = new StreamProcessingManager($config, $this->logger);
    }

    public function testCompleteEventProcessingWorkflow(): void
    {
        // Test single event processing
        $event = [
            'user_id' => 12345,
            'action' => 'integration_test',
            'product_id' => 'test-product',
            'timestamp' => time(),
            'metadata' => [
                'source' => 'integration_test',
                'session_id' => 'test-session-' . uniqid()
            ]
        ];

        $future = $this->manager->processEvent($event);
        $this->assertInstanceOf(\Amp\Future::class, $future);
        
        // Verify logging occurred
        $this->assertTrue($this->logger->hasInfoRecords());
    }

    public function testBatchProcessingWorkflow(): void
    {
        $events = [
            ['user_id' => 1, 'action' => 'view', 'timestamp' => time()],
            ['user_id' => 2, 'action' => 'click', 'timestamp' => time()],
            ['user_id' => 3, 'action' => 'purchase', 'amount' => 99.99, 'timestamp' => time()],
            ['user_id' => 1, 'action' => 'review', 'rating' => 5, 'timestamp' => time()],
            ['user_id' => 4, 'action' => 'view', 'timestamp' => time()]
        ];

        $future = $this->manager->processBatch($events);
        $this->assertInstanceOf(\Amp\Future::class, $future);
        
        // Verify that batch processing was initiated
        $this->assertTrue($this->logger->hasInfoRecords());
    }

    public function testQueryExecutionWorkflow(): void
    {
        $sql = "SELECT user_id, COUNT(*) as event_count, MAX(timestamp) as last_event 
                FROM events 
                WHERE timestamp > :start_time 
                GROUP BY user_id 
                ORDER BY event_count DESC";
        
        $parameters = [
            'start_time' => time() - 3600 // Last hour
        ];

        $future = $this->manager->executeQuery($sql, $parameters);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testJobSubmissionAndManagement(): void
    {
        $jobConfig = new JobConfig(
            jobId: 'integration-job-' . uniqid(),
            type: JobType::ANALYTICS_PIPELINE,
            config: [
                'pipeline_type' => 'user_behavior_analysis',
                'input_format' => 'json',
                'output_format' => 'parquet',
                'aggregation_window' => '5m'
            ],
            parallelism: 2,
            checkpointInterval: 60000,
            timeoutSeconds: 1800,
            resources: ['memory' => '1GB'],
            tags: ['integration_test', 'analytics']
        );

        // Submit job
        $submitFuture = $this->manager->submitJob($jobConfig);
        $this->assertInstanceOf(\Amp\Future::class, $submitFuture);

        // Test job status retrieval
        $statusFuture = $this->manager->getJobStatus($jobConfig->jobId);
        $this->assertInstanceOf(\Amp\Future::class, $statusFuture);

        // Test job cancellation
        $cancelFuture = $this->manager->cancelJob($jobConfig->jobId);
        $this->assertInstanceOf(\Amp\Future::class, $cancelFuture);
    }

    public function testEngineHealthAndCapabilities(): void
    {
        // Test engine health
        $engines = $this->manager->getAvailableEngines();
        $this->assertIsArray($engines);
        $this->assertNotEmpty($engines);

        foreach ($engines as $name => $info) {
            $this->assertArrayHasKey('healthy', $info);
            $this->assertArrayHasKey('capabilities', $info);
            $this->assertArrayHasKey('performance_tier', $info);
            $this->assertIsBool($info['healthy']);
            $this->assertIsArray($info['capabilities']);
            $this->assertIsString($info['performance_tier']);
        }
    }

    public function testMetricsCollection(): void
    {
        $future = $this->manager->getMetrics();
        $this->assertInstanceOf(\Amp\Future::class, $future);
        
        // Verify metrics collection was initiated
        $this->assertTrue($this->logger->hasInfoRecords());
    }

    public function testDifferentJobTypesRouting(): void
    {
        $jobTypes = [
            JobType::REAL_TIME_STREAM => ['stream_config' => 'realtime'],
            JobType::BATCH_PROCESSING => ['batch_size' => 1000],
            JobType::SQL_QUERY => ['sql' => 'SELECT * FROM test'],
            JobType::ANALYTICS_PIPELINE => ['pipeline' => 'user_analytics'],
            JobType::WINDOW_AGGREGATION => ['window_size' => '10m'],
            JobType::PATTERN_DETECTION => ['pattern' => 'fraud_detection']
        ];

        foreach ($jobTypes as $jobType => $config) {
            $jobConfig = new JobConfig(
                jobId: 'routing-test-' . $jobType->value . '-' . uniqid(),
                type: $jobType,
                config: $config
            );

            $future = $this->manager->submitJob($jobConfig);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }
    }

    public function testErrorHandlingAndLogging(): void
    {
        // Test with invalid event data
        $invalidEvent = []; // Empty event should be handled gracefully

        $future = $this->manager->processEvent($invalidEvent);
        $this->assertInstanceOf(\Amp\Future::class, $future);

        // Test with empty batch
        $emptyBatch = [];
        $batchFuture = $this->manager->processBatch($emptyBatch);
        $this->assertInstanceOf(\Amp\Future::class, $batchFuture);

        // Verify error handling was logged
        $this->assertTrue($this->logger->hasRecords('info')); // At least info records should exist
    }

    public function testConcurrentOperations(): void
    {
        $futures = [];

        // Submit multiple concurrent operations
        for ($i = 0; $i < 5; $i++) {
            $event = [
                'user_id' => $i,
                'action' => 'concurrent_test',
                'iteration' => $i,
                'timestamp' => time()
            ];
            $futures[] = $this->manager->processEvent($event);
        }

        // All should return valid futures
        foreach ($futures as $future) {
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }
    }

    public function testSystemResourceUsage(): void
    {
        $initialMemory = memory_get_usage(true);
        
        // Perform some operations
        $events = array_fill(0, 100, [
            'user_id' => rand(1, 1000),
            'action' => 'memory_test',
            'timestamp' => time()
        ]);

        $future = $this->manager->processBatch($events);
        $this->assertInstanceOf(\Amp\Future::class, $future);

        $finalMemory = memory_get_usage(true);
        
        // Memory usage should be reasonable (not more than 10MB increase)
        $memoryIncrease = $finalMemory - $initialMemory;
        $this->assertLessThan(10 * 1024 * 1024, $memoryIncrease, 
            "Memory usage increased by more than 10MB: " . ($memoryIncrease / 1024 / 1024) . "MB");
    }

    protected function tearDown(): void
    {
        $this->manager->shutdown();
    }
}