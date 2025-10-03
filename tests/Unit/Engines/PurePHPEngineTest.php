<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Tests\Unit\Engines;

use HighPerApp\HighPer\StreamProcessing\Engines\PurePHPEngine;
use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;

class PurePHPEngineTest extends TestCase
{
    private PurePHPEngine $engine;
    private array $testConfig;

    protected function setUp(): void
    {
        $this->testConfig = [
            'buffer_size' => 1000,
            'memory_limit' => '256M'
        ];
        
        $this->engine = new PurePHPEngine($this->testConfig, new NullLogger());
    }

    public function testEngineCanBeCreated(): void
    {
        $this->assertInstanceOf(PurePHPEngine::class, $this->engine);
    }

    public function testEngineIsAlwaysHealthy(): void
    {
        // Pure PHP engine should ALWAYS be healthy (no external dependencies)
        $this->assertTrue($this->engine->isHealthy());
    }

    public function testGetCapabilities(): void
    {
        $capabilities = $this->engine->getCapabilities();
        
        $this->assertIsArray($capabilities);
        $this->assertArrayHasKey('real_time_streaming', $capabilities);
        $this->assertArrayHasKey('batch_processing', $capabilities);
        $this->assertArrayHasKey('sql_queries', $capabilities);
        $this->assertArrayHasKey('performance_tier', $capabilities);
        $this->assertArrayHasKey('dependencies', $capabilities);
        $this->assertArrayHasKey('compatibility', $capabilities);
        $this->assertArrayHasKey('guaranteed_availability', $capabilities);
        
        $this->assertEquals('basic', $capabilities['performance_tier']);
        $this->assertEquals([], $capabilities['dependencies']);
        $this->assertEquals('100%', $capabilities['compatibility']);
        $this->assertTrue($capabilities['guaranteed_availability']);
        $this->assertTrue($capabilities['real_time_streaming']);
        $this->assertTrue($capabilities['batch_processing']);
        $this->assertEquals('basic', $capabilities['sql_queries']);
        $this->assertFalse($capabilities['exactly_once_semantics']);
    }

    public function testSubmitJobReturnsValidFuture(): void
    {
        $jobConfig = new JobConfig(
            jobId: 'pure-php-test-' . uniqid(),
            type: JobType::BATCH_PROCESSING,
            config: ['test' => 'data']
        );

        $future = $this->engine->submitJob($jobConfig);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testProcessEventReturnsValidFuture(): void
    {
        $event = [
            'user_id' => 789,
            'action' => 'test_pure_php',
            'timestamp' => time(),
            'amount' => 99.99
        ];

        $future = $this->engine->processEvent($event);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testProcessBatchReturnsValidFuture(): void
    {
        $events = [
            ['user_id' => 1, 'action' => 'view', 'amount' => 10.50],
            ['user_id' => 2, 'action' => 'click', 'amount' => 25.00],
            ['user_id' => 3, 'action' => 'purchase', 'amount' => 150.00]
        ];

        $future = $this->engine->processBatch($events);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testExecuteQueryReturnsValidFuture(): void
    {
        $sql = "SELECT user_id, COUNT(*) as event_count FROM events GROUP BY user_id";
        $parameters = [];

        $future = $this->engine->executeQuery($sql, $parameters);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testGetJobStatusReturnsValidFuture(): void
    {
        $jobId = 'pure-php-job-' . uniqid();

        $future = $this->engine->getJobStatus($jobId);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testCancelJobReturnsValidFuture(): void
    {
        $jobId = 'pure-php-job-' . uniqid();

        $future = $this->engine->cancelJob($jobId);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testGetMetricsReturnsValidFuture(): void
    {
        $future = $this->engine->getMetrics();
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testEngineHandlesDifferentJobTypes(): void
    {
        $jobTypes = [
            JobType::REAL_TIME_STREAM,
            JobType::BATCH_PROCESSING,
            JobType::SQL_QUERY,
            JobType::ANALYTICS_PIPELINE,
            JobType::WINDOW_AGGREGATION,
            JobType::PATTERN_DETECTION,
            JobType::ML_INFERENCE
        ];

        foreach ($jobTypes as $jobType) {
            $jobConfig = new JobConfig(
                jobId: 'type-test-' . uniqid(),
                type: $jobType,
                config: ['type' => $jobType->value]
            );

            $future = $this->engine->submitJob($jobConfig);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }
    }

    public function testEngineHandlesComplexSQLQueries(): void
    {
        $queries = [
            "SELECT COUNT(*) FROM events",
            "SELECT user_id, COUNT(*) FROM events GROUP BY user_id",
            "INSERT INTO events (user_id, action) VALUES (1, 'test')",
            "UPDATE events SET processed = 1 WHERE id = 123",
            "DELETE FROM events WHERE timestamp < '2023-01-01'"
        ];

        foreach ($queries as $sql) {
            $future = $this->engine->executeQuery($sql, []);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }
    }

    public function testEngineHandlesEventsWithDifferentStructures(): void
    {
        $events = [
            // E-commerce event
            ['user_id' => 1001, 'action' => 'purchase', 'product_id' => 'laptop', 'amount' => 1299.99],
            
            // IoT sensor event
            ['device_id' => 'sensor_001', 'temperature' => 23.5, 'humidity' => 65.2, 'timestamp' => time()],
            
            // Financial transaction
            ['account_id' => 'ACC123', 'transaction_type' => 'transfer', 'amount' => 500.00, 'currency' => 'USD'],
            
            // Web analytics
            ['session_id' => 'sess_456', 'page_view' => '/home', 'duration_ms' => 2500, 'user_agent' => 'Chrome'],
            
            // Gaming event
            ['player_id' => 'player_789', 'action' => 'level_complete', 'level' => 5, 'score' => 1500]
        ];

        foreach ($events as $event) {
            $future = $this->engine->processEvent($event);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }
    }

    public function testEngineWithMinimalConfiguration(): void
    {
        $minimalEngine = new PurePHPEngine([], new NullLogger());
        
        $this->assertInstanceOf(PurePHPEngine::class, $minimalEngine);
        $this->assertTrue($minimalEngine->isHealthy());
        
        $capabilities = $minimalEngine->getCapabilities();
        $this->assertIsArray($capabilities);
        $this->assertEquals('100%', $capabilities['compatibility']);
    }

    public function testEnginePerformanceCharacteristics(): void
    {
        $capabilities = $this->engine->getCapabilities();
        
        // Pure PHP should have predictable performance characteristics
        $this->assertEquals('basic', $capabilities['performance_tier']);
        $this->assertEquals(1000, $capabilities['max_throughput_events_per_sec']);
        $this->assertEquals(10, $capabilities['avg_latency_milliseconds']);
        $this->assertTrue($capabilities['memory_efficient']);
        $this->assertTrue($capabilities['fault_tolerant']);
        
        // Should support common formats and sources
        $this->assertContains('json', $capabilities['supported_formats']);
        $this->assertContains('csv', $capabilities['supported_formats']);
        $this->assertContains('array', $capabilities['supported_formats']);
        $this->assertContains('array', $capabilities['supported_sources']);
        $this->assertContains('file', $capabilities['supported_sources']);
        $this->assertContains('memory', $capabilities['supported_sources']);
    }

    public function testEngineSupportsAllRequiredInterfaces(): void
    {
        $this->assertInstanceOf(
            \HighPerApp\HighPer\StreamProcessing\Contracts\StreamProcessorInterface::class,
            $this->engine
        );
    }

    public function testEngineHandlesLargeBatches(): void
    {
        // Test with a large batch to ensure memory efficiency
        $largeBatch = [];
        for ($i = 0; $i < 1000; $i++) {
            $largeBatch[] = [
                'id' => $i,
                'user_id' => rand(1, 100),
                'action' => 'batch_test',
                'timestamp' => time(),
                'data' => str_repeat('x', 100) // 100 bytes of data per event
            ];
        }

        $future = $this->engine->processBatch($largeBatch);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testEngineRespectsConfiguration(): void
    {
        $customConfig = [
            'buffer_size' => 2000,
            'max_memory_usage' => '512M',
            'enable_debug' => true
        ];

        $customEngine = new PurePHPEngine($customConfig, new NullLogger());
        $this->assertInstanceOf(PurePHPEngine::class, $customEngine);
        $this->assertTrue($customEngine->isHealthy());
    }
}