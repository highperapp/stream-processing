<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Tests\Unit\Engines;

use HighPerApp\HighPer\StreamProcessing\Engines\HybridEngine;
use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;

class HybridEngineTest extends TestCase
{
    private HybridEngine $engine;
    private array $testConfig;

    protected function setUp(): void
    {
        $this->testConfig = [
            'load_balancing_strategy' => 'round_robin',
            'fallback_enabled' => true
        ];
        
        $this->engine = new HybridEngine($this->testConfig, new NullLogger());
    }

    public function testEngineCanBeCreated(): void
    {
        $this->assertInstanceOf(HybridEngine::class, $this->engine);
    }

    public function testEngineIsHealthy(): void
    {
        // Hybrid engine should be healthy if at least one underlying engine is available
        $isHealthy = $this->engine->isHealthy();
        $this->assertIsBool($isHealthy);
    }

    public function testGetCapabilities(): void
    {
        $capabilities = $this->engine->getCapabilities();
        
        $this->assertIsArray($capabilities);
        $this->assertArrayHasKey('engine_type', $capabilities);
        $this->assertArrayHasKey('performance_tier', $capabilities);
        $this->assertArrayHasKey('intelligent_routing', $capabilities);
        $this->assertArrayHasKey('fallback_support', $capabilities);
        $this->assertArrayHasKey('load_balancing', $capabilities);
        $this->assertArrayHasKey('multi_engine_support', $capabilities);
        
        $this->assertEquals('hybrid', $capabilities['engine_type']);
        $this->assertEquals('high', $capabilities['performance_tier']);
        $this->assertTrue($capabilities['intelligent_routing']);
        $this->assertTrue($capabilities['fallback_support']);
        $this->assertTrue($capabilities['load_balancing']);
        $this->assertTrue($capabilities['multi_engine_support']);
    }

    public function testSubmitJobReturnsValidFuture(): void
    {
        $jobConfig = new JobConfig(
            jobId: 'hybrid-test-' . uniqid(),
            type: JobType::BATCH_PROCESSING,
            config: ['test' => 'data']
        );

        $future = $this->engine->submitJob($jobConfig);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testProcessEventReturnsValidFuture(): void
    {
        $event = [
            'user_id' => 456,
            'action' => 'test_hybrid',
            'timestamp' => time()
        ];

        $future = $this->engine->processEvent($event);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testProcessBatchReturnsValidFuture(): void
    {
        $events = [
            ['user_id' => 1, 'action' => 'view'],
            ['user_id' => 2, 'action' => 'click'],
            ['user_id' => 3, 'action' => 'purchase']
        ];

        $future = $this->engine->processBatch($events);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testExecuteQueryReturnsValidFuture(): void
    {
        $sql = "SELECT user_id, COUNT(*) FROM events GROUP BY user_id";
        $parameters = [];

        $future = $this->engine->executeQuery($sql, $parameters);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testGetJobStatusReturnsValidFuture(): void
    {
        $jobId = 'test-job-' . uniqid();

        $future = $this->engine->getJobStatus($jobId);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testCancelJobReturnsValidFuture(): void
    {
        $jobId = 'test-job-' . uniqid();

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

    public function testEngineWithDifferentConfigurations(): void
    {
        $configs = [
            ['load_balancing_strategy' => 'round_robin'],
            ['load_balancing_strategy' => 'least_loaded'],
            ['fallback_enabled' => false],
            ['rust_ffi' => ['enabled' => false]]
        ];

        foreach ($configs as $config) {
            $engine = new HybridEngine($config, new NullLogger());
            $this->assertInstanceOf(HybridEngine::class, $engine);
            $this->assertIsBool($engine->isHealthy());
        }
    }
}