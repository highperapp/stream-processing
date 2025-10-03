<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Tests\Unit;

use HighPerApp\HighPer\StreamProcessing\Core\StreamProcessingManager;
use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;

class StreamProcessingManagerTest extends TestCase
{
    private StreamProcessingManager $manager;
    private array $testConfig;

    protected function setUp(): void
    {
        $this->testConfig = [
            'preferred_engine' => 'hybrid',
            'hybrid' => [
                'load_balancing_strategy' => 'round_robin'
            ]
        ];
        
        $this->manager = new StreamProcessingManager(
            $this->testConfig,
            new NullLogger()
        );
    }

    public function testManagerCanBeCreated(): void
    {
        $this->assertInstanceOf(StreamProcessingManager::class, $this->manager);
    }

    public function testGetAvailableEngines(): void
    {
        $engines = $this->manager->getAvailableEngines();
        
        $this->assertIsArray($engines);
        $this->assertNotEmpty($engines);
        
        foreach ($engines as $name => $info) {
            $this->assertIsString($name);
            $this->assertArrayHasKey('name', $info);
            $this->assertArrayHasKey('class', $info);
            $this->assertArrayHasKey('healthy', $info);
            $this->assertArrayHasKey('capabilities', $info);
            $this->assertArrayHasKey('performance_tier', $info);
            $this->assertIsBool($info['healthy']);
        }
    }

    public function testProcessEventReturnsValidFuture(): void
    {
        $event = [
            'user_id' => 123,
            'action' => 'test_action',
            'timestamp' => time()
        ];

        $future = $this->manager->processEvent($event);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testProcessBatchReturnsValidFuture(): void
    {
        $events = [
            ['user_id' => 1, 'action' => 'view'],
            ['user_id' => 2, 'action' => 'purchase'],
            ['user_id' => 3, 'action' => 'review']
        ];

        $future = $this->manager->processBatch($events);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testExecuteQueryReturnsValidFuture(): void
    {
        $sql = "SELECT COUNT(*) as total FROM events";
        $parameters = [];

        $future = $this->manager->executeQuery($sql, $parameters);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testSubmitJobReturnsValidFuture(): void
    {
        $jobConfig = new JobConfig(
            jobId: 'test-job-' . uniqid(),
            type: JobType::BATCH_PROCESSING,
            config: ['test' => 'config']
        );

        $future = $this->manager->submitJob($jobConfig);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testGetMetricsReturnsValidData(): void
    {
        $metricsResult = $this->manager->getMetrics();
        $this->assertInstanceOf(\Amp\Future::class, $metricsResult);
        
        // Note: In a real test, you'd await the future and check the structure
        // but for unit tests, we're just testing the interface
    }

    public function testManagerWithDifferentEnginePreferences(): void
    {
        $configs = [
            ['preferred_engine' => 'auto'],
            ['preferred_engine' => 'hybrid'],
        ];

        foreach ($configs as $config) {
            $manager = new StreamProcessingManager($config, new NullLogger());
            $engines = $manager->getAvailableEngines();
            $this->assertNotEmpty($engines);
        }
    }

    public function testManagerHandlesInvalidEnginePreference(): void
    {
        $this->expectException(\InvalidArgumentException::class);
        
        new StreamProcessingManager([
            'preferred_engine' => 'nonexistent_engine'
        ], new NullLogger());
    }

    public function testManagerWithEmptyConfig(): void
    {
        $manager = new StreamProcessingManager([], new NullLogger());
        $engines = $manager->getAvailableEngines();
        
        // Should have at least hybrid engine available
        $this->assertNotEmpty($engines);
    }

    public function testShutdownDoesNotThrowException(): void
    {
        $this->expectNotToPerformAssertions();
        $this->manager->shutdown();
    }

    protected function tearDown(): void
    {
        $this->manager->shutdown();
    }
}