<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Tests\Unit\Core;

use HighPerApp\HighPer\StreamProcessing\Core\StreamProcessingManager;
use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;

class StreamProcessingManagerWithFallbackTest extends TestCase
{
    private StreamProcessingManager $manager;
    private NullLogger $logger;

    protected function setUp(): void
    {
        $this->logger = new NullLogger();
        $this->manager = new StreamProcessingManager(
            config: ['preferred_engine' => 'auto'],
            logger: $this->logger
        );
    }

    public function testManagerIncludesPurePHPEngine(): void
    {
        $engines = $this->manager->getAvailableEngines();
        
        $this->assertArrayHasKey('pure_php', $engines);
        $this->assertTrue($engines['pure_php']['healthy']);
        $this->assertEquals('basic', $engines['pure_php']['performance_tier']);
        $this->assertEquals('100%', $engines['pure_php']['capabilities']['compatibility']);
    }

    public function testManagerAlwaysHasAtLeastPurePHPEngine(): void
    {
        // Even in minimal environments, Pure PHP should always be available
        $minimalManager = new StreamProcessingManager([
            'rust_ffi' => ['enabled' => false],
            'python' => ['enabled' => false]
        ], $this->logger);

        $engines = $minimalManager->getAvailableEngines();
        
        $this->assertNotEmpty($engines);
        $this->assertArrayHasKey('pure_php', $engines);
        $this->assertTrue($engines['pure_php']['healthy']);
    }

    public function testManagerFallbackChain(): void
    {
        $engines = $this->manager->getAvailableEngines();
        
        // Should have multiple engines with Pure PHP as ultimate fallback
        $this->assertArrayHasKey('pure_php', $engines);
        $this->assertArrayHasKey('hybrid', $engines);
        
        // Pure PHP should always be healthy (no dependencies)
        $this->assertTrue($engines['pure_php']['healthy']);
    }

    public function testPurePHPEngineGuaranteedCompatibility(): void
    {
        $engines = $this->manager->getAvailableEngines();
        $purePHPEngine = $engines['pure_php'];
        
        $this->assertEquals('basic', $purePHPEngine['performance_tier']);
        $this->assertTrue($purePHPEngine['healthy']);
        $this->assertEquals('100%', $purePHPEngine['capabilities']['compatibility']);
        $this->assertTrue($purePHPEngine['capabilities']['guaranteed_availability']);
        $this->assertEmpty($purePHPEngine['capabilities']['dependencies']);
    }

    public function testManagerCanProcessEventsWithPurePHPFallback(): void
    {
        // Create a manager with only Pure PHP engine
        $fallbackManager = new StreamProcessingManager([
            'preferred_engine' => 'pure_php'
        ], $this->logger);

        $event = [
            'user_id' => 12345,
            'action' => 'fallback_test',
            'timestamp' => time(),
            'amount' => 99.99
        ];

        $future = $fallbackManager->processEvent($event);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testManagerCanProcessBatchesWithPurePHPFallback(): void
    {
        $fallbackManager = new StreamProcessingManager([
            'preferred_engine' => 'pure_php'
        ], $this->logger);

        $events = [
            ['user_id' => 1, 'action' => 'view', 'amount' => 10.00],
            ['user_id' => 2, 'action' => 'click', 'amount' => 25.00],
            ['user_id' => 3, 'action' => 'purchase', 'amount' => 150.00]
        ];

        $future = $fallbackManager->processBatch($events);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testManagerCanExecuteQueriesWithPurePHPFallback(): void
    {
        $fallbackManager = new StreamProcessingManager([
            'preferred_engine' => 'pure_php'
        ], $this->logger);

        $sql = "SELECT user_id, COUNT(*) as event_count FROM events GROUP BY user_id";
        $future = $fallbackManager->executeQuery($sql);
        
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testManagerCanSubmitJobsWithPurePHPFallback(): void
    {
        $fallbackManager = new StreamProcessingManager([
            'preferred_engine' => 'pure_php'
        ], $this->logger);

        $jobConfig = new JobConfig(
            jobId: 'fallback-job-' . uniqid(),
            type: JobType::BATCH_PROCESSING,
            config: [
                'batch_size' => 100,
                'format' => 'json'
            ]
        );

        $future = $fallbackManager->submitJob($jobConfig);
        $this->assertInstanceOf(\Amp\Future::class, $future);
    }

    public function testManagerHandlesAllJobTypesWithPurePHP(): void
    {
        $fallbackManager = new StreamProcessingManager([
            'preferred_engine' => 'pure_php'
        ], $this->logger);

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
                jobId: 'fallback-' . $jobType->value . '-' . uniqid(),
                type: $jobType,
                config: ['fallback_test' => true]
            );

            $future = $fallbackManager->submitJob($jobConfig);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }
    }

    public function testManagerPerformanceTierMapping(): void
    {
        $engines = $this->manager->getAvailableEngines();
        
        foreach ($engines as $name => $info) {
            $this->assertContains($info['performance_tier'], [
                'ultra_high', 'high', 'medium', 'basic'
            ]);
        }
        
        // Pure PHP should be 'basic' tier
        if (isset($engines['pure_php'])) {
            $this->assertEquals('basic', $engines['pure_php']['performance_tier']);
        }
    }

    public function testManagerFallbackInDegradedEnvironments(): void
    {
        // Simulate environment where only Pure PHP is available
        $degradedManager = new StreamProcessingManager([
            'preferred_engine' => 'auto',
            'rust_ffi' => ['enabled' => false],
            'python' => ['enabled' => false]
        ], $this->logger);

        $engines = $degradedManager->getAvailableEngines();
        
        // Should still have engines available (at least hybrid + pure_php)
        $this->assertNotEmpty($engines);
        $this->assertArrayHasKey('pure_php', $engines);
        $this->assertTrue($engines['pure_php']['healthy']);
    }

    public function testManagerMetricsIncludePurePHP(): void
    {
        $metrics = $this->manager->getMetrics();
        
        $this->assertIsArray($metrics);
        $this->assertArrayHasKey('engines', $metrics);
        $this->assertArrayHasKey('pure_php', $metrics['engines']);
        
        $purePHPMetrics = $metrics['engines']['pure_php'];
        $this->assertEquals('pure_php', $purePHPMetrics['engine']);
        $this->assertEquals('basic', $purePHPMetrics['performance_tier']);
        $this->assertEquals('none', $purePHPMetrics['dependencies']);
        $this->assertEquals('100%', $purePHPMetrics['compatibility']);
    }

    public function testManagerShutdownIncludesPurePHP(): void
    {
        // Test that shutdown works properly with Pure PHP engine
        $testManager = new StreamProcessingManager([
            'preferred_engine' => 'pure_php'
        ], $this->logger);

        // Should not throw any exceptions
        $this->expectNotToPerformAssertions();
        $testManager->shutdown();
    }

    public function testManagerHandlesHighVolumeWithPurePHP(): void
    {
        $fallbackManager = new StreamProcessingManager([
            'preferred_engine' => 'pure_php'
        ], $this->logger);

        // Test processing many events
        $futures = [];
        for ($i = 0; $i < 50; $i++) {
            $event = [
                'id' => $i,
                'user_id' => rand(1, 100),
                'action' => 'high_volume_test',
                'timestamp' => time()
            ];
            
            $futures[] = $fallbackManager->processEvent($event);
        }

        // All should return valid futures
        foreach ($futures as $future) {
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }
    }

    public function testManagerConfigurationFlexibility(): void
    {
        $configurations = [
            ['preferred_engine' => 'pure_php'],
            ['preferred_engine' => 'auto', 'pure_php' => ['buffer_size' => 2000]],
            ['pure_php' => ['memory_limit' => '512M', 'enable_debug' => true]]
        ];

        foreach ($configurations as $config) {
            $manager = new StreamProcessingManager($config, $this->logger);
            $engines = $manager->getAvailableEngines();
            
            $this->assertArrayHasKey('pure_php', $engines);
            $this->assertTrue($engines['pure_php']['healthy']);
        }
    }

    protected function tearDown(): void
    {
        $this->manager->shutdown();
    }
}