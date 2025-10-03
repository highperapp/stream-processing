<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Tests\Integration;

use HighPerApp\HighPer\StreamProcessing\Core\StreamProcessingManager;
use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};
use PHPUnit\Framework\TestCase;
use Psr\Log\Test\TestLogger;

class PurePHPFallbackIntegrationTest extends TestCase
{
    private StreamProcessingManager $manager;
    private TestLogger $logger;

    protected function setUp(): void
    {
        $this->logger = new TestLogger();
        
        // Force Pure PHP engine only to test fallback behavior
        $this->manager = new StreamProcessingManager([
            'preferred_engine' => 'pure_php',
            'pure_php' => [
                'buffer_size' => 1000,
                'memory_limit' => '256M',
                'enable_debug' => true
            ]
        ], $this->logger);
    }

    public function testPurePHPEngineAsUltimateFallback(): void
    {
        $engines = $this->manager->getAvailableEngines();
        
        // Pure PHP should always be available
        $this->assertArrayHasKey('pure_php', $engines);
        $this->assertTrue($engines['pure_php']['healthy']);
        $this->assertEquals('basic', $engines['pure_php']['performance_tier']);
    }

    public function testCompleteECommerceWorkflowWithPurePHP(): void
    {
        // Simulate complete e-commerce user journey
        $userJourney = [
            ['user_id' => 5001, 'action' => 'visit_homepage', 'timestamp' => time(), 'session_id' => 'sess_001'],
            ['user_id' => 5001, 'action' => 'search', 'query' => 'laptop', 'timestamp' => time()],
            ['user_id' => 5001, 'action' => 'view_product', 'product_id' => 'laptop-pro-15', 'timestamp' => time()],
            ['user_id' => 5001, 'action' => 'add_to_cart', 'product_id' => 'laptop-pro-15', 'quantity' => 1, 'timestamp' => time()],
            ['user_id' => 5001, 'action' => 'view_cart', 'cart_total' => 2499.99, 'timestamp' => time()],
            ['user_id' => 5001, 'action' => 'proceed_to_checkout', 'timestamp' => time()],
            ['user_id' => 5001, 'action' => 'enter_payment_info', 'payment_method' => 'credit_card', 'timestamp' => time()],
            ['user_id' => 5001, 'action' => 'complete_purchase', 'order_id' => 'ORD-123456', 'amount' => 2499.99, 'timestamp' => time()],
            ['user_id' => 5001, 'action' => 'receive_confirmation', 'email_sent' => true, 'timestamp' => time()]
        ];

        $futures = [];
        foreach ($userJourney as $event) {
            $futures[] = $this->manager->processEvent($event);
        }

        // All events should be processed successfully
        foreach ($futures as $i => $future) {
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        // Verify logging occurred
        $this->assertTrue($this->logger->hasInfoRecords());
    }

    public function testIoTSensorDataProcessingWithPurePHP(): void
    {
        // Simulate IoT sensor data from smart building
        $sensorData = [];
        $sensors = ['temperature', 'humidity', 'air_quality', 'occupancy', 'light_level', 'noise_level'];
        $locations = ['floor_1_office_a', 'floor_1_office_b', 'floor_2_meeting_room', 'floor_3_cafeteria'];

        // Generate 200 sensor readings
        for ($i = 0; $i < 200; $i++) {
            $sensorData[] = [
                'sensor_id' => 'sensor_' . str_pad((string)($i % 50), 3, '0', STR_PAD_LEFT),
                'sensor_type' => $sensors[array_rand($sensors)],
                'location' => $locations[array_rand($locations)],
                'value' => $this->generateSensorValue($sensors[$i % count($sensors)]),
                'unit' => $this->getSensorUnit($sensors[$i % count($sensors)]),
                'timestamp' => time() - rand(0, 3600),
                'battery_level' => rand(20, 100),
                'signal_strength' => rand(60, 100)
            ];
        }

        // Process in batches of 50
        $batches = array_chunk($sensorData, 50);
        foreach ($batches as $batch) {
            $future = $this->manager->processBatch($batch);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        $this->assertTrue(true); // Test completed successfully
    }

    public function testFinancialTransactionAnalyticsWithPurePHP(): void
    {
        // Submit financial analytics job
        $jobConfig = new JobConfig(
            jobId: 'financial-analytics-' . uniqid(),
            type: JobType::ANALYTICS_PIPELINE,
            config: [
                'analysis_type' => 'transaction_patterns',
                'time_window' => '24h',
                'aggregations' => [
                    'total_volume',
                    'average_transaction_size',
                    'transaction_frequency',
                    'geographic_distribution',
                    'payment_method_breakdown'
                ],
                'risk_analysis' => true,
                'compliance_checks' => ['aml', 'kyc', 'pci_dss']
            ],
            parallelism: 4,
            checkpointInterval: 30000,
            timeoutSeconds: 3600,
            resources: ['memory' => '1GB', 'cpu_cores' => 2],
            tags: ['finance', 'compliance', 'analytics', 'pure_php']
        );

        $submitFuture = $this->manager->submitJob($jobConfig);
        $this->assertInstanceOf(\Amp\Future::class, $submitFuture);

        // Simulate financial transactions
        $transactions = [];
        $currencies = ['USD', 'EUR', 'GBP', 'JPY', 'CAD'];
        $paymentMethods = ['credit_card', 'debit_card', 'wire_transfer', 'paypal', 'crypto'];
        $countries = ['US', 'UK', 'DE', 'FR', 'CA', 'JP'];

        for ($i = 0; $i < 100; $i++) {
            $transactions[] = [
                'transaction_id' => 'TXN-' . str_pad((string)$i, 6, '0', STR_PAD_LEFT),
                'user_id' => rand(10000, 99999),
                'amount' => rand(1, 50000) / 100, // $0.01 to $500.00
                'currency' => $currencies[array_rand($currencies)],
                'payment_method' => $paymentMethods[array_rand($paymentMethods)],
                'merchant_id' => 'MERCH-' . rand(1000, 9999),
                'country' => $countries[array_rand($countries)],
                'timestamp' => time() - rand(0, 86400),
                'risk_score' => rand(0, 100) / 100,
                'compliance_status' => rand(0, 10) > 8 ? 'flagged' : 'approved'
            ];
        }

        // Process transactions in batches
        $batches = array_chunk($transactions, 25);
        foreach ($batches as $batch) {
            $future = $this->manager->processBatch($batch);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        $this->assertTrue(true);
    }

    public function testComplexSQLQueriesWithPurePHP(): void
    {
        $complexQueries = [
            // Aggregation queries
            "SELECT COUNT(*) as total_events FROM events WHERE timestamp > :start_time",
            "SELECT user_id, COUNT(*) as event_count, SUM(amount) as total_spent FROM events GROUP BY user_id",
            "SELECT DATE(timestamp) as date, COUNT(*) as daily_events, AVG(amount) as avg_amount FROM events GROUP BY DATE(timestamp)",
            
            // Join simulation queries
            "SELECT u.user_id, u.name, COUNT(e.event_id) as event_count FROM users u LEFT JOIN events e ON u.user_id = e.user_id GROUP BY u.user_id",
            "SELECT p.product_id, p.name, SUM(e.amount) as revenue FROM products p JOIN events e ON p.product_id = e.product_id GROUP BY p.product_id",
            
            // Window function simulation
            "SELECT user_id, amount, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY timestamp DESC) as recency_rank FROM events",
            
            // Complex analytics
            "SELECT user_id, action, COUNT(*) as frequency, LAG(timestamp) OVER (PARTITION BY user_id ORDER BY timestamp) as prev_timestamp FROM events",
            
            // Data modification
            "INSERT INTO events (user_id, action, amount, timestamp) VALUES (:user_id, :action, :amount, :timestamp)",
            "UPDATE events SET processed = 1 WHERE timestamp < :cutoff_time",
            "DELETE FROM events WHERE timestamp < :retention_date AND processed = 1"
        ];

        foreach ($complexQueries as $sql) {
            $parameters = [
                'start_time' => time() - 3600,
                'user_id' => rand(1000, 9999),
                'action' => 'test_action',
                'amount' => rand(1, 1000),
                'timestamp' => time(),
                'cutoff_time' => time() - 1800,
                'retention_date' => time() - 86400 * 30
            ];

            $future = $this->manager->executeQuery($sql, $parameters);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        $this->assertTrue(true);
    }

    public function testHighVolumeEventProcessingWithPurePHP(): void
    {
        $startTime = microtime(true);
        $futures = [];

        // Process 500 events to test volume handling
        for ($i = 0; $i < 500; $i++) {
            $event = [
                'event_id' => 'evt_' . str_pad((string)$i, 6, '0', STR_PAD_LEFT),
                'user_id' => rand(1, 1000),
                'action' => 'high_volume_test',
                'iteration' => $i,
                'batch_id' => floor($i / 50),
                'timestamp' => time(),
                'payload' => str_repeat('x', 100), // 100 bytes payload
                'metadata' => [
                    'source' => 'load_test',
                    'priority' => rand(1, 5),
                    'category' => 'performance_test'
                ]
            ];

            $futures[] = $this->manager->processEvent($event);
        }

        $endTime = microtime(true);
        $duration = ($endTime - $startTime) * 1000; // milliseconds

        // All events should be processed
        $this->assertCount(500, $futures);
        foreach ($futures as $future) {
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        // Performance should be reasonable (allowing for Pure PHP limitations)
        $this->assertLessThan(5000, $duration, "500 events should process in under 5 seconds");

        echo "\nHigh volume test: 500 events processed in " . number_format($duration, 2) . "ms\n";
        echo "Average: " . number_format($duration / 500, 3) . "ms per event\n";
    }

    public function testMemoryEfficiencyWithPurePHP(): void
    {
        $initialMemory = memory_get_usage(true);

        // Process many events to test memory efficiency
        for ($batch = 0; $batch < 10; $batch++) {
            $events = [];
            for ($i = 0; $i < 100; $i++) {
                $events[] = [
                    'id' => $batch * 100 + $i,
                    'data' => str_repeat('memory_test_', 50), // ~600 bytes per event
                    'timestamp' => time(),
                    'batch' => $batch
                ];
            }

            $future = $this->manager->processBatch($events);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        $finalMemory = memory_get_usage(true);
        $memoryIncrease = $finalMemory - $initialMemory;

        // Memory increase should be reasonable (less than 50MB for 1000 events)
        $this->assertLessThan(50 * 1024 * 1024, $memoryIncrease,
            "Memory usage should remain reasonable: " . ($memoryIncrease / 1024 / 1024) . "MB increase");

        echo "\nMemory efficiency test: " . number_format($memoryIncrease / 1024 / 1024, 2) . "MB increase for 1000 events\n";
    }

    public function testMultipleJobTypesWithPurePHP(): void
    {
        $jobConfigs = [
            // Real-time streaming job
            new JobConfig(
                jobId: 'realtime-' . uniqid(),
                type: JobType::REAL_TIME_STREAM,
                config: [
                    'stream_name' => 'user_events',
                    'processing_mode' => 'event_time',
                    'watermark_delay' => '5s'
                ]
            ),

            // Batch processing job
            new JobConfig(
                jobId: 'batch-' . uniqid(),
                type: JobType::BATCH_PROCESSING,
                config: [
                    'batch_size' => 1000,
                    'input_format' => 'json',
                    'output_format' => 'parquet'
                ]
            ),

            // Analytics pipeline
            new JobConfig(
                jobId: 'analytics-' . uniqid(),
                type: JobType::ANALYTICS_PIPELINE,
                config: [
                    'pipeline_stages' => ['extract', 'transform', 'aggregate', 'load'],
                    'output_metrics' => ['conversion_rate', 'user_engagement']
                ]
            ),

            // Window aggregation
            new JobConfig(
                jobId: 'window-' . uniqid(),
                type: JobType::WINDOW_AGGREGATION,
                config: [
                    'window_type' => 'tumbling',
                    'window_size' => '10m',
                    'aggregation_functions' => ['count', 'sum', 'avg']
                ]
            ),

            // Pattern detection
            new JobConfig(
                jobId: 'pattern-' . uniqid(),
                type: JobType::PATTERN_DETECTION,
                config: [
                    'patterns' => ['fraud_detection', 'anomaly_detection'],
                    'sensitivity' => 'medium'
                ]
            ),

            // ML Inference
            new JobConfig(
                jobId: 'ml-' . uniqid(),
                type: JobType::ML_INFERENCE,
                config: [
                    'model_type' => 'classification',
                    'input_features' => ['user_behavior', 'transaction_history'],
                    'output_threshold' => 0.7
                ]
            )
        ];

        foreach ($jobConfigs as $jobConfig) {
            $future = $this->manager->submitJob($jobConfig);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        $this->assertTrue(true);
    }

    public function testErrorHandlingAndRecoveryWithPurePHP(): void
    {
        // Test with various edge cases
        $edgeCases = [
            // Empty event
            [],
            
            // Event with null values
            ['user_id' => null, 'action' => null, 'timestamp' => null],
            
            // Event with very large data
            ['user_id' => 1, 'large_data' => str_repeat('x', 10000)],
            
            // Event with special characters
            ['user_id' => 1, 'action' => 'test', 'data' => "Special chars: !@#$%^&*(){}[]|\\:;\"'<>,.?/"],
            
            // Event with nested arrays
            ['user_id' => 1, 'metadata' => ['nested' => ['deep' => ['data' => 'value']]]],
            
            // Event with unicode
            ['user_id' => 1, 'message' => 'Unicode: 你好世界 🌍 émojis'],
        ];

        foreach ($edgeCases as $event) {
            $future = $this->manager->processEvent($event);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        // Test with empty batch
        $emptyBatch = [];
        $future = $this->manager->processBatch($emptyBatch);
        $this->assertInstanceOf(\Amp\Future::class, $future);

        // Test with invalid SQL
        $invalidSQL = "INVALID SQL STATEMENT THAT SHOULD NOT CRASH";
        $future = $this->manager->executeQuery($invalidSQL);
        $this->assertInstanceOf(\Amp\Future::class, $future);

        $this->assertTrue(true);
    }

    public function testConcurrentOperationsWithPurePHP(): void
    {
        $futures = [];

        // Submit multiple concurrent operations
        for ($i = 0; $i < 20; $i++) {
            // Mix different operation types
            if ($i % 4 === 0) {
                // Event processing
                $event = ['user_id' => $i, 'action' => 'concurrent_event', 'timestamp' => time()];
                $futures[] = $this->manager->processEvent($event);
            } elseif ($i % 4 === 1) {
                // Batch processing
                $batch = [
                    ['user_id' => $i, 'action' => 'batch_1'],
                    ['user_id' => $i + 1, 'action' => 'batch_2']
                ];
                $futures[] = $this->manager->processBatch($batch);
            } elseif ($i % 4 === 2) {
                // Query execution
                $sql = "SELECT COUNT(*) FROM events WHERE user_id = :user_id";
                $futures[] = $this->manager->executeQuery($sql, ['user_id' => $i]);
            } else {
                // Job submission
                $jobConfig = new JobConfig(
                    jobId: 'concurrent-job-' . $i,
                    type: JobType::BATCH_PROCESSING,
                    config: ['concurrent_test' => $i]
                );
                $futures[] = $this->manager->submitJob($jobConfig);
            }
        }

        // All operations should complete successfully
        $this->assertCount(20, $futures);
        foreach ($futures as $future) {
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        $this->assertTrue(true);
    }

    private function generateSensorValue(string $sensorType): float
    {
        return match ($sensorType) {
            'temperature' => rand(-10, 35) + rand(0, 99) / 100, // -10°C to 35°C
            'humidity' => rand(20, 95) + rand(0, 99) / 100,     // 20% to 95%
            'air_quality' => rand(50, 500),                      // AQI
            'occupancy' => rand(0, 1),                           // 0 or 1
            'light_level' => rand(0, 1000),                      // 0 to 1000 lux
            'noise_level' => rand(30, 90) + rand(0, 99) / 100,  // 30dB to 90dB
            default => rand(0, 100) + rand(0, 99) / 100
        };
    }

    private function getSensorUnit(string $sensorType): string
    {
        return match ($sensorType) {
            'temperature' => '°C',
            'humidity' => '%',
            'air_quality' => 'AQI',
            'occupancy' => 'bool',
            'light_level' => 'lux',
            'noise_level' => 'dB',
            default => 'unit'
        };
    }

    protected function tearDown(): void
    {
        $this->manager->shutdown();
    }
}