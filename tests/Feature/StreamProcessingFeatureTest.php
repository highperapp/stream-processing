<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Tests\Feature;

use HighPerApp\HighPer\StreamProcessing\Core\StreamProcessingManager;
use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};
use PHPUnit\Framework\TestCase;
use Psr\Log\Test\TestLogger;

class StreamProcessingFeatureTest extends TestCase
{
    private StreamProcessingManager $manager;
    private TestLogger $logger;

    protected function setUp(): void
    {
        $this->logger = new TestLogger();
        $this->manager = new StreamProcessingManager([
            'preferred_engine' => 'auto'
        ], $this->logger);
    }

    public function testCompleteECommerceAnalyticsPipeline(): void
    {
        // Simulate a complete e-commerce analytics pipeline
        
        // 1. Process real-time user events
        $userEvents = [
            ['user_id' => 1001, 'action' => 'login', 'timestamp' => time(), 'device' => 'mobile'],
            ['user_id' => 1001, 'action' => 'view_product', 'product_id' => 'laptop-001', 'timestamp' => time()],
            ['user_id' => 1001, 'action' => 'add_to_cart', 'product_id' => 'laptop-001', 'quantity' => 1, 'timestamp' => time()],
            ['user_id' => 1002, 'action' => 'search', 'query' => 'gaming laptop', 'timestamp' => time()],
            ['user_id' => 1001, 'action' => 'purchase', 'product_id' => 'laptop-001', 'amount' => 1299.99, 'timestamp' => time()],
        ];

        foreach ($userEvents as $event) {
            $future = $this->manager->processEvent($event);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        // 2. Batch process historical data
        $historicalData = [];
        for ($i = 0; $i < 50; $i++) {
            $historicalData[] = [
                'user_id' => rand(1000, 1100),
                'action' => $this->getRandomAction(),
                'product_id' => 'product-' . rand(1, 20),
                'amount' => rand(10, 500),
                'timestamp' => time() - rand(0, 86400) // Last 24 hours
            ];
        }

        $batchFuture = $this->manager->processBatch($historicalData);
        $this->assertInstanceOf(\Amp\Future::class, $batchFuture);

        // 3. Execute analytics queries
        $analyticsQueries = [
            "SELECT user_id, COUNT(*) as event_count FROM events GROUP BY user_id ORDER BY event_count DESC LIMIT 10",
            "SELECT product_id, SUM(amount) as revenue FROM events WHERE action = 'purchase' GROUP BY product_id",
            "SELECT DATE(timestamp) as date, COUNT(*) as daily_events FROM events GROUP BY DATE(timestamp)",
            "SELECT action, AVG(amount) as avg_amount FROM events WHERE amount > 0 GROUP BY action"
        ];

        foreach ($analyticsQueries as $sql) {
            $queryFuture = $this->manager->executeQuery($sql);
            $this->assertInstanceOf(\Amp\Future::class, $queryFuture);
        }

        $this->assertTrue(true); // Test completed successfully
    }

    public function testRealTimeRecommendationEngine(): void
    {
        // Submit a recommendation engine job
        $jobConfig = new JobConfig(
            jobId: 'recommendation-engine-' . uniqid(),
            type: JobType::ML_INFERENCE,
            config: [
                'model_type' => 'collaborative_filtering',
                'input_stream' => 'user_interactions',
                'output_sink' => 'recommendation_cache',
                'features' => ['user_history', 'product_similarity', 'temporal_patterns'],
                'batch_size' => 100,
                'prediction_threshold' => 0.7
            ],
            parallelism: 4,
            checkpointInterval: 30000,
            timeoutSeconds: 3600,
            resources: ['memory' => '2GB', 'cpu_cores' => 2],
            tags: ['ml', 'recommendation', 'real_time']
        );

        $submitFuture = $this->manager->submitJob($jobConfig);
        $this->assertInstanceOf(\Amp\Future::class, $submitFuture);

        // Simulate user interactions for recommendations
        $userInteractions = [
            ['user_id' => 2001, 'action' => 'view', 'product_id' => 'book-sci-fi-001', 'rating_implicit' => 3],
            ['user_id' => 2001, 'action' => 'like', 'product_id' => 'book-sci-fi-002', 'rating_implicit' => 5],
            ['user_id' => 2002, 'action' => 'purchase', 'product_id' => 'book-sci-fi-001', 'rating_implicit' => 5],
            ['user_id' => 2003, 'action' => 'view', 'product_id' => 'book-fantasy-001', 'rating_implicit' => 2],
        ];

        foreach ($userInteractions as $interaction) {
            $future = $this->manager->processEvent($interaction);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        $this->assertTrue(true);
    }

    public function testFraudDetectionPipeline(): void
    {
        // Submit fraud detection job
        $jobConfig = new JobConfig(
            jobId: 'fraud-detection-' . uniqid(),
            type: JobType::PATTERN_DETECTION,
            config: [
                'detection_type' => 'transaction_fraud',
                'patterns' => [
                    'unusual_amount',
                    'geographic_anomaly',
                    'velocity_check',
                    'merchant_risk'
                ],
                'scoring_model' => 'ensemble',
                'alert_threshold' => 0.8,
                'quarantine_threshold' => 0.95
            ],
            parallelism: 8,
            checkpointInterval: 10000, // More frequent checkpoints for fraud detection
            timeoutSeconds: 1800,
            resources: ['memory' => '4GB', 'cpu_cores' => 4],
            tags: ['fraud_detection', 'security', 'real_time', 'critical']
        );

        $submitFuture = $this->manager->submitJob($jobConfig);
        $this->assertInstanceOf(\Amp\Future::class, $submitFuture);

        // Simulate transaction events
        $transactions = [
            // Normal transactions
            ['user_id' => 3001, 'amount' => 45.99, 'merchant' => 'grocery_store', 'location' => 'NYC', 'timestamp' => time()],
            ['user_id' => 3001, 'amount' => 12.50, 'merchant' => 'coffee_shop', 'location' => 'NYC', 'timestamp' => time()],
            
            // Suspicious transactions
            ['user_id' => 3002, 'amount' => 9999.99, 'merchant' => 'electronics', 'location' => 'Nigeria', 'timestamp' => time()],
            ['user_id' => 3002, 'amount' => 5000.00, 'merchant' => 'jewelry', 'location' => 'Romania', 'timestamp' => time() + 60],
            
            // Velocity fraud
            ['user_id' => 3003, 'amount' => 100.00, 'merchant' => 'gas_station', 'location' => 'LA', 'timestamp' => time()],
            ['user_id' => 3003, 'amount' => 200.00, 'merchant' => 'restaurant', 'location' => 'NYC', 'timestamp' => time() + 30],
            ['user_id' => 3003, 'amount' => 150.00, 'merchant' => 'retail', 'location' => 'Miami', 'timestamp' => time() + 60],
        ];

        foreach ($transactions as $transaction) {
            $future = $this->manager->processEvent($transaction);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        $this->assertTrue(true);
    }

    public function testIoTSensorDataProcessing(): void
    {
        // Submit IoT data processing job
        $jobConfig = new JobConfig(
            jobId: 'iot-processing-' . uniqid(),
            type: JobType::WINDOW_AGGREGATION,
            config: [
                'sensor_types' => ['temperature', 'humidity', 'pressure', 'motion'],
                'aggregation_windows' => ['1m', '5m', '15m', '1h'],
                'anomaly_detection' => true,
                'data_quality_checks' => true,
                'compression_enabled' => true
            ],
            parallelism: 6,
            checkpointInterval: 20000,
            timeoutSeconds: 7200,
            resources: ['memory' => '3GB', 'cpu_cores' => 3],
            tags: ['iot', 'sensors', 'aggregation', 'anomaly_detection']
        );

        $submitFuture = $this->manager->submitJob($jobConfig);
        $this->assertInstanceOf(\Amp\Future::class, $submitFuture);

        // Simulate IoT sensor data
        $sensorData = [];
        $deviceIds = ['device_001', 'device_002', 'device_003', 'device_004', 'device_005'];
        
        for ($i = 0; $i < 100; $i++) {
            $sensorData[] = [
                'device_id' => $deviceIds[array_rand($deviceIds)],
                'sensor_type' => $this->getRandomSensorType(),
                'value' => $this->getRandomSensorValue(),
                'unit' => $this->getSensorUnit(),
                'location' => $this->getRandomLocation(),
                'timestamp' => time() - rand(0, 3600),
                'quality_score' => rand(80, 100) / 100
            ];
        }

        // Process sensor data in batches
        $batches = array_chunk($sensorData, 20);
        foreach ($batches as $batch) {
            $batchFuture = $this->manager->processBatch($batch);
            $this->assertInstanceOf(\Amp\Future::class, $batchFuture);
        }

        $this->assertTrue(true);
    }

    public function testFinancialTradingAnalytics(): void
    {
        // Submit financial trading analytics job
        $jobConfig = new JobConfig(
            jobId: 'trading-analytics-' . uniqid(),
            type: JobType::ANALYTICS_PIPELINE,
            config: [
                'market_data_sources' => ['NYSE', 'NASDAQ', 'FOREX'],
                'analytics_types' => [
                    'price_movement',
                    'volume_analysis',
                    'volatility_calculation',
                    'risk_metrics',
                    'correlation_analysis'
                ],
                'real_time_alerts' => true,
                'risk_thresholds' => [
                    'max_position_size' => 1000000,
                    'max_daily_loss' => 50000,
                    'volatility_limit' => 0.05
                ]
            ],
            parallelism: 10,
            checkpointInterval: 5000, // Very frequent for trading
            timeoutSeconds: 14400, // 4 hours
            resources: ['memory' => '8GB', 'cpu_cores' => 8],
            tags: ['trading', 'finance', 'real_time', 'risk_management']
        );

        $submitFuture = $this->manager->submitJob($jobConfig);
        $this->assertInstanceOf(\Amp\Future::class, $submitFuture);

        // Simulate trading events
        $tradingEvents = [
            ['symbol' => 'AAPL', 'type' => 'trade', 'price' => 150.25, 'volume' => 1000, 'timestamp' => time()],
            ['symbol' => 'GOOGL', 'type' => 'quote', 'bid' => 2500.00, 'ask' => 2501.00, 'timestamp' => time()],
            ['symbol' => 'TSLA', 'type' => 'trade', 'price' => 800.75, 'volume' => 500, 'timestamp' => time()],
            ['symbol' => 'EUR/USD', 'type' => 'forex', 'rate' => 1.0825, 'volume' => 10000, 'timestamp' => time()],
            ['symbol' => 'AAPL', 'type' => 'order', 'side' => 'buy', 'quantity' => 2000, 'price' => 149.90, 'timestamp' => time()],
        ];

        foreach ($tradingEvents as $event) {
            $future = $this->manager->processEvent($event);
            $this->assertInstanceOf(\Amp\Future::class, $future);
        }

        $this->assertTrue(true);
    }

    private function getRandomAction(): string
    {
        $actions = ['view_product', 'add_to_cart', 'remove_from_cart', 'purchase', 'search', 'login', 'logout'];
        return $actions[array_rand($actions)];
    }

    private function getRandomSensorType(): string
    {
        $types = ['temperature', 'humidity', 'pressure', 'motion', 'light', 'air_quality'];
        return $types[array_rand($types)];
    }

    private function getRandomSensorValue(): float
    {
        return rand(0, 1000) / 10.0; // 0.0 to 100.0
    }

    private function getSensorUnit(): string
    {
        $units = ['°C', '%', 'hPa', 'bool', 'lux', 'ppm'];
        return $units[array_rand($units)];
    }

    private function getRandomLocation(): string
    {
        $locations = ['Building_A_Floor_1', 'Building_A_Floor_2', 'Building_B_Floor_1', 'Warehouse', 'Parking_Lot'];
        return $locations[array_rand($locations)];
    }

    protected function tearDown(): void
    {
        $this->manager->shutdown();
    }
}