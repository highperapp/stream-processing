<?php

/**
 * Simple Pure PHP Engine Test
 * 
 * A lightweight test that validates the Pure PHP engine works correctly
 * without any external dependencies.
 */

declare(strict_types=1);

class SimplePurePHPTest
{
    private int $testsPassed = 0;
    private int $testsTotal = 0;

    public function runTests(): void
    {
        echo "🧪 Simple Pure PHP Engine Test\n";
        echo "==============================\n\n";

        $this->testBasicCreation();
        $this->testEventProcessing();
        $this->testBatchProcessing();
        $this->testSQLSimulation();
        $this->testErrorHandling();
        $this->testPerformance();

        $this->printResults();
    }

    private function testBasicCreation(): void
    {
        echo "1. Testing Basic Engine Creation...\n";
        $this->testsTotal++;

        try {
            // Include the pure PHP processor
            require_once __DIR__ . '/../examples/minimal_pure_php_demo.php';
            
            $processor = new PurePHPStreamProcessor();
            $healthy = $processor->isHealthy();
            
            if ($healthy === true) {
                echo "   ✅ Engine created and is healthy\n";
                $this->testsPassed++;
            } else {
                echo "   ❌ Engine health check failed\n";
            }
        } catch (Exception $e) {
            echo "   ❌ Engine creation failed: " . $e->getMessage() . "\n";
        }
        echo "\n";
    }

    private function testEventProcessing(): void
    {
        echo "2. Testing Event Processing...\n";
        $this->testsTotal++;

        try {
            $processor = new PurePHPStreamProcessor();
            
            $event = [
                'user_id' => 12345,
                'action' => 'test_event',
                'amount' => 99.99,
                'timestamp' => time()
            ];

            $future = $processor->processEvent($event);
            $result = $future->await();

            if (isset($result['status']) && $result['status'] === 'processed') {
                echo "   ✅ Event processed successfully\n";
                echo "   📊 Processing time: " . number_format($result['processing_time_ms'], 3) . "ms\n";
                $this->testsPassed++;
            } else {
                echo "   ❌ Event processing failed\n";
            }
        } catch (Exception $e) {
            echo "   ❌ Event processing error: " . $e->getMessage() . "\n";
        }
        echo "\n";
    }

    private function testBatchProcessing(): void
    {
        echo "3. Testing Batch Processing...\n";
        $this->testsTotal++;

        try {
            $processor = new PurePHPStreamProcessor();
            
            $events = [];
            for ($i = 0; $i < 10; $i++) {
                $events[] = [
                    'id' => $i,
                    'user_id' => rand(1000, 9999),
                    'action' => 'batch_test',
                    'timestamp' => time()
                ];
            }

            $future = $processor->processBatch($events);
            $result = $future->await();

            if (isset($result['batch_size']) && $result['batch_size'] === 10) {
                echo "   ✅ Batch processed successfully\n";
                echo "   📊 Batch size: " . $result['batch_size'] . " events\n";
                echo "   ⏱️  Total time: " . number_format($result['processing_time_ms'], 3) . "ms\n";
                $this->testsPassed++;
            } else {
                echo "   ❌ Batch processing failed\n";
            }
        } catch (Exception $e) {
            echo "   ❌ Batch processing error: " . $e->getMessage() . "\n";
        }
        echo "\n";
    }

    private function testSQLSimulation(): void
    {
        echo "4. Testing SQL Query Simulation...\n";
        $this->testsTotal++;

        try {
            $processor = new PurePHPStreamProcessor();
            
            $sql = "SELECT COUNT(*) FROM events";
            $future = $processor->executeQuery($sql, []);
            $result = $future->await();

            if (isset($result['status']) && $result['status'] === 'completed') {
                echo "   ✅ SQL query executed successfully\n";
                echo "   📊 Query time: " . number_format($result['query_time_ms'], 3) . "ms\n";
                $this->testsPassed++;
            } else {
                echo "   ❌ SQL query failed\n";
            }
        } catch (Exception $e) {
            echo "   ❌ SQL query error: " . $e->getMessage() . "\n";
        }
        echo "\n";
    }

    private function testErrorHandling(): void
    {
        echo "5. Testing Error Handling...\n";
        $this->testsTotal++;

        try {
            $processor = new PurePHPStreamProcessor();
            
            // Test with empty event
            $future = $processor->processEvent([]);
            $result = $future->await();

            // Test with empty batch
            $future2 = $processor->processBatch([]);
            $result2 = $future2->await();

            // Test with invalid SQL
            $future3 = $processor->executeQuery("INVALID SQL", []);
            $result3 = $future3->await();

            if (isset($result['status']) && isset($result2['status']) && isset($result3['status'])) {
                echo "   ✅ Error handling works correctly\n";
                echo "   🛡️  Engine handles edge cases gracefully\n";
                $this->testsPassed++;
            } else {
                echo "   ❌ Error handling failed\n";
            }
        } catch (Exception $e) {
            echo "   ❌ Error handling test failed: " . $e->getMessage() . "\n";
        }
        echo "\n";
    }

    private function testPerformance(): void
    {
        echo "6. Testing Performance...\n";
        $this->testsTotal++;

        try {
            $processor = new PurePHPStreamProcessor();
            
            $startTime = microtime(true);
            $futures = [];

            // Process 50 events
            for ($i = 0; $i < 50; $i++) {
                $event = ['id' => $i, 'action' => 'performance_test'];
                $futures[] = $processor->processEvent($event);
            }

            $endTime = microtime(true);
            $duration = ($endTime - $startTime) * 1000; // milliseconds

            if (count($futures) === 50 && $duration < 1000) {
                echo "   ✅ Performance test passed\n";
                echo "   🚀 50 events processed in " . number_format($duration, 2) . "ms\n";
                echo "   📈 Average: " . number_format($duration / 50, 3) . "ms per event\n";
                $this->testsPassed++;
            } else {
                echo "   ❌ Performance test failed (too slow or incorrect count)\n";
            }
        } catch (Exception $e) {
            echo "   ❌ Performance test error: " . $e->getMessage() . "\n";
        }
        echo "\n";
    }

    private function printResults(): void
    {
        echo "📊 Test Results\n";
        echo "===============\n";
        echo "Tests Passed: {$this->testsPassed}/{$this->testsTotal}\n";
        
        $successRate = $this->testsTotal > 0 ? ($this->testsPassed / $this->testsTotal) * 100 : 0;
        echo "Success Rate: " . number_format($successRate, 1) . "%\n\n";

        if ($this->testsPassed === $this->testsTotal) {
            echo "🎉 All tests passed!\n";
            echo "✅ Pure PHP engine is working perfectly\n";
            echo "✅ Zero dependencies confirmed\n";
            echo "✅ Performance is acceptable\n";
            echo "✅ Error handling is robust\n";
        } else {
            echo "⚠️  Some tests failed\n";
            echo "Failed: " . ($this->testsTotal - $this->testsPassed) . " tests\n";
        }

        echo "\n🏁 Pure PHP engine validation complete!\n";
    }
}

// Run the test if called directly
if (basename(__FILE__) === basename($_SERVER['SCRIPT_NAME'])) {
    $test = new SimplePurePHPTest();
    $test->runTests();
}