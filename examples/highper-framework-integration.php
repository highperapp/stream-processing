<?php

declare(strict_types=1);

/**
 * HighPer Framework Integration Example
 * 
 * This example demonstrates how to integrate the Stream Processing library
 * with the HighPer Framework for maximum performance.
 */

require __DIR__ . '/../vendor/autoload.php';

use HighPerApp\HighPer\Framework\Core\Application;
use HighPerApp\HighPer\StreamProcessing\Core\StreamProcessingManager;
use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};
use Amp\Http\Server\Response;
use Psr\Log\LoggerInterface;

// Create HighPer application
$app = new Application();

// Configure application
$app->configure([
    'app_name' => 'HighPer Stream Processing Demo',
    'debug' => true,
    'timezone' => 'UTC'
]);

// Register Stream Processing Manager as singleton
$app->getContainer()->singleton('stream.processor', function() use ($app) {
    $logger = $app->getContainer()->get(LoggerInterface::class);
    
    return new StreamProcessingManager([
        'preferred_engine' => 'rust_ffi',  // Prefer Rust FFI for best performance
        'rust_ffi' => [
            'arroyo_lib_path' => './libs/libarroyo_php.so',
            'datafusion_lib_path' => './libs/libdatafusion_php.so'
        ],
        'hybrid' => [
            'load_balancing_strategy' => 'round_robin',
            'fallback_enabled' => true
        ],
        'python' => [
            'python_executable' => 'python3',
            'spark_home' => '/opt/spark',
            'flink_home' => '/opt/flink'
        ]
    ], $logger);
});

// Health check endpoint
$app->get('/health', function() use ($app) {
    $processor = $app->getContainer()->get('stream.processor');
    $engines = $processor->getAvailableEngines();
    
    $healthy = count(array_filter($engines, fn($engine) => $engine['healthy'])) > 0;
    
    return new Response(
        status: $healthy ? 200 : 503,
        headers: ['content-type' => 'application/json'],
        body: json_encode([
            'status' => $healthy ? 'healthy' : 'unhealthy',
            'engines' => $engines,
            'timestamp' => time()
        ])
    );
});

// Real-time event processing endpoint
$app->post('/api/events', function($request) use ($app) {
    $processor = $app->getContainer()->get('stream.processor');
    
    try {
        $body = yield $request->getBody()->buffer();
        $event = json_decode($body, true);
        
        if (!$event) {
            return new Response(400, ['content-type' => 'application/json'], 
                json_encode(['error' => 'Invalid JSON']));
        }
        
        // Add metadata
        $event['processed_by'] = 'highper-framework';
        $event['received_at'] = microtime(true);
        
        $result = $processor->processEvent($event);
        $processedEvent = yield $result;
        
        return new Response(200, ['content-type' => 'application/json'],
            json_encode([
                'success' => true,
                'data' => $processedEvent,
                'processing_engine' => $processedEvent['engine'] ?? 'unknown'
            ]));
            
    } catch (\Throwable $e) {
        return new Response(500, ['content-type' => 'application/json'],
            json_encode([
                'success' => false,
                'error' => $e->getMessage()
            ]));
    }
});

// Batch processing endpoint with streaming response
$app->post('/api/batch', function($request) use ($app) {
    $processor = $app->getContainer()->get('stream.processor');
    
    try {
        $body = yield $request->getBody()->buffer();
        $data = json_decode($body, true);
        
        if (!isset($data['events']) || !is_array($data['events'])) {
            return new Response(400, ['content-type' => 'application/json'], 
                json_encode(['error' => 'Missing events array']));
        }
        
        $events = $data['events'];
        $batchSize = count($events);
        
        // Add batch metadata
        foreach ($events as &$event) {
            $event['batch_id'] = $data['batch_id'] ?? uniqid('batch_');
            $event['batch_size'] = $batchSize;
        }
        
        $startTime = microtime(true);
        $result = $processor->processBatch($events);
        $batchResult = yield $result;
        $processingTime = (microtime(true) - $startTime) * 1000;
        
        return new Response(200, ['content-type' => 'application/json'],
            json_encode([
                'success' => true,
                'batch_size' => $batchSize,
                'processing_time_ms' => $processingTime,
                'data' => $batchResult
            ]));
            
    } catch (\Throwable $e) {
        return new Response(500, ['content-type' => 'application/json'],
            json_encode([
                'success' => false,
                'error' => $e->getMessage()
            ]));
    }
});

// SQL analytics endpoint
$app->post('/api/analytics/query', function($request) use ($app) {
    $processor = $app->getContainer()->get('stream.processor');
    
    try {
        $body = yield $request->getBody()->buffer();
        $data = json_decode($body, true);
        
        if (!isset($data['sql'])) {
            return new Response(400, ['content-type' => 'application/json'], 
                json_encode(['error' => 'Missing SQL query']));
        }
        
        $sql = $data['sql'];
        $parameters = $data['parameters'] ?? [];
        
        $startTime = microtime(true);
        $result = $processor->executeQuery($sql, $parameters);
        $queryResult = yield $result;
        $queryTime = (microtime(true) - $startTime) * 1000;
        
        return new Response(200, ['content-type' => 'application/json'],
            json_encode([
                'success' => true,
                'query_time_ms' => $queryTime,
                'data' => $queryResult
            ]));
            
    } catch (\Throwable $e) {
        return new Response(500, ['content-type' => 'application/json'],
            json_encode([
                'success' => false,
                'error' => $e->getMessage()
            ]));
    }
});

// Job submission endpoint
$app->post('/api/jobs', function($request) use ($app) {
    $processor = $app->getContainer()->get('stream.processor');
    
    try {
        $body = yield $request->getBody()->buffer();
        $data = json_decode($body, true);
        
        $requiredFields = ['type', 'config'];
        foreach ($requiredFields as $field) {
            if (!isset($data[$field])) {
                return new Response(400, ['content-type' => 'application/json'], 
                    json_encode(['error' => "Missing required field: {$field}"]));
            }
        }
        
        $jobConfig = new JobConfig(
            jobId: $data['job_id'] ?? 'highper-' . uniqid(),
            type: JobType::from($data['type']),
            config: $data['config'],
            parallelism: $data['parallelism'] ?? null,
            checkpointInterval: $data['checkpoint_interval'] ?? null,
            timeoutSeconds: $data['timeout_seconds'] ?? 3600
        );
        
        $result = $processor->submitJob($jobConfig);
        $jobResult = yield $result;
        
        return new Response(201, ['content-type' => 'application/json'],
            json_encode([
                'success' => true,
                'job_id' => $jobResult['job_id'],
                'data' => $jobResult
            ]));
            
    } catch (\Throwable $e) {
        return new Response(500, ['content-type' => 'application/json'],
            json_encode([
                'success' => false,
                'error' => $e->getMessage()
            ]));
    }
});

// Job status endpoint
$app->get('/api/jobs/{id}', function($request, $id) use ($app) {
    $processor = $app->getContainer()->get('stream.processor');
    
    try {
        $result = $processor->getJobStatus($id);
        $status = yield $result;
        
        return new Response(200, ['content-type' => 'application/json'],
            json_encode([
                'success' => true,
                'data' => $status
            ]));
            
    } catch (\InvalidArgumentException $e) {
        return new Response(404, ['content-type' => 'application/json'],
            json_encode([
                'success' => false,
                'error' => 'Job not found'
            ]));
    } catch (\Throwable $e) {
        return new Response(500, ['content-type' => 'application/json'],
            json_encode([
                'success' => false,
                'error' => $e->getMessage()
            ]));
    }
});

// Job cancellation endpoint
$app->delete('/api/jobs/{id}', function($request, $id) use ($app) {
    $processor = $app->getContainer()->get('stream.processor');
    
    try {
        $result = $processor->cancelJob($id);
        $cancelResult = yield $result;
        
        return new Response(200, ['content-type' => 'application/json'],
            json_encode([
                'success' => true,
                'data' => $cancelResult
            ]));
            
    } catch (\InvalidArgumentException $e) {
        return new Response(404, ['content-type' => 'application/json'],
            json_encode([
                'success' => false,
                'error' => 'Job not found'
            ]));
    } catch (\Throwable $e) {
        return new Response(500, ['content-type' => 'application/json'],
            json_encode([
                'success' => false,
                'error' => $e->getMessage()
            ]));
    }
});

// Metrics and monitoring endpoint
$app->get('/api/metrics', function() use ($app) {
    $processor = $app->getContainer()->get('stream.processor');
    
    try {
        $result = $processor->getMetrics();
        $metrics = yield $result;
        
        $engines = $processor->getAvailableEngines();
        
        return new Response(200, ['content-type' => 'application/json'],
            json_encode([
                'success' => true,
                'data' => [
                    'engines' => $engines,
                    'metrics' => $metrics,
                    'framework' => 'highper',
                    'timestamp' => time()
                ]
            ]));
            
    } catch (\Throwable $e) {
        return new Response(500, ['content-type' => 'application/json'],
            json_encode([
                'success' => false,
                'error' => $e->getMessage()
            ]));
    }
});

// WebSocket endpoint for real-time event streaming
$app->get('/ws/events', function($request) use ($app) {
    $upgradeHeader = $request->getHeader('upgrade');
    
    if (strtolower($upgradeHeader) !== 'websocket') {
        return new Response(400, [], 'WebSocket upgrade required');
    }
    
    // WebSocket upgrade logic would go here
    // This is a placeholder for the actual WebSocket implementation
    return new Response(101, [
        'Upgrade' => 'websocket',
        'Connection' => 'Upgrade',
        'Sec-WebSocket-Accept' => 'placeholder'
    ]);
});

// Server-Sent Events endpoint for real-time metrics
$app->get('/sse/metrics', function() use ($app) {
    $processor = $app->getContainer()->get('stream.processor');
    
    // This would implement SSE streaming of metrics
    // Placeholder implementation
    return new Response(200, [
        'Content-Type' => 'text/event-stream',
        'Cache-Control' => 'no-cache',
        'Connection' => 'keep-alive'
    ], "data: " . json_encode(['timestamp' => time(), 'status' => 'connected']) . "\n\n");
});

// Middleware for request logging and performance monitoring
$app->use(function($request, $next) {
    $startTime = microtime(true);
    $method = $request->getMethod();
    $path = $request->getUri()->getPath();
    
    echo "[" . date('Y-m-d H:i:s') . "] {$method} {$path} - Started\n";
    
    $response = yield $next($request);
    
    $duration = (microtime(true) - $startTime) * 1000;
    $status = $response->getStatus();
    
    echo "[" . date('Y-m-d H:i:s') . "] {$method} {$path} - {$status} ({$duration:.2f}ms)\n";
    
    return $response->withHeader('X-Response-Time', $duration . 'ms')
                    ->withHeader('X-Powered-By', 'HighPer-Framework');
});

// Error handling middleware
$app->setErrorHandler(function(\Throwable $error) {
    $statusCode = $error instanceof \InvalidArgumentException ? 400 : 500;
    
    echo "[ERROR] " . $error->getMessage() . "\n";
    
    return new Response($statusCode, ['content-type' => 'application/json'], 
        json_encode([
            'success' => false,
            'error' => $error->getMessage(),
            'code' => $error->getCode(),
            'timestamp' => time()
        ]));
});

// Graceful shutdown handling
$app->onShutdown(function() use ($app) {
    echo "Shutting down HighPer application...\n";
    
    try {
        $processor = $app->getContainer()->get('stream.processor');
        $processor->shutdown();
        echo "Stream processor shut down successfully.\n";
    } catch (\Throwable $e) {
        echo "Error during shutdown: " . $e->getMessage() . "\n";
    }
});

// Start the application
echo "Starting HighPer Framework with Stream Processing...\n";
echo "Available endpoints:\n";
echo "  GET  /health                    - Health check\n";
echo "  POST /api/events                - Process single event\n";
echo "  POST /api/batch                 - Process batch of events\n";
echo "  POST /api/analytics/query       - Execute SQL query\n";
echo "  POST /api/jobs                  - Submit processing job\n";
echo "  GET  /api/jobs/{id}             - Get job status\n";
echo "  DELETE /api/jobs/{id}           - Cancel job\n";
echo "  GET  /api/metrics               - Get system metrics\n";
echo "  GET  /ws/events                 - WebSocket events stream\n";
echo "  GET  /sse/metrics               - Server-Sent Events metrics\n";
echo "\n";

// Run the application
$app->run(port: 8080);