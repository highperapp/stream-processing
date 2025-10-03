<?php

declare(strict_types=1);

/**
 * Laravel Integration Example for HighPer Stream Processing
 * 
 * This example demonstrates how to integrate the HighPer Stream Processing
 * library with a Laravel application.
 */

namespace App\Providers;

use Illuminate\Support\ServiceProvider;
use HighPerApp\HighPer\StreamProcessing\Core\StreamProcessingManager;
use Psr\Log\LoggerInterface;

/**
 * Service Provider for Stream Processing
 */
class StreamProcessingServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->app->singleton(StreamProcessingManager::class, function ($app) {
            return new StreamProcessingManager(
                config: config('stream_processing'),
                logger: $app->make(LoggerInterface::class)
            );
        });

        $this->app->alias(StreamProcessingManager::class, 'stream.processor');
    }

    public function boot(): void
    {
        $this->publishes([
            __DIR__.'/../config/stream_processing.php' => config_path('stream_processing.php'),
        ], 'stream-processing-config');
    }
}

// Configuration file: config/stream_processing.php
return [
    /*
    |--------------------------------------------------------------------------
    | Stream Processing Engine
    |--------------------------------------------------------------------------
    |
    | Preferred engine: 'auto', 'rust_ffi', 'hybrid', 'python'
    | 'auto' will automatically detect the best available engine
    |
    */
    'preferred_engine' => env('STREAM_PROCESSING_ENGINE', 'auto'),

    /*
    |--------------------------------------------------------------------------
    | Rust FFI Configuration
    |--------------------------------------------------------------------------
    |
    | Configuration for native Rust FFI integration
    |
    */
    'rust_ffi' => [
        'arroyo_lib_path' => env('ARROYO_LIB_PATH', base_path('libs/libarroyo_php.so')),
        'datafusion_lib_path' => env('DATAFUSION_LIB_PATH', base_path('libs/libdatafusion_php.so')),
    ],

    /*
    |--------------------------------------------------------------------------
    | Hybrid Engine Configuration
    |--------------------------------------------------------------------------
    |
    | Configuration for hybrid multi-engine architecture
    |
    */
    'hybrid' => [
        'load_balancing_strategy' => env('HYBRID_LOAD_BALANCING', 'round_robin'),
        'fallback_enabled' => env('HYBRID_FALLBACK_ENABLED', true),
    ],

    /*
    |--------------------------------------------------------------------------
    | Python Wrapper Configuration
    |--------------------------------------------------------------------------
    |
    | Configuration for Apache Spark/Flink integration via Python
    |
    */
    'python' => [
        'python_executable' => env('PYTHON_EXECUTABLE', 'python3'),
        'spark_home' => env('SPARK_HOME', '/opt/spark'),
        'flink_home' => env('FLINK_HOME', '/opt/flink'),
        'spark_master' => env('SPARK_MASTER', 'local[*]'),
    ],

    /*
    |--------------------------------------------------------------------------
    | Worker Pool Configuration
    |--------------------------------------------------------------------------
    |
    | Configuration for AMPHP parallel worker pool
    |
    */
    'worker_pool' => [
        'size' => env('STREAM_WORKER_POOL_SIZE', 4),
        'timeout' => env('STREAM_WORKER_TIMEOUT', 300),
    ],
];

namespace App\Http\Controllers;

use Illuminate\Http\Request;
use Illuminate\Http\JsonResponse;
use HighPerApp\HighPer\StreamProcessing\Core\StreamProcessingManager;
use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};
use Exception;

/**
 * Stream Processing Controller
 */
class StreamProcessingController extends Controller
{
    public function __construct(
        private StreamProcessingManager $processor
    ) {}

    /**
     * Process a single event in real-time
     */
    public function processEvent(Request $request): JsonResponse
    {
        $validated = $request->validate([
            'user_id' => 'required|integer',
            'action' => 'required|string',
            'data' => 'sometimes|array',
            'timestamp' => 'sometimes|integer'
        ]);

        $event = array_merge($validated, [
            'timestamp' => $validated['timestamp'] ?? time(),
            'session_id' => $request->session()->getId(),
            'ip_address' => $request->ip(),
        ]);

        try {
            $result = $this->processor->processEvent($event);
            $processedEvent = $result->await();

            return response()->json([
                'success' => true,
                'data' => $processedEvent,
                'processing_time_ms' => $processedEvent['processing_time_ms'] ?? null
            ]);

        } catch (Exception $e) {
            return response()->json([
                'success' => false,
                'error' => $e->getMessage()
            ], 500);
        }
    }

    /**
     * Process a batch of events
     */
    public function processBatch(Request $request): JsonResponse
    {
        $validated = $request->validate([
            'events' => 'required|array|min:1|max:1000',
            'events.*.user_id' => 'required|integer',
            'events.*.action' => 'required|string',
            'events.*.data' => 'sometimes|array'
        ]);

        try {
            $result = $this->processor->processBatch($validated['events']);
            $batchResult = $result->await();

            return response()->json([
                'success' => true,
                'batch_size' => count($validated['events']),
                'data' => $batchResult
            ]);

        } catch (Exception $e) {
            return response()->json([
                'success' => false,
                'error' => $e->getMessage()
            ], 500);
        }
    }

    /**
     * Execute SQL analytics query
     */
    public function executeQuery(Request $request): JsonResponse
    {
        $validated = $request->validate([
            'sql' => 'required|string|max:10000',
            'parameters' => 'sometimes|array'
        ]);

        try {
            $result = $this->processor->executeQuery(
                $validated['sql'],
                $validated['parameters'] ?? []
            );
            $queryResult = $result->await();

            return response()->json([
                'success' => true,
                'data' => $queryResult
            ]);

        } catch (Exception $e) {
            return response()->json([
                'success' => false,
                'error' => $e->getMessage()
            ], 500);
        }
    }

    /**
     * Submit an analytics job
     */
    public function submitJob(Request $request): JsonResponse
    {
        $validated = $request->validate([
            'type' => 'required|string|in:real_time_stream,batch_processing,sql_query,analytics_pipeline',
            'config' => 'required|array',
            'parallelism' => 'sometimes|integer|min:1|max:32',
            'timeout_seconds' => 'sometimes|integer|min:60|max:7200'
        ]);

        $jobConfig = new JobConfig(
            jobId: 'laravel-job-' . uniqid(),
            type: JobType::from($validated['type']),
            config: $validated['config'],
            parallelism: $validated['parallelism'] ?? null,
            timeoutSeconds: $validated['timeout_seconds'] ?? null
        );

        try {
            $result = $this->processor->submitJob($jobConfig);
            $jobResult = $result->await();

            return response()->json([
                'success' => true,
                'job_id' => $jobResult['job_id'],
                'data' => $jobResult
            ]);

        } catch (Exception $e) {
            return response()->json([
                'success' => false,
                'error' => $e->getMessage()
            ], 500);
        }
    }

    /**
     * Get job status
     */
    public function getJobStatus(string $jobId): JsonResponse
    {
        try {
            $result = $this->processor->getJobStatus($jobId);
            $status = $result->await();

            return response()->json([
                'success' => true,
                'data' => $status
            ]);

        } catch (Exception $e) {
            return response()->json([
                'success' => false,
                'error' => $e->getMessage()
            ], 404);
        }
    }

    /**
     * Cancel a running job
     */
    public function cancelJob(string $jobId): JsonResponse
    {
        try {
            $result = $this->processor->cancelJob($jobId);
            $cancelResult = $result->await();

            return response()->json([
                'success' => true,
                'data' => $cancelResult
            ]);

        } catch (Exception $e) {
            return response()->json([
                'success' => false,
                'error' => $e->getMessage()
            ], 404);
        }
    }

    /**
     * Get system metrics and engine status
     */
    public function getMetrics(): JsonResponse
    {
        try {
            $result = $this->processor->getMetrics();
            $metrics = $result->await();

            $engines = $this->processor->getAvailableEngines();

            return response()->json([
                'success' => true,
                'data' => [
                    'engines' => $engines,
                    'metrics' => $metrics,
                    'timestamp' => time()
                ]
            ]);

        } catch (Exception $e) {
            return response()->json([
                'success' => false,
                'error' => $e->getMessage()
            ], 500);
        }
    }
}

// API Routes (routes/api.php)
use App\Http\Controllers\StreamProcessingController;

Route::prefix('stream-processing')->group(function () {
    Route::post('/events', [StreamProcessingController::class, 'processEvent']);
    Route::post('/batch', [StreamProcessingController::class, 'processBatch']);
    Route::post('/query', [StreamProcessingController::class, 'executeQuery']);
    Route::post('/jobs', [StreamProcessingController::class, 'submitJob']);
    Route::get('/jobs/{jobId}', [StreamProcessingController::class, 'getJobStatus']);
    Route::delete('/jobs/{jobId}', [StreamProcessingController::class, 'cancelJob']);
    Route::get('/metrics', [StreamProcessingController::class, 'getMetrics']);
});

// Laravel Facade (optional)
namespace App\Facades;

use Illuminate\Support\Facades\Facade;
use HighPerApp\HighPer\StreamProcessing\Core\StreamProcessingManager;

/**
 * @method static \Amp\Future processEvent(array $event)
 * @method static \Amp\Future processBatch(array $events)
 * @method static \Amp\Future executeQuery(string $sql, array $parameters = [])
 * @method static \Amp\Future submitJob(\HighPerApp\HighPer\StreamProcessing\Contracts\JobConfig $config)
 * @method static array getAvailableEngines()
 * @method static \Amp\Future getMetrics()
 */
class StreamProcessor extends Facade
{
    protected static function getFacadeAccessor(): string
    {
        return StreamProcessingManager::class;
    }
}

// Usage in Laravel components:

// In a controller:
use App\Facades\StreamProcessor;

$result = StreamProcessor::processEvent($event)->await();

// In a job:
use Illuminate\Bus\Queueable;
use Illuminate\Queue\SerializesModels;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Contracts\Queue\ShouldQueue;
use App\Facades\StreamProcessor;

class ProcessAnalyticsJob implements ShouldQueue
{
    use Queueable, SerializesModels, InteractsWithQueue;

    public function handle(): void
    {
        $events = $this->getEventsToProcess();
        $result = StreamProcessor::processBatch($events)->await();
        
        // Handle result...
    }
}