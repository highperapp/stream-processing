<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Core;

use Amp\Future;
use Amp\Parallel\Worker\WorkerPool;
use Amp\Parallel\Worker\ContextWorkerPool;
use HighPerApp\HighPer\StreamProcessing\Contracts\{StreamProcessorInterface, JobConfig, JobType};
use HighPerApp\HighPer\StreamProcessing\Engines\{
    RustFFIEngine,
    HybridEngine,
    PythonWrapperEngine,
    PurePHPEngine
};
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

/**
 * Stream Processing Manager - Orchestrates different processing engines
 * 
 * DESIGN DECISION: This library is STANDALONE and framework-agnostic
 * - Works with ANY PHP application (Laravel, Symfony, Pure PHP, HighPer Framework)
 * - Uses amphp/parallel for worker process isolation
 * - Internally uses PHP-FFI with Rust for maximum performance
 * - Provides fallback mechanisms for different deployment scenarios
 */
class StreamProcessingManager
{
    private WorkerPool $workerPool;
    private array $engines = [];
    private string $preferredEngine;
    private LoggerInterface $logger;
    private array $metrics = [];

    public function __construct(
        array $config = [],
        ?LoggerInterface $logger = null,
        ?WorkerPool $workerPool = null
    ) {
        $this->logger = $logger ?? new NullLogger();
        $this->workerPool = $workerPool ?? new ContextWorkerPool();
        $this->preferredEngine = $config['preferred_engine'] ?? 'auto';
        
        $this->initializeEngines($config);
        $this->detectOptimalEngine();
    }

    /**
     * Initialize available engines based on system capabilities
     */
    private function initializeEngines(array $config): void
    {
        // 1. Native Rust FFI Engine (Best Performance)
        if ($this->isRustFFIAvailable()) {
            $this->engines['rust_ffi'] = new RustFFIEngine(
                $config['rust_ffi'] ?? [],
                $this->logger
            );
            $this->logger->info('Rust FFI engine initialized');
        }

        // 2. Hybrid Engine (Balanced Performance/Flexibility)
        $this->engines['hybrid'] = new HybridEngine(
            $config['hybrid'] ?? [],
            $this->logger
        );
        $this->logger->info('Hybrid engine initialized');

        // 3. Python Wrapper Engine (Maximum Compatibility)
        if ($this->isPythonAvailable()) {
            $this->engines['python'] = new PythonWrapperEngine(
                $config['python'] ?? [],
                $this->logger
            );
            $this->logger->info('Python wrapper engine initialized');
        }

        // 4. Pure PHP Engine (Ultimate Fallback - ALWAYS available)
        $this->engines['pure_php'] = new PurePHPEngine(
            $config['pure_php'] ?? [],
            $this->logger
        );
        $this->logger->info('Pure PHP fallback engine initialized - guaranteed compatibility');

        if (empty($this->engines)) {
            throw new \RuntimeException('No stream processing engines available');
        }
    }

    /**
     * Automatically detect the best available engine
     */
    private function detectOptimalEngine(): void
    {
        if ($this->preferredEngine !== 'auto') {
            if (!isset($this->engines[$this->preferredEngine])) {
                throw new \InvalidArgumentException(
                    "Preferred engine '{$this->preferredEngine}' is not available"
                );
            }
            return;
        }

        // Auto-detect optimal engine based on capabilities
        $this->preferredEngine = match (true) {
            isset($this->engines['rust_ffi']) => 'rust_ffi',
            isset($this->engines['hybrid']) => 'hybrid',
            isset($this->engines['python']) => 'python',
            isset($this->engines['pure_php']) => 'pure_php',
            default => throw new \RuntimeException('No suitable engine found')
        };

        $this->logger->info("Auto-selected engine: {$this->preferredEngine}");
    }

    /**
     * Submit a stream processing job using amphp/parallel workers
     */
    public function submitJob(JobConfig $jobConfig): Future
    {
        $engine = $this->getEngineForJobType($jobConfig->type);
        
        return $this->workerPool->submit(new StreamProcessingTask(
            engineType: get_class($engine),
            jobConfig: $jobConfig,
            engineConfig: $this->getEngineConfig($engine)
        ));
    }

    /**
     * Process a single event in real-time
     */
    public function processEvent(array $event): Future
    {
        $engine = $this->getOptimalEngine();
        
        return $this->workerPool->submit(new EventProcessingTask(
            engineType: get_class($engine),
            event: $event,
            engineConfig: $this->getEngineConfig($engine)
        ));
    }

    /**
     * Process a batch of events
     */
    public function processBatch(array $events): Future
    {
        $engine = $this->getOptimalEngine();
        
        return $this->workerPool->submit(new BatchProcessingTask(
            engineType: get_class($engine),
            events: $events,
            engineConfig: $this->getEngineConfig($engine)
        ));
    }

    /**
     * Execute SQL query on streaming data
     */
    public function executeQuery(string $sql, array $parameters = []): Future
    {
        $engine = $this->getEngineForQuery($sql);
        
        return $this->workerPool->submit(new QueryExecutionTask(
            engineType: get_class($engine),
            sql: $sql,
            parameters: $parameters,
            engineConfig: $this->getEngineConfig($engine)
        ));
    }

    /**
     * Get available engines and their capabilities
     */
    public function getAvailableEngines(): array
    {
        $engines = [];
        foreach ($this->engines as $name => $engine) {
            $engines[$name] = [
                'name' => $name,
                'class' => get_class($engine),
                'healthy' => $engine->isHealthy(),
                'capabilities' => $engine->getCapabilities(),
                'performance_tier' => $this->getPerformanceTier($name)
            ];
        }
        return $engines;
    }

    /**
     * Get optimal engine for a specific job type
     */
    private function getEngineForJobType(JobType $jobType): StreamProcessorInterface
    {
        return match ($jobType) {
            JobType::REAL_TIME_STREAM => $this->getEngine('rust_ffi') ?? $this->getOptimalEngine(),
            JobType::BATCH_PROCESSING => $this->getEngine('python') ?? $this->getOptimalEngine(),
            JobType::SQL_QUERY => $this->getEngine('hybrid') ?? $this->getOptimalEngine(),
            JobType::ANALYTICS_PIPELINE => $this->getEngine('python') ?? $this->getOptimalEngine(),
            default => $this->getOptimalEngine()
        };
    }

    /**
     * Get optimal engine for SQL queries
     */
    private function getEngineForQuery(string $sql): StreamProcessorInterface
    {
        // Complex queries -> Python (Spark/Flink)
        if (str_contains($sql, 'WINDOW') || str_contains($sql, 'OVER')) {
            return $this->getEngine('python') ?? $this->getOptimalEngine();
        }
        
        // Simple queries -> Rust FFI (DataFusion)
        return $this->getEngine('rust_ffi') ?? $this->getOptimalEngine();
    }

    private function getOptimalEngine(): StreamProcessorInterface
    {
        return $this->engines[$this->preferredEngine];
    }

    private function getEngine(string $name): ?StreamProcessorInterface
    {
        return $this->engines[$name] ?? null;
    }

    private function getEngineConfig(StreamProcessorInterface $engine): array
    {
        return [
            'class' => get_class($engine),
            'config' => $engine->getCapabilities(),
        ];
    }

    private function getPerformanceTier(string $engineName): string
    {
        return match ($engineName) {
            'rust_ffi' => 'ultra_high',
            'hybrid' => 'high', 
            'python' => 'medium',
            'pure_php' => 'basic',
            default => 'unknown'
        };
    }

    /**
     * Check if Rust FFI is available
     */
    private function isRustFFIAvailable(): bool
    {
        return extension_loaded('ffi') && 
               file_exists(__DIR__ . '/../../libs/libarroyo_php.so') &&
               file_exists(__DIR__ . '/../../libs/libdatafusion_php.so');
    }

    /**
     * Check if Python and required packages are available
     */
    private function isPythonAvailable(): bool
    {
        $pythonCheck = shell_exec('python3 --version 2>&1');
        if (!$pythonCheck) {
            return false;
        }

        // Check for PySpark
        $pysparkCheck = shell_exec('python3 -c "import pyspark" 2>&1');
        return $pysparkCheck === null; // No output means success
    }

    /**
     * Get processing metrics across all engines
     */
    public function getMetrics(): array
    {
        $metrics = [
            'engines' => [],
            'jobs_submitted' => 0,
            'jobs_completed' => 0,
            'total_events_processed' => 0,
            'average_latency_ms' => 0,
            'worker_pool_stats' => [
                'active_workers' => $this->workerPool->getWorkerCount(),
                'pending_tasks' => $this->workerPool->getPendingSubmissionCount()
            ]
        ];

        foreach ($this->engines as $name => $engine) {
            $engineMetrics = $engine->getMetrics();
            $metrics['engines'][$name] = $engineMetrics->wait();
        }

        return $metrics;
    }

    /**
     * Shutdown all engines and worker pool
     */
    public function shutdown(): void
    {
        $this->logger->info('Shutting down stream processing manager');
        
        foreach ($this->engines as $name => $engine) {
            try {
                // Graceful shutdown if supported
                if (method_exists($engine, 'shutdown')) {
                    $engine->shutdown();
                }
            } catch (\Throwable $e) {
                $this->logger->error("Error shutting down engine {$name}: " . $e->getMessage());
            }
        }

        $this->workerPool->shutdown();
    }
}