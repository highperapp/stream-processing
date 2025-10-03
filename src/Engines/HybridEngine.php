<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Engines;

use Amp\Future;
use HighPerApp\HighPer\StreamProcessing\Contracts\{StreamProcessorInterface, JobConfig, JobType};
use Psr\Log\LoggerInterface;

/**
 * Scope 2: Hybrid Architecture Engine
 * 
 * This engine provides BALANCED PERFORMANCE and FLEXIBILITY by intelligently
 * routing different workloads to specialized Rust engines:
 * - Arroyo: For real-time stream processing
 * - DataFusion: For SQL queries and analytics
 * - Pathway: For complex analytics pipelines (via Python bridge)
 * 
 * Features:
 * - Intelligent workload routing
 * - Automatic engine selection based on job type
 * - Fallback mechanisms between engines
 * - Load balancing across multiple engines
 */
class HybridEngine implements StreamProcessorInterface
{
    private ?RustFFIEngine $rustEngine = null;
    private ?PathwayBridge $pathwayBridge = null;
    private LoggerInterface $logger;
    private array $config;
    private array $engineMetrics = [];
    private array $loadBalancer = [];

    public function __construct(array $config, LoggerInterface $logger)
    {
        $this->config = $config;
        $this->logger = $logger;
        $this->initializeEngines();
        $this->logger->info('Hybrid Engine initialized with multiple processing backends');
    }

    private function initializeEngines(): void
    {
        // Initialize Rust FFI engine if available
        if ($this->isRustFFIAvailable()) {
            try {
                $this->rustEngine = new RustFFIEngine(
                    $this->config['rust_ffi'] ?? [],
                    $this->logger
                );
                $this->logger->info('Rust FFI engine available in hybrid mode');
            } catch (\Throwable $e) {
                $this->logger->warning('Rust FFI engine failed to initialize: ' . $e->getMessage());
            }
        }

        // Initialize Pathway bridge if Python is available
        if ($this->isPythonAvailable()) {
            try {
                $this->pathwayBridge = new PathwayBridge(
                    $this->config['pathway'] ?? [],
                    $this->logger
                );
                $this->logger->info('Pathway bridge available in hybrid mode');
            } catch (\Throwable $e) {
                $this->logger->warning('Pathway bridge failed to initialize: ' . $e->getMessage());
            }
        }

        if (!$this->rustEngine && !$this->pathwayBridge) {
            throw new \RuntimeException('No processing engines available in hybrid mode');
        }
    }

    public function submitJob(JobConfig $config): Future
    {
        return async(function() use ($config) {
            $engine = $this->selectEngineForJob($config);
            $engineName = $this->getEngineName($engine);
            
            $this->logger->info("Routing job {$config->jobId} to engine: {$engineName}");
            
            try {
                $result = $engine->submitJob($config);
                $this->updateEngineMetrics($engineName, 'job_success');
                return $result;
            } catch (\Throwable $e) {
                $this->updateEngineMetrics($engineName, 'job_failure');
                
                // Try fallback engine
                $fallbackEngine = $this->getFallbackEngine($engine);
                if ($fallbackEngine) {
                    $fallbackName = $this->getEngineName($fallbackEngine);
                    $this->logger->warning("Job failed on {$engineName}, trying fallback: {$fallbackName}");
                    return $fallbackEngine->submitJob($config);
                }
                
                throw $e;
            }
        });
    }

    public function processEvent(array $event): Future
    {
        return async(function() use ($event) {
            // Real-time events go to Rust FFI for best performance
            $engine = $this->rustEngine ?? $this->getAnyAvailableEngine();
            $engineName = $this->getEngineName($engine);
            
            try {
                $startTime = microtime(true);
                $result = $engine->processEvent($event);
                $duration = (microtime(true) - $startTime) * 1000;
                
                $this->updateEngineMetrics($engineName, 'event_success', $duration);
                return $result;
            } catch (\Throwable $e) {
                $this->updateEngineMetrics($engineName, 'event_failure');
                throw $e;
            }
        });
    }

    public function processBatch(array $events): Future
    {
        return async(function() use ($events) {
            $batchSize = count($events);
            
            // Route based on batch size and complexity
            $engine = $this->selectEngineForBatch($batchSize);
            $engineName = $this->getEngineName($engine);
            
            $this->logger->debug("Processing batch of {$batchSize} events using {$engineName}");
            
            try {
                $startTime = microtime(true);
                $result = $engine->processBatch($events);
                $duration = (microtime(true) - $startTime) * 1000;
                
                $this->updateEngineMetrics($engineName, 'batch_success', $duration);
                return $result;
            } catch (\Throwable $e) {
                $this->updateEngineMetrics($engineName, 'batch_failure');
                
                // Try processing in smaller chunks with fallback engine
                $fallbackEngine = $this->getFallbackEngine($engine);
                if ($fallbackEngine && $batchSize > 100) {
                    return $this->processInChunks($events, $fallbackEngine);
                }
                
                throw $e;
            }
        });
    }

    public function executeQuery(string $sql, array $parameters = []): Future
    {
        return async(function() use ($sql, $parameters) {
            $engine = $this->selectEngineForQuery($sql);
            $engineName = $this->getEngineName($engine);
            
            $this->logger->debug("Executing SQL query using {$engineName}");
            
            try {
                $startTime = microtime(true);
                $result = $engine->executeQuery($sql, $parameters);
                $duration = (microtime(true) - $startTime) * 1000;
                
                $this->updateEngineMetrics($engineName, 'query_success', $duration);
                return $result;
            } catch (\Throwable $e) {
                $this->updateEngineMetrics($engineName, 'query_failure');
                throw $e;
            }
        });
    }

    public function getJobStatus(string $jobId): Future
    {
        return async(function() use ($jobId) {
            // Try all engines to find the job
            foreach ($this->getAvailableEngines() as $engine) {
                try {
                    return $engine->getJobStatus($jobId);
                } catch (\InvalidArgumentException $e) {
                    // Job not found in this engine, try next
                    continue;
                }
            }
            
            throw new \InvalidArgumentException("Job {$jobId} not found in any engine");
        });
    }

    public function cancelJob(string $jobId): Future
    {
        return async(function() use ($jobId) {
            // Try all engines to cancel the job
            foreach ($this->getAvailableEngines() as $engine) {
                try {
                    return $engine->cancelJob($jobId);
                } catch (\InvalidArgumentException $e) {
                    // Job not found in this engine, try next
                    continue;
                }
            }
            
            throw new \InvalidArgumentException("Job {$jobId} not found in any engine");
        });
    }

    public function getMetrics(): Future
    {
        return async(function() {
            $metrics = [
                'engine' => 'hybrid',
                'available_engines' => [],
                'load_balancer' => $this->loadBalancer,
                'engine_metrics' => $this->engineMetrics
            ];

            // Collect metrics from all available engines
            foreach ($this->getAvailableEngines() as $engine) {
                $engineName = $this->getEngineName($engine);
                try {
                    $engineMetrics = $engine->getMetrics();
                    $metrics['available_engines'][$engineName] = $engineMetrics->wait();
                } catch (\Throwable $e) {
                    $metrics['available_engines'][$engineName] = [
                        'error' => $e->getMessage(),
                        'healthy' => false
                    ];
                }
            }

            return $metrics;
        });
    }

    public function isHealthy(): bool
    {
        $healthyEngines = 0;
        $totalEngines = 0;

        foreach ($this->getAvailableEngines() as $engine) {
            $totalEngines++;
            if ($engine->isHealthy()) {
                $healthyEngines++;
            }
        }

        // Hybrid engine is healthy if at least one underlying engine is healthy
        return $healthyEngines > 0;
    }

    public function getCapabilities(): array
    {
        $capabilities = [
            'engine_type' => 'hybrid',
            'performance_tier' => 'high',
            'intelligent_routing' => true,
            'fallback_support' => true,
            'load_balancing' => true,
            'multi_engine_support' => true
        ];

        // Merge capabilities from all available engines
        foreach ($this->getAvailableEngines() as $engine) {
            $engineCaps = $engine->getCapabilities();
            $capabilities = array_merge_recursive($capabilities, $engineCaps);
        }

        return $capabilities;
    }

    /**
     * Select the best engine for a specific job type
     */
    private function selectEngineForJob(JobConfig $config): StreamProcessorInterface
    {
        return match ($config->type) {
            JobType::REAL_TIME_STREAM => $this->rustEngine ?? $this->getAnyAvailableEngine(),
            JobType::BATCH_PROCESSING => $this->selectLeastLoadedEngine(),
            JobType::SQL_QUERY => $this->rustEngine ?? $this->pathwayBridge ?? $this->getAnyAvailableEngine(),
            JobType::ANALYTICS_PIPELINE => $this->pathwayBridge ?? $this->rustEngine ?? $this->getAnyAvailableEngine(),
            JobType::ML_INFERENCE => $this->pathwayBridge ?? $this->getAnyAvailableEngine(),
            default => $this->selectLeastLoadedEngine()
        };
    }

    /**
     * Select engine for batch processing based on size
     */
    private function selectEngineForBatch(int $batchSize): StreamProcessorInterface
    {
        // Small batches -> Rust FFI for low latency
        if ($batchSize < 1000 && $this->rustEngine) {
            return $this->rustEngine;
        }
        
        // Large batches -> Pathway for better throughput
        if ($batchSize >= 1000 && $this->pathwayBridge) {
            return $this->pathwayBridge;
        }
        
        return $this->selectLeastLoadedEngine();
    }

    /**
     * Select engine for SQL queries based on complexity
     */
    private function selectEngineForQuery(string $sql): StreamProcessorInterface
    {
        $complexPatterns = ['WINDOW', 'OVER', 'WITH RECURSIVE', 'LATERAL', 'PIVOT'];
        $isComplex = false;
        
        foreach ($complexPatterns as $pattern) {
            if (stripos($sql, $pattern) !== false) {
                $isComplex = true;
                break;
            }
        }
        
        // Complex queries -> Pathway (has full SQL support)
        if ($isComplex && $this->pathwayBridge) {
            return $this->pathwayBridge;
        }
        
        // Simple queries -> Rust FFI (faster execution)
        return $this->rustEngine ?? $this->pathwayBridge ?? $this->getAnyAvailableEngine();
    }

    /**
     * Select the engine with the least current load
     */
    private function selectLeastLoadedEngine(): StreamProcessorInterface
    {
        $engines = $this->getAvailableEngines();
        if (empty($engines)) {
            throw new \RuntimeException('No engines available');
        }

        // Simple round-robin for now (can be enhanced with actual load metrics)
        $engineNames = array_keys($engines);
        $selected = $this->loadBalancer['current'] ?? 0;
        $selected = $selected % count($engineNames);
        $this->loadBalancer['current'] = $selected + 1;

        return $engines[$engineNames[$selected]];
    }

    /**
     * Get fallback engine for a given engine
     */
    private function getFallbackEngine(StreamProcessorInterface $engine): ?StreamProcessorInterface
    {
        if ($engine === $this->rustEngine) {
            return $this->pathwayBridge;
        }
        
        if ($engine === $this->pathwayBridge) {
            return $this->rustEngine;
        }
        
        return null;
    }

    /**
     * Process large batches in smaller chunks
     */
    private function processInChunks(array $events, StreamProcessorInterface $engine): Future
    {
        return async(function() use ($events, $engine) {
            $chunkSize = 100;
            $chunks = array_chunk($events, $chunkSize);
            $results = [];
            
            foreach ($chunks as $chunk) {
                $result = $engine->processBatch($chunk);
                $results[] = $result->wait();
            }
            
            return ['chunks_processed' => count($chunks), 'results' => $results];
        });
    }

    private function getAvailableEngines(): array
    {
        $engines = [];
        
        if ($this->rustEngine) {
            $engines['rust_ffi'] = $this->rustEngine;
        }
        
        if ($this->pathwayBridge) {
            $engines['pathway'] = $this->pathwayBridge;
        }
        
        return $engines;
    }

    private function getAnyAvailableEngine(): StreamProcessorInterface
    {
        $engines = $this->getAvailableEngines();
        if (empty($engines)) {
            throw new \RuntimeException('No engines available');
        }
        
        return reset($engines);
    }

    private function getEngineName(StreamProcessorInterface $engine): string
    {
        return match (true) {
            $engine === $this->rustEngine => 'rust_ffi',
            $engine === $this->pathwayBridge => 'pathway',
            default => 'unknown'
        };
    }

    private function updateEngineMetrics(string $engineName, string $operation, float $duration = null): void
    {
        if (!isset($this->engineMetrics[$engineName])) {
            $this->engineMetrics[$engineName] = [];
        }
        
        if (!isset($this->engineMetrics[$engineName][$operation])) {
            $this->engineMetrics[$engineName][$operation] = 0;
        }
        
        $this->engineMetrics[$engineName][$operation]++;
        
        if ($duration !== null) {
            $this->engineMetrics[$engineName][$operation . '_total_duration'] = 
                ($this->engineMetrics[$engineName][$operation . '_total_duration'] ?? 0) + $duration;
        }
    }

    private function isRustFFIAvailable(): bool
    {
        return extension_loaded('ffi') && 
               (file_exists('./libs/libarroyo_php.so') || file_exists('./libs/libdatafusion_php.so'));
    }

    private function isPythonAvailable(): bool
    {
        $check = shell_exec('python3 -c "import pathway" 2>&1');
        return $check === null;
    }
}