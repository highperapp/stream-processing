<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Workers;

use Amp\Cancellation;
use Amp\Parallel\Worker\Task;
use HighPerApp\HighPer\StreamProcessing\Contracts\JobConfig;

/**
 * AMPHP Parallel Worker Task for Stream Processing Jobs
 * 
 * This task is executed in isolated worker processes via amphp/parallel
 * providing fault isolation and parallel execution capabilities.
 */
class StreamProcessingTask implements Task
{
    public function __construct(
        private string $engineType,
        private JobConfig $jobConfig,
        private array $engineConfig
    ) {}

    public function run(Cancellation $cancellation): mixed
    {
        // Initialize the engine in the worker process
        $engine = $this->createEngine();
        
        if (!$engine) {
            throw new \RuntimeException("Failed to create engine: {$this->engineType}");
        }

        // Submit the job
        $result = $engine->submitJob($this->jobConfig);
        
        // Return the result (will be serialized back to main process)
        return $result->await($cancellation);
    }

    private function createEngine(): mixed
    {
        // Dynamically create the engine based on type
        if (!class_exists($this->engineType)) {
            throw new \RuntimeException("Engine class not found: {$this->engineType}");
        }

        try {
            // Create engine with configuration
            $reflection = new \ReflectionClass($this->engineType);
            
            // Most engines expect (config, logger) constructor
            $logger = new \Psr\Log\NullLogger();
            
            return $reflection->newInstance(
                $this->engineConfig,
                $logger
            );
            
        } catch (\Throwable $e) {
            throw new \RuntimeException(
                "Failed to instantiate engine {$this->engineType}: " . $e->getMessage(),
                0,
                $e
            );
        }
    }
}