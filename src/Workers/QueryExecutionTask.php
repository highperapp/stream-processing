<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Workers;

use Amp\Cancellation;
use Amp\Parallel\Worker\Task;

/**
 * AMPHP Parallel Worker Task for SQL Query Execution
 */
class QueryExecutionTask implements Task
{
    public function __construct(
        private string $engineType,
        private string $sql,
        private array $parameters,
        private array $engineConfig
    ) {}

    public function run(Cancellation $cancellation): mixed
    {
        $engine = $this->createEngine();
        
        if (!$engine) {
            throw new \RuntimeException("Failed to create engine: {$this->engineType}");
        }

        $result = $engine->executeQuery($this->sql, $this->parameters);
        return $result->await($cancellation);
    }

    private function createEngine(): mixed
    {
        if (!class_exists($this->engineType)) {
            throw new \RuntimeException("Engine class not found: {$this->engineType}");
        }

        try {
            $reflection = new \ReflectionClass($this->engineType);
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