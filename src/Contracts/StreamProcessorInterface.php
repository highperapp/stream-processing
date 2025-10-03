<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Contracts;

use Amp\Future;

interface StreamProcessorInterface
{
    /**
     * Submit a stream processing job
     */
    public function submitJob(JobConfig $config): Future;

    /**
     * Process a single event in real-time
     */
    public function processEvent(array $event): Future;

    /**
     * Process a batch of events
     */
    public function processBatch(array $events): Future;

    /**
     * Execute a SQL query on streaming data
     */
    public function executeQuery(string $sql, array $parameters = []): Future;

    /**
     * Get job status and results
     */
    public function getJobStatus(string $jobId): Future;

    /**
     * Cancel a running job
     */
    public function cancelJob(string $jobId): Future;

    /**
     * Get processing statistics and metrics
     */
    public function getMetrics(): Future;

    /**
     * Check if the engine is available and healthy
     */
    public function isHealthy(): bool;

    /**
     * Get engine capabilities and features
     */
    public function getCapabilities(): array;
}