<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Tests\Unit\Workers;

use HighPerApp\HighPer\StreamProcessing\Workers\StreamProcessingTask;
use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};
use PHPUnit\Framework\TestCase;

class StreamProcessingTaskTest extends TestCase
{
    public function testTaskCanBeCreated(): void
    {
        $jobConfig = new JobConfig(
            jobId: 'worker-test-' . uniqid(),
            type: JobType::BATCH_PROCESSING,
            config: ['test' => 'data']
        );

        $task = new StreamProcessingTask(
            engineType: 'TestEngine',
            jobConfig: $jobConfig,
            engineConfig: ['test' => 'config']
        );

        $this->assertInstanceOf(StreamProcessingTask::class, $task);
    }

    public function testTaskImplementsTaskInterface(): void
    {
        $jobConfig = new JobConfig(
            jobId: 'interface-test-' . uniqid(),
            type: JobType::SQL_QUERY,
            config: ['query' => 'SELECT 1']
        );

        $task = new StreamProcessingTask(
            engineType: 'TestEngine',
            jobConfig: $jobConfig,
            engineConfig: []
        );

        $this->assertInstanceOf(\Amp\Parallel\Worker\Task::class, $task);
    }

    public function testTaskWithDifferentJobTypes(): void
    {
        $jobTypes = [
            JobType::REAL_TIME_STREAM,
            JobType::BATCH_PROCESSING,
            JobType::SQL_QUERY,
            JobType::ANALYTICS_PIPELINE,
            JobType::WINDOW_AGGREGATION
        ];

        foreach ($jobTypes as $jobType) {
            $jobConfig = new JobConfig(
                jobId: 'type-test-' . uniqid(),
                type: $jobType,
                config: ['type' => $jobType->value]
            );

            $task = new StreamProcessingTask(
                engineType: 'MockEngine',
                jobConfig: $jobConfig,
                engineConfig: ['test' => true]
            );

            $this->assertInstanceOf(StreamProcessingTask::class, $task);
        }
    }

    public function testTaskWithComplexJobConfig(): void
    {
        $jobConfig = new JobConfig(
            jobId: 'complex-test-' . uniqid(),
            type: JobType::ANALYTICS_PIPELINE,
            config: [
                'input_source' => 'kafka://events',
                'output_sink' => 'elasticsearch://results',
                'transformations' => ['filter', 'enrich', 'aggregate']
            ],
            sql: 'SELECT * FROM events WHERE timestamp > :start_time',
            inputSources: ['kafka://topic1', 'kafka://topic2'],
            outputSinks: ['elasticsearch://index1', 's3://bucket/results'],
            parallelism: 8,
            checkpointInterval: 30000,
            environmentVariables: ['ENV' => 'test', 'DEBUG' => 'true'],
            timeoutSeconds: 7200,
            resources: ['memory' => '4GB', 'cpu_cores' => 4],
            tags: ['analytics', 'production', 'high_priority']
        );

        $task = new StreamProcessingTask(
            engineType: 'ComplexEngine',
            jobConfig: $jobConfig,
            engineConfig: [
                'performance_tier' => 'high',
                'fault_tolerance' => true,
                'checkpointing' => true
            ]
        );

        $this->assertInstanceOf(StreamProcessingTask::class, $task);
    }

    public function testTaskWithEmptyConfig(): void
    {
        $jobConfig = new JobConfig(
            jobId: 'empty-test-' . uniqid(),
            type: JobType::BATCH_PROCESSING,
            config: []
        );

        $task = new StreamProcessingTask(
            engineType: 'MinimalEngine',
            jobConfig: $jobConfig,
            engineConfig: []
        );

        $this->assertInstanceOf(StreamProcessingTask::class, $task);
    }
}