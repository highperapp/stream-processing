<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Tests\Unit\Contracts;

use HighPerApp\HighPer\StreamProcessing\Contracts\{JobConfig, JobType};
use PHPUnit\Framework\TestCase;

class JobConfigTest extends TestCase
{
    public function testJobConfigCanBeCreated(): void
    {
        $jobConfig = new JobConfig(
            jobId: 'test-job-123',
            type: JobType::BATCH_PROCESSING,
            config: ['key' => 'value']
        );

        $this->assertEquals('test-job-123', $jobConfig->jobId);
        $this->assertEquals(JobType::BATCH_PROCESSING, $jobConfig->type);
        $this->assertEquals(['key' => 'value'], $jobConfig->config);
    }

    public function testJobConfigWithAllParameters(): void
    {
        $jobConfig = new JobConfig(
            jobId: 'full-job-456',
            type: JobType::ANALYTICS_PIPELINE,
            config: ['analysis' => 'user_behavior'],
            sql: 'SELECT * FROM events',
            inputSources: ['kafka://events'],
            outputSinks: ['elasticsearch://results'],
            parallelism: 4,
            checkpointInterval: 60000,
            environmentVariables: ['ENV' => 'test'],
            timeoutSeconds: 3600,
            resources: ['memory' => '2GB'],
            tags: ['analytics', 'test']
        );

        $this->assertEquals('full-job-456', $jobConfig->jobId);
        $this->assertEquals(JobType::ANALYTICS_PIPELINE, $jobConfig->type);
        $this->assertEquals(['analysis' => 'user_behavior'], $jobConfig->config);
        $this->assertEquals('SELECT * FROM events', $jobConfig->sql);
        $this->assertEquals(['kafka://events'], $jobConfig->inputSources);
        $this->assertEquals(['elasticsearch://results'], $jobConfig->outputSinks);
        $this->assertEquals(4, $jobConfig->parallelism);
        $this->assertEquals(60000, $jobConfig->checkpointInterval);
        $this->assertEquals(['ENV' => 'test'], $jobConfig->environmentVariables);
        $this->assertEquals(3600, $jobConfig->timeoutSeconds);
        $this->assertEquals(['memory' => '2GB'], $jobConfig->resources);
        $this->assertEquals(['analytics', 'test'], $jobConfig->tags);
    }

    public function testJobConfigJsonSerialization(): void
    {
        $jobConfig = new JobConfig(
            jobId: 'json-test-789',
            type: JobType::SQL_QUERY,
            config: ['timeout' => 30],
            sql: 'SELECT COUNT(*) FROM users',
            parallelism: 2
        );

        $json = json_encode($jobConfig);
        $this->assertIsString($json);

        $decoded = json_decode($json, true);
        $this->assertIsArray($decoded);
        $this->assertEquals('json-test-789', $decoded['job_id']);
        $this->assertEquals('sql_query', $decoded['type']);
        $this->assertEquals(['timeout' => 30], $decoded['config']);
        $this->assertEquals('SELECT COUNT(*) FROM users', $decoded['sql']);
        $this->assertEquals(2, $decoded['parallelism']);
        $this->assertArrayHasKey('created_at', $decoded);
    }

    public function testJobConfigFromArray(): void
    {
        $data = [
            'job_id' => 'from-array-101',
            'type' => 'real_time_stream',
            'config' => ['stream' => 'events'],
            'sql' => null,
            'parallelism' => 3,
            'timeout_seconds' => 1800
        ];

        $jobConfig = JobConfig::fromArray($data);

        $this->assertEquals('from-array-101', $jobConfig->jobId);
        $this->assertEquals(JobType::REAL_TIME_STREAM, $jobConfig->type);
        $this->assertEquals(['stream' => 'events'], $jobConfig->config);
        $this->assertNull($jobConfig->sql);
        $this->assertEquals(3, $jobConfig->parallelism);
        $this->assertEquals(1800, $jobConfig->timeoutSeconds);
    }

    public function testJobConfigWithNullValues(): void
    {
        $jobConfig = new JobConfig(
            jobId: 'null-test-202',
            type: JobType::ML_INFERENCE,
            config: ['model' => 'test-model']
        );

        $this->assertEquals('null-test-202', $jobConfig->jobId);
        $this->assertEquals(JobType::ML_INFERENCE, $jobConfig->type);
        $this->assertEquals(['model' => 'test-model'], $jobConfig->config);
        $this->assertNull($jobConfig->sql);
        $this->assertNull($jobConfig->inputSources);
        $this->assertNull($jobConfig->outputSinks);
        $this->assertNull($jobConfig->parallelism);
        $this->assertNull($jobConfig->checkpointInterval);
        $this->assertNull($jobConfig->environmentVariables);
        $this->assertNull($jobConfig->timeoutSeconds);
        $this->assertNull($jobConfig->resources);
        $this->assertNull($jobConfig->tags);
    }

    public function testJobTypeValues(): void
    {
        $expectedTypes = [
            'real_time_stream',
            'batch_processing',
            'sql_query',
            'analytics_pipeline',
            'ml_inference',
            'etl_pipeline',
            'window_aggregation',
            'join_operation',
            'pattern_detection',
            'anomaly_detection'
        ];

        foreach ($expectedTypes as $type) {
            $jobType = JobType::from($type);
            $this->assertEquals($type, $jobType->value);
        }
    }

    public function testInvalidJobType(): void
    {
        $this->expectException(\ValueError::class);
        JobType::from('invalid_job_type');
    }
}