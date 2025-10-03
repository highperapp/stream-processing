<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Contracts;

use JsonSerializable;

readonly class JobConfig implements JsonSerializable
{
    public function __construct(
        public string $jobId,
        public JobType $type,
        public array $config,
        public ?string $sql = null,
        public ?array $inputSources = null,
        public ?array $outputSinks = null,
        public ?int $parallelism = null,
        public ?int $checkpointInterval = null,
        public ?array $environmentVariables = null,
        public ?int $timeoutSeconds = null,
        public ?array $resources = null,
        public ?array $tags = null
    ) {}

    public function jsonSerialize(): array
    {
        return [
            'job_id' => $this->jobId,
            'type' => $this->type->value,
            'config' => $this->config,
            'sql' => $this->sql,
            'input_sources' => $this->inputSources,
            'output_sinks' => $this->outputSinks,
            'parallelism' => $this->parallelism,
            'checkpoint_interval' => $this->checkpointInterval,
            'environment_variables' => $this->environmentVariables,
            'timeout_seconds' => $this->timeoutSeconds,
            'resources' => $this->resources,
            'tags' => $this->tags,
            'created_at' => time()
        ];
    }

    public static function fromArray(array $data): self
    {
        return new self(
            jobId: $data['job_id'],
            type: JobType::from($data['type']),
            config: $data['config'],
            sql: $data['sql'] ?? null,
            inputSources: $data['input_sources'] ?? null,
            outputSinks: $data['output_sinks'] ?? null,
            parallelism: $data['parallelism'] ?? null,
            checkpointInterval: $data['checkpoint_interval'] ?? null,
            environmentVariables: $data['environment_variables'] ?? null,
            timeoutSeconds: $data['timeout_seconds'] ?? null,
            resources: $data['resources'] ?? null,
            tags: $data['tags'] ?? null
        );
    }
}