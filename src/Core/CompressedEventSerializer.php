<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Core;

use HighPerApp\HighPer\Compression\Contracts\CompressionManagerInterface;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

/**
 * Compressed Event Serializer
 * 
 * Provides intelligent compression for stream processing events with
 * adaptive algorithms, batch optimization, and performance monitoring.
 * Integrates seamlessly with the HighPerApp compression library.
 */
class CompressedEventSerializer
{
    private CompressionManagerInterface $compression;
    private LoggerInterface $logger;
    private array $config;
    private array $compressionStats = [];
    private array $algorithmPerformance = [];

    public function __construct(
        CompressionManagerInterface $compression,
        LoggerInterface $logger = null,
        array $config = []
    ) {
        $this->compression = $compression;
        $this->logger = $logger ?? new NullLogger();
        $this->config = array_merge($this->getDefaultConfig(), $config);
        $this->initializeStats();
    }

    /**
     * Serialize and compress single event
     */
    public function serializeEvent(array $event, array $options = []): string
    {
        $startTime = microtime(true);
        $eventId = $event['id'] ?? uniqid('event_');

        try {
            // Prepare event data
            $serializedEvent = $this->prepareEventData($event);
            $originalSize = strlen($serializedEvent);

            // Determine if compression should be applied
            if (!$this->shouldCompressEvent($event, $originalSize, $options)) {
                $this->updateStats('no_compression', $originalSize, $originalSize, 0);
                return $serializedEvent;
            }

            // Select optimal compression algorithm
            $algorithm = $this->selectCompressionAlgorithm($event, $originalSize, $options);
            
            // Prepare compression options
            $compressionOptions = $this->getCompressionOptions($event, $algorithm, $options);
            
            // Compress the event
            $compressedData = $this->compression->compress($serializedEvent, $algorithm, $compressionOptions);
            $compressedSize = strlen($compressedData);
            
            // Create compressed event envelope
            $compressedEvent = $this->createCompressedEnvelope($compressedData, $algorithm, $event);
            $envelopeData = json_encode($compressedEvent);
            
            // Update performance statistics
            $compressionTime = microtime(true) - $startTime;
            $this->updateStats($algorithm, $originalSize, strlen($envelopeData), $compressionTime);
            
            $this->logger->debug('Event compressed', [
                'event_id' => $eventId,
                'algorithm' => $algorithm,
                'original_size' => $originalSize,
                'compressed_size' => $compressedSize,
                'envelope_size' => strlen($envelopeData),
                'compression_ratio' => round($compressedSize / $originalSize, 3),
                'compression_time_ms' => round($compressionTime * 1000, 2)
            ]);

            return $envelopeData;

        } catch (\Throwable $e) {
            $this->logger->warning('Event compression failed', [
                'event_id' => $eventId,
                'error' => $e->getMessage(),
                'original_size' => strlen(json_encode($event))
            ]);
            
            // Fallback to uncompressed data
            return json_encode($event);
        }
    }

    /**
     * Deserialize and decompress single event
     */
    public function deserializeEvent(string $serializedData): array
    {
        $startTime = microtime(true);

        try {
            $eventData = json_decode($serializedData, true, 512, JSON_THROW_ON_ERROR);
            
            // Check if this is a compressed event
            if (!$this->isCompressedEvent($eventData)) {
                return $eventData;
            }

            // Extract compression metadata
            $compressionMeta = $eventData['_compression'];
            $compressedData = base64_decode($eventData['_data']);
            
            // Decompress the data
            $decompressedData = $this->compression->decompress($compressedData);
            $originalEvent = json_decode($decompressedData, true, 512, JSON_THROW_ON_ERROR);
            
            $decompressionTime = microtime(true) - $startTime;
            
            $this->logger->debug('Event decompressed', [
                'algorithm' => $compressionMeta['algorithm'],
                'decompression_time_ms' => round($decompressionTime * 1000, 2)
            ]);

            return $originalEvent;

        } catch (\Throwable $e) {
            $this->logger->error('Event decompression failed', [
                'error' => $e->getMessage(),
                'data_size' => strlen($serializedData)
            ]);
            
            throw new \RuntimeException("Failed to deserialize event: " . $e->getMessage());
        }
    }

    /**
     * Serialize and compress batch of events with optimization
     */
    public function serializeBatch(array $events, array $options = []): string
    {
        $startTime = microtime(true);
        $batchId = uniqid('batch_');
        
        try {
            $batchSize = count($events);
            $this->logger->debug('Starting batch compression', [
                'batch_id' => $batchId,
                'event_count' => $batchSize
            ]);

            // Analyze batch characteristics
            $batchAnalysis = $this->analyzeBatch($events);
            
            // Determine optimal batch compression strategy
            $strategy = $this->selectBatchStrategy($batchAnalysis, $options);
            
            switch ($strategy) {
                case 'individual':
                    return $this->serializeBatchIndividual($events, $options, $batchId);
                case 'grouped':
                    return $this->serializeBatchGrouped($events, $options, $batchId);
                case 'unified':
                    return $this->serializeBatchUnified($events, $options, $batchId);
                default:
                    return $this->serializeBatchIndividual($events, $options, $batchId);
            }

        } catch (\Throwable $e) {
            $this->logger->error('Batch compression failed', [
                'batch_id' => $batchId,
                'event_count' => count($events),
                'error' => $e->getMessage()
            ]);
            
            // Fallback to uncompressed batch
            return json_encode($events);
        }
    }

    /**
     * Deserialize and decompress batch of events
     */
    public function deserializeBatch(string $serializedData): array
    {
        $startTime = microtime(true);

        try {
            $batchData = json_decode($serializedData, true, 512, JSON_THROW_ON_ERROR);
            
            // Check batch compression format
            if (isset($batchData['_batch_compression'])) {
                return $this->deserializeCompressedBatch($batchData);
            }
            
            // Handle individual compressed events in batch
            if (is_array($batchData)) {
                $events = [];
                foreach ($batchData as $eventData) {
                    if (is_string($eventData)) {
                        $events[] = $this->deserializeEvent($eventData);
                    } elseif ($this->isCompressedEvent($eventData)) {
                        $events[] = $this->deserializeEvent(json_encode($eventData));
                    } else {
                        $events[] = $eventData;
                    }
                }
                return $events;
            }
            
            return $batchData;

        } catch (\Throwable $e) {
            $this->logger->error('Batch decompression failed', [
                'error' => $e->getMessage(),
                'data_size' => strlen($serializedData)
            ]);
            
            throw new \RuntimeException("Failed to deserialize batch: " . $e->getMessage());
        }
    }

    /**
     * Get compression performance statistics
     */
    public function getCompressionStats(): array
    {
        return [
            'total_events' => $this->compressionStats['total_events'] ?? 0,
            'total_batches' => $this->compressionStats['total_batches'] ?? 0,
            'compression_ratio' => $this->calculateAverageCompressionRatio(),
            'compression_time_avg' => $this->calculateAverageCompressionTime(),
            'algorithm_performance' => $this->algorithmPerformance,
            'compression_stats' => $this->compressionStats
        ];
    }

    /**
     * Update configuration
     */
    public function updateConfig(array $config): void
    {
        $this->config = array_merge($this->config, $config);
        $this->logger->info('Compression configuration updated', [
            'updated_keys' => array_keys($config)
        ]);
    }

    /**
     * Prepare event data for compression
     */
    private function prepareEventData(array $event): string
    {
        // Remove metadata that shouldn't be compressed
        $cleanEvent = $event;
        unset($cleanEvent['_metadata'], $cleanEvent['_timestamp']);
        
        // Ensure consistent serialization
        ksort($cleanEvent);
        
        return json_encode($cleanEvent, JSON_UNESCAPED_UNICODE | JSON_PRESERVE_ZERO_FRACTION);
    }

    /**
     * Determine if event should be compressed
     */
    private function shouldCompressEvent(array $event, int $size, array $options): bool
    {
        // Check global compression setting
        if (!($this->config['compression_enabled'] ?? true)) {
            return false;
        }
        
        // Check explicit option
        if (isset($options['compress']) && !$options['compress']) {
            return false;
        }
        
        // Check size threshold
        if ($size < ($this->config['min_compression_size'] ?? 256)) {
            return false;
        }
        
        // Check event type exclusions
        $eventType = $event['type'] ?? 'unknown';
        if (in_array($eventType, $this->config['excluded_event_types'] ?? [])) {
            return false;
        }
        
        // Check if already compressed
        if ($this->isCompressedEvent($event)) {
            return false;
        }
        
        return true;
    }

    /**
     * Select optimal compression algorithm
     */
    private function selectCompressionAlgorithm(array $event, int $size, array $options): string
    {
        // Check explicit algorithm option
        if (isset($options['algorithm']) && $options['algorithm'] !== 'auto') {
            return $options['algorithm'];
        }
        
        // Use compression manager's smart selection
        $contentType = $this->determineContentType($event);
        $algorithm = $this->compression->getOptimalAlgorithm($size, $contentType);
        
        // Consider performance history
        if ($this->config['use_performance_history'] ?? true) {
            $algorithm = $this->adjustAlgorithmBasedOnHistory($algorithm, $size);
        }
        
        return $algorithm;
    }

    /**
     * Get compression options for algorithm
     */
    private function getCompressionOptions(array $event, string $algorithm, array $options): array
    {
        $compressionOptions = [
            'content_type' => $this->determineContentType($event),
            'algorithm' => $algorithm
        ];
        
        // Add algorithm-specific options
        switch ($algorithm) {
            case 'brotli':
                $compressionOptions['quality'] = $options['quality'] ?? $this->config['brotli_quality'] ?? 6;
                break;
            case 'gzip':
                $compressionOptions['level'] = $options['level'] ?? $this->config['gzip_level'] ?? 6;
                break;
            case 'lz4':
                $compressionOptions['level'] = $options['level'] ?? $this->config['lz4_level'] ?? 8;
                break;
        }
        
        return $compressionOptions;
    }

    /**
     * Create compressed event envelope
     */
    private function createCompressedEnvelope(string $compressedData, string $algorithm, array $originalEvent): array
    {
        return [
            '_data' => base64_encode($compressedData),
            '_compression' => [
                'algorithm' => $algorithm,
                'original_size' => strlen(json_encode($originalEvent)),
                'compressed_size' => strlen($compressedData),
                'timestamp' => time()
            ],
            '_version' => '1.0'
        ];
    }

    /**
     * Check if event is compressed
     */
    private function isCompressedEvent(array $eventData): bool
    {
        return isset($eventData['_compression']) && isset($eventData['_data']);
    }

    /**
     * Analyze batch characteristics
     */
    private function analyzeBatch(array $events): array
    {
        $analysis = [
            'count' => count($events),
            'total_size' => 0,
            'event_types' => [],
            'avg_event_size' => 0,
            'similarity_score' => 0
        ];
        
        $sizes = [];
        foreach ($events as $event) {
            $size = strlen(json_encode($event));
            $sizes[] = $size;
            $analysis['total_size'] += $size;
            
            $eventType = $event['type'] ?? 'unknown';
            $analysis['event_types'][$eventType] = ($analysis['event_types'][$eventType] ?? 0) + 1;
        }
        
        $analysis['avg_event_size'] = $analysis['count'] > 0 ? $analysis['total_size'] / $analysis['count'] : 0;
        $analysis['similarity_score'] = $this->calculateSimilarityScore($events);
        
        return $analysis;
    }

    /**
     * Select batch compression strategy
     */
    private function selectBatchStrategy(array $analysis, array $options): string
    {
        // Check explicit strategy
        if (isset($options['batch_strategy'])) {
            return $options['batch_strategy'];
        }
        
        // Decide based on batch characteristics
        if ($analysis['count'] < 10) {
            return 'individual';
        }
        
        if ($analysis['similarity_score'] > 0.8) {
            return 'unified';
        }
        
        if (count($analysis['event_types']) > 1) {
            return 'grouped';
        }
        
        return 'individual';
    }

    /**
     * Serialize batch with individual compression
     */
    private function serializeBatchIndividual(array $events, array $options, string $batchId): string
    {
        $compressedEvents = [];
        
        foreach ($events as $event) {
            $compressedEvents[] = $this->serializeEvent($event, $options);
        }
        
        return json_encode($compressedEvents);
    }

    /**
     * Serialize batch with grouped compression
     */
    private function serializeBatchGrouped(array $events, array $options, string $batchId): string
    {
        $groups = [];
        
        // Group events by type
        foreach ($events as $event) {
            $eventType = $event['type'] ?? 'unknown';
            if (!isset($groups[$eventType])) {
                $groups[$eventType] = [];
            }
            $groups[$eventType][] = $event;
        }
        
        // Compress each group
        $compressedGroups = [];
        foreach ($groups as $type => $groupEvents) {
            $serializedGroup = json_encode($groupEvents);
            $algorithm = $this->selectCompressionAlgorithm($groupEvents[0], strlen($serializedGroup), $options);
            $compressedData = $this->compression->compress($serializedGroup, $algorithm);
            
            $compressedGroups[] = [
                '_group_type' => $type,
                '_group_data' => base64_encode($compressedData),
                '_group_compression' => [
                    'algorithm' => $algorithm,
                    'count' => count($groupEvents)
                ]
            ];
        }
        
        return json_encode($compressedGroups);
    }

    /**
     * Serialize batch with unified compression
     */
    private function serializeBatchUnified(array $events, array $options, string $batchId): string
    {
        $serializedBatch = json_encode($events);
        $algorithm = $this->selectCompressionAlgorithm($events[0], strlen($serializedBatch), $options);
        $compressedData = $this->compression->compress($serializedBatch, $algorithm);
        
        $envelope = [
            '_batch_data' => base64_encode($compressedData),
            '_batch_compression' => [
                'algorithm' => $algorithm,
                'original_size' => strlen($serializedBatch),
                'compressed_size' => strlen($compressedData),
                'event_count' => count($events),
                'batch_id' => $batchId
            ],
            '_batch_version' => '1.0'
        ];
        
        return json_encode($envelope);
    }

    /**
     * Deserialize compressed batch
     */
    private function deserializeCompressedBatch(array $batchData): array
    {
        if (isset($batchData['_batch_data'])) {
            // Unified compression
            $compressedData = base64_decode($batchData['_batch_data']);
            $decompressedData = $this->compression->decompress($compressedData);
            return json_decode($decompressedData, true, 512, JSON_THROW_ON_ERROR);
        }
        
        // Grouped compression
        $events = [];
        foreach ($batchData as $group) {
            if (isset($group['_group_data'])) {
                $compressedData = base64_decode($group['_group_data']);
                $decompressedData = $this->compression->decompress($compressedData);
                $groupEvents = json_decode($decompressedData, true, 512, JSON_THROW_ON_ERROR);
                $events = array_merge($events, $groupEvents);
            }
        }
        
        return $events;
    }

    /**
     * Helper methods
     */
    private function determineContentType(array $event): string
    {
        // Determine content type based on event structure
        if (isset($event['data']) && is_array($event['data'])) {
            return 'application/json';
        }
        
        return 'application/json';
    }

    private function calculateSimilarityScore(array $events): float
    {
        // Simplified similarity calculation
        if (count($events) < 2) {
            return 1.0;
        }
        
        $eventTypes = array_column($events, 'type');
        $uniqueTypes = array_unique($eventTypes);
        
        return 1.0 - (count($uniqueTypes) / count($events));
    }

    private function adjustAlgorithmBasedOnHistory(string $algorithm, int $size): string
    {
        // Use performance history to adjust algorithm selection
        return $algorithm; // Simplified for now
    }

    private function initializeStats(): void
    {
        $this->compressionStats = [
            'total_events' => 0,
            'total_batches' => 0,
            'total_original_size' => 0,
            'total_compressed_size' => 0,
            'total_compression_time' => 0,
            'algorithms_used' => []
        ];
        
        $this->algorithmPerformance = [];
    }

    private function updateStats(string $algorithm, int $originalSize, int $compressedSize, float $compressionTime): void
    {
        $this->compressionStats['total_events']++;
        $this->compressionStats['total_original_size'] += $originalSize;
        $this->compressionStats['total_compressed_size'] += $compressedSize;
        $this->compressionStats['total_compression_time'] += $compressionTime;
        
        if (!isset($this->compressionStats['algorithms_used'][$algorithm])) {
            $this->compressionStats['algorithms_used'][$algorithm] = 0;
        }
        $this->compressionStats['algorithms_used'][$algorithm]++;
        
        // Track algorithm performance
        if (!isset($this->algorithmPerformance[$algorithm])) {
            $this->algorithmPerformance[$algorithm] = [
                'count' => 0,
                'total_time' => 0,
                'total_ratio' => 0
            ];
        }
        
        $perf = &$this->algorithmPerformance[$algorithm];
        $perf['count']++;
        $perf['total_time'] += $compressionTime;
        $perf['total_ratio'] += ($compressedSize / $originalSize);
    }

    private function calculateAverageCompressionRatio(): float
    {
        $totalOriginal = $this->compressionStats['total_original_size'];
        $totalCompressed = $this->compressionStats['total_compressed_size'];
        
        return $totalOriginal > 0 ? $totalCompressed / $totalOriginal : 0;
    }

    private function calculateAverageCompressionTime(): float
    {
        $totalTime = $this->compressionStats['total_compression_time'];
        $totalEvents = $this->compressionStats['total_events'];
        
        return $totalEvents > 0 ? $totalTime / $totalEvents : 0;
    }

    private function getDefaultConfig(): array
    {
        return [
            'compression_enabled' => true,
            'min_compression_size' => 256,
            'excluded_event_types' => ['heartbeat', 'ping', 'pong'],
            'use_performance_history' => true,
            'brotli_quality' => 6,
            'gzip_level' => 6,
            'lz4_level' => 8,
            'batch_compression_threshold' => 10
        ];
    }
}