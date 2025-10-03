<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Engines;

use HighPerApp\HighPer\Compression\Contracts\CompressionManagerInterface;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Symfony\Component\Process\Process;

/**
 * PathwayBridge - Integration with Python Pathway for Complex Analytics
 * 
 * Provides seamless integration with Pathway.com's streaming analytics platform
 * for advanced stream processing, temporal queries, and complex event processing.
 * Includes compression support for high-throughput data transfer.
 */
class PathwayBridge
{
    private LoggerInterface $logger;
    private CompressionManagerInterface $compression;
    private array $config;
    private array $activeConnections = [];
    private bool $isInitialized = false;
    private string $pathwayExecutable;
    private string $tempDir;

    public function __construct(
        LoggerInterface $logger = null,
        CompressionManagerInterface $compression = null,
        array $config = []
    ) {
        $this->logger = $logger ?? new NullLogger();
        $this->compression = $compression;
        $this->config = array_merge($this->getDefaultConfig(), $config);
        $this->tempDir = sys_get_temp_dir() . '/pathway_bridge_' . getmypid();
        $this->initialize();
    }

    /**
     * Initialize Pathway bridge and validate environment
     */
    private function initialize(): void
    {
        try {
            // Check if Pathway is installed
            $this->pathwayExecutable = $this->findPathwayExecutable();
            
            // Create temporary directory for scripts and data
            if (!is_dir($this->tempDir)) {
                mkdir($this->tempDir, 0755, true);
            }
            
            // Validate Pathway installation
            if ($this->validatePathwayInstallation()) {
                $this->isInitialized = true;
                $this->logger->info('PathwayBridge initialized successfully', [
                    'pathway_version' => $this->getPathwayVersion(),
                    'temp_dir' => $this->tempDir
                ]);
            }
        } catch (\Throwable $e) {
            $this->logger->warning('PathwayBridge initialization failed', [
                'error' => $e->getMessage()
            ]);
        }
    }

    /**
     * Check if Pathway bridge is available
     */
    public function isAvailable(): bool
    {
        return $this->isInitialized;
    }

    /**
     * Execute Pathway query with streaming data
     */
    public function executeQuery(string $query, array $inputStreams = [], array $options = []): array
    {
        if (!$this->isAvailable()) {
            throw new \RuntimeException('PathwayBridge is not available');
        }

        $queryId = uniqid('pathway_query_');
        $startTime = microtime(true);

        try {
            // Prepare input data with compression if enabled
            $inputData = $this->prepareInputData($inputStreams, $queryId);
            
            // Generate Pathway script
            $scriptPath = $this->generatePathwayScript($query, $inputData, $options, $queryId);
            
            // Execute Pathway process
            $result = $this->executePathwayProcess($scriptPath, $queryId);
            
            // Process and decompress results
            $processedResult = $this->processResults($result, $queryId);
            
            $executionTime = microtime(true) - $startTime;
            
            $this->logger->info('Pathway query executed successfully', [
                'query_id' => $queryId,
                'execution_time' => $executionTime,
                'input_streams' => count($inputStreams),
                'result_size' => strlen(json_encode($processedResult))
            ]);
            
            return $processedResult;
            
        } catch (\Throwable $e) {
            $this->logger->error('Pathway query execution failed', [
                'query_id' => $queryId,
                'error' => $e->getMessage()
            ]);
            throw $e;
        } finally {
            $this->cleanup($queryId);
        }
    }

    /**
     * Create streaming connection to Pathway
     */
    public function createStreamingConnection(array $config): string
    {
        $connectionId = uniqid('pathway_stream_');
        
        try {
            $streamingScript = $this->generateStreamingScript($config, $connectionId);
            $process = $this->createStreamingProcess($streamingScript);
            
            $this->activeConnections[$connectionId] = [
                'process' => $process,
                'config' => $config,
                'created_at' => time(),
                'script_path' => $streamingScript
            ];
            
            $this->logger->info('Pathway streaming connection created', [
                'connection_id' => $connectionId,
                'config' => $config
            ]);
            
            return $connectionId;
            
        } catch (\Throwable $e) {
            $this->logger->error('Failed to create Pathway streaming connection', [
                'connection_id' => $connectionId,
                'error' => $e->getMessage()
            ]);
            throw $e;
        }
    }

    /**
     * Send data to streaming connection
     */
    public function sendToStream(string $connectionId, array $data): bool
    {
        if (!isset($this->activeConnections[$connectionId])) {
            throw new \InvalidArgumentException("Connection {$connectionId} not found");
        }

        try {
            $connection = $this->activeConnections[$connectionId];
            $process = $connection['process'];
            
            // Compress data if compression is available
            $serializedData = json_encode($data);
            if ($this->compression) {
                $serializedData = $this->compression->compress($serializedData, 'auto', [
                    'content_type' => 'application/json'
                ]);
            }
            
            // Send data to process stdin
            $process->getInputStream()->write($serializedData . "\n");
            
            return true;
            
        } catch (\Throwable $e) {
            $this->logger->error('Failed to send data to Pathway stream', [
                'connection_id' => $connectionId,
                'error' => $e->getMessage()
            ]);
            return false;
        }
    }

    /**
     * Close streaming connection
     */
    public function closeStream(string $connectionId): bool
    {
        if (!isset($this->activeConnections[$connectionId])) {
            return false;
        }

        try {
            $connection = $this->activeConnections[$connectionId];
            $process = $connection['process'];
            
            $process->stop();
            unlink($connection['script_path']);
            unset($this->activeConnections[$connectionId]);
            
            $this->logger->info('Pathway streaming connection closed', [
                'connection_id' => $connectionId
            ]);
            
            return true;
            
        } catch (\Throwable $e) {
            $this->logger->error('Failed to close Pathway stream', [
                'connection_id' => $connectionId,
                'error' => $e->getMessage()
            ]);
            return false;
        }
    }

    /**
     * Get active streaming connections
     */
    public function getActiveConnections(): array
    {
        return array_keys($this->activeConnections);
    }

    /**
     * Execute temporal query with time windows
     */
    public function executeTemporalQuery(
        string $query, 
        array $timeWindows, 
        array $inputStreams = []
    ): array {
        $temporalConfig = [
            'type' => 'temporal',
            'windows' => $timeWindows,
            'query' => $query
        ];
        
        return $this->executeQuery($query, $inputStreams, $temporalConfig);
    }

    /**
     * Execute complex event processing query
     */
    public function executeComplexEventProcessing(
        array $patterns, 
        array $inputStreams = []
    ): array {
        $cepQuery = $this->generateCEPQuery($patterns);
        $cepConfig = [
            'type' => 'complex_event_processing',
            'patterns' => $patterns
        ];
        
        return $this->executeQuery($cepQuery, $inputStreams, $cepConfig);
    }

    /**
     * Cleanup resources
     */
    public function cleanup(?string $queryId = null): void
    {
        try {
            if ($queryId) {
                // Clean up specific query files
                $pattern = $this->tempDir . "/*{$queryId}*";
                foreach (glob($pattern) as $file) {
                    unlink($file);
                }
            } else {
                // Clean up all temporary files
                if (is_dir($this->tempDir)) {
                    $files = glob($this->tempDir . '/*');
                    foreach ($files as $file) {
                        if (is_file($file)) {
                            unlink($file);
                        }
                    }
                    rmdir($this->tempDir);
                }
                
                // Close all active connections
                foreach ($this->activeConnections as $connectionId => $connection) {
                    $this->closeStream($connectionId);
                }
            }
        } catch (\Throwable $e) {
            $this->logger->warning('PathwayBridge cleanup failed', [
                'error' => $e->getMessage()
            ]);
        }
    }

    /**
     * Find Pathway executable
     */
    private function findPathwayExecutable(): string
    {
        $candidates = [
            'pathway',
            'python3 -m pathway',
            'python -m pathway'
        ];
        
        foreach ($candidates as $candidate) {
            $process = new Process(explode(' ', $candidate . ' --version'));
            $process->run();
            
            if ($process->isSuccessful()) {
                return $candidate;
            }
        }
        
        throw new \RuntimeException('Pathway executable not found');
    }

    /**
     * Validate Pathway installation
     */
    private function validatePathwayInstallation(): bool
    {
        try {
            $process = new Process(explode(' ', $this->pathwayExecutable . ' --version'));
            $process->run();
            return $process->isSuccessful();
        } catch (\Throwable $e) {
            return false;
        }
    }

    /**
     * Get Pathway version
     */
    private function getPathwayVersion(): string
    {
        try {
            $process = new Process(explode(' ', $this->pathwayExecutable . ' --version'));
            $process->run();
            return trim($process->getOutput());
        } catch (\Throwable $e) {
            return 'unknown';
        }
    }

    /**
     * Prepare input data with compression
     */
    private function prepareInputData(array $inputStreams, string $queryId): array
    {
        $inputData = [];
        
        foreach ($inputStreams as $streamName => $streamData) {
            $serialized = json_encode($streamData);
            
            // Apply compression if available
            if ($this->compression) {
                $serialized = $this->compression->compress($serialized, 'auto', [
                    'content_type' => 'application/json'
                ]);
                $inputData[$streamName] = [
                    'data' => base64_encode($serialized),
                    'compressed' => true
                ];
            } else {
                $inputData[$streamName] = [
                    'data' => $serialized,
                    'compressed' => false
                ];
            }
        }
        
        return $inputData;
    }

    /**
     * Generate Pathway script for query execution
     */
    private function generatePathwayScript(
        string $query, 
        array $inputData, 
        array $options, 
        string $queryId
    ): string {
        $scriptPath = $this->tempDir . "/pathway_script_{$queryId}.py";
        
        $script = $this->buildPathwayScript($query, $inputData, $options);
        file_put_contents($scriptPath, $script);
        
        return $scriptPath;
    }

    /**
     * Build Pathway Python script
     */
    private function buildPathwayScript(string $query, array $inputData, array $options): string
    {
        $script = "#!/usr/bin/env python3\n";
        $script .= "import pathway as pw\n";
        $script .= "import json\n";
        $script .= "import base64\n";
        $script .= "import gzip\n\n";
        
        // Add compression handling if needed
        if ($this->compression) {
            $script .= "def decompress_data(data, compressed):\n";
            $script .= "    if compressed:\n";
            $script .= "        decoded = base64.b64decode(data)\n";
            $script .= "        # Note: This is a simplified decompression\n";
            $script .= "        # In production, use the same compression library\n";
            $script .= "        try:\n";
            $script .= "            return gzip.decompress(decoded).decode('utf-8')\n";
            $script .= "        except:\n";
            $script .= "            return decoded.decode('utf-8')\n";
            $script .= "    return data\n\n";
        }
        
        // Prepare input streams
        $script .= "# Prepare input streams\n";
        foreach ($inputData as $streamName => $streamInfo) {
            $script .= "raw_data_{$streamName} = '''{$streamInfo['data']}'''\n";
            $script .= "compressed_{$streamName} = {$streamInfo['compressed']}\n";
            
            if ($this->compression) {
                $script .= "data_{$streamName} = json.loads(decompress_data(raw_data_{$streamName}, compressed_{$streamName}))\n";
            } else {
                $script .= "data_{$streamName} = json.loads(raw_data_{$streamName})\n";
            }
            
            $script .= "stream_{$streamName} = pw.debug.table_from_pandas(pw.utils.pandas.from_list(data_{$streamName}))\n\n";
        }
        
        // Add the actual query
        $script .= "# Execute query\n";
        $script .= $query . "\n\n";
        
        // Output results
        $script .= "# Output results\n";
        $script .= "results = result_table.to_pandas().to_json(orient='records')\n";
        $script .= "print(results)\n";
        
        return $script;
    }

    /**
     * Execute Pathway process
     */
    private function executePathwayProcess(string $scriptPath, string $queryId): string
    {
        $command = explode(' ', $this->pathwayExecutable) + [$scriptPath];
        $process = new Process($command);
        $process->setTimeout($this->config['timeout']);
        $process->run();
        
        if (!$process->isSuccessful()) {
            throw new \RuntimeException(
                "Pathway execution failed: " . $process->getErrorOutput()
            );
        }
        
        return $process->getOutput();
    }

    /**
     * Process and decompress results
     */
    private function processResults(string $rawResult, string $queryId): array
    {
        try {
            return json_decode(trim($rawResult), true, 512, JSON_THROW_ON_ERROR);
        } catch (\Throwable $e) {
            throw new \RuntimeException("Failed to parse Pathway results: " . $e->getMessage());
        }
    }

    /**
     * Generate streaming script
     */
    private function generateStreamingScript(array $config, string $connectionId): string
    {
        $scriptPath = $this->tempDir . "/pathway_streaming_{$connectionId}.py";
        
        $script = "#!/usr/bin/env python3\n";
        $script .= "import pathway as pw\n";
        $script .= "import json\n";
        $script .= "import sys\n\n";
        
        $script .= "# Streaming input processing\n";
        $script .= "for line in sys.stdin:\n";
        $script .= "    try:\n";
        $script .= "        data = json.loads(line.strip())\n";
        $script .= "        # Process streaming data here\n";
        $script .= "        result = {'processed': data, 'timestamp': pw.utils.utcnow()}\n";
        $script .= "        print(json.dumps(result))\n";
        $script .= "        sys.stdout.flush()\n";
        $script .= "    except Exception as e:\n";
        $script .= "        print(json.dumps({'error': str(e)}), file=sys.stderr)\n";
        
        file_put_contents($scriptPath, $script);
        return $scriptPath;
    }

    /**
     * Create streaming process
     */
    private function createStreamingProcess(string $scriptPath): Process
    {
        $command = explode(' ', $this->pathwayExecutable) + [$scriptPath];
        $process = new Process($command);
        $process->start();
        return $process;
    }

    /**
     * Generate Complex Event Processing query
     */
    private function generateCEPQuery(array $patterns): string
    {
        // Simplified CEP query generation
        $query = "# Complex Event Processing Query\n";
        $query .= "result_table = stream_events\n";
        
        foreach ($patterns as $pattern) {
            $query .= ".filter(pw.this.{$pattern['field']} {$pattern['operator']} {$pattern['value']})\n";
        }
        
        return $query;
    }

    /**
     * Get default configuration
     */
    private function getDefaultConfig(): array
    {
        return [
            'timeout' => 300, // 5 minutes
            'compression' => true,
            'temp_cleanup' => true,
            'max_memory' => '1G',
            'parallel_workers' => 4
        ];
    }

    /**
     * Destructor - cleanup resources
     */
    public function __destruct()
    {
        $this->cleanup();
    }
}