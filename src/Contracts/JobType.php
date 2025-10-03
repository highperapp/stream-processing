<?php

declare(strict_types=1);

namespace HighPerApp\HighPer\StreamProcessing\Contracts;

enum JobType: string
{
    case REAL_TIME_STREAM = 'real_time_stream';
    case BATCH_PROCESSING = 'batch_processing';
    case SQL_QUERY = 'sql_query';
    case ANALYTICS_PIPELINE = 'analytics_pipeline';
    case ML_INFERENCE = 'ml_inference';
    case ETL_PIPELINE = 'etl_pipeline';
    case WINDOW_AGGREGATION = 'window_aggregation';
    case JOIN_OPERATION = 'join_operation';
    case PATTERN_DETECTION = 'pattern_detection';
    case ANOMALY_DETECTION = 'anomaly_detection';
}