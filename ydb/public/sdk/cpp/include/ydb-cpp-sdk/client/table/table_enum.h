#pragma once

#include <limits>

namespace NYdb::inline Dev {
namespace NTable {

//! Column family compression codec
enum class EColumnFamilyCompression {
    None,
    LZ4,
    ZSTD,
};

//! Column family cache mode
enum class EColumnFamilyCacheMode {
    Regular,
    InMemory,
};

//! State of build index operation
enum class EBuildIndexState {
    Unspecified = 0,
    Preparing = 1,
    TransferData = 2,
    Applying = 3,
    Done = 4,
    Cancellation = 5,
    Cancelled = 6,
    Rejection = 7,
    Rejected = 8,
};

//! Index kinds supported by table creation and alteration.
enum class EIndexType {
    GlobalSync,
    GlobalAsync,
    GlobalUnique,
    GlobalVectorKMeansTree,
    GlobalFulltextPlain,
    GlobalFulltextRelevance,
    GlobalJson,
    LocalBloomFilter,
    LocalBloomNgramFilter,
    LocalMinMax,
    GlobalHnsw,

    Unknown = std::numeric_limits<int>::max()
};

//! Reported state of a table compaction operation.
enum class ECompactState {
    Unspecified = 0,
    InProgress = 1,
    Done = 2,
    Cancelled = 3,
};

//! Reported state of validating and applying a NOT NULL constraint.
enum class ESetNotNullState {
    Unspecified = 0,
    Preparing = 1,
    Validating = 2,
    Applying = 3,
    Done = 4,
    Cancelled = 5,
};

//! Reported state of an operation that collects table statistics.
enum class EAnalyzeState {
    Unspecified = 0,
    Enqueued = 1,
    InProgress = 2,
    Done = 3,
    Cancelled = 4,
    Failed = 5,
};

//! Selects the row data included in changefeed records.
enum class EChangefeedMode {
    KeysOnly /* "KEYS_ONLY" */,
    Updates /* "UPDATES" */,
    NewImage /* "NEW_IMAGE" */,
    OldImage /* "OLD_IMAGE" */,
    NewAndOldImages /* "NEW_AND_OLD_IMAGES" */,

    Unknown = std::numeric_limits<int>::max()
};

//! Selects the wire representation of changefeed records.
enum class EChangefeedFormat {
    Json /* "JSON" */,
    DynamoDBStreamsJson /* "DYNAMODB_STREAMS_JSON" */,
    DebeziumJson /* "DEBEZIUM_JSON" */,

    Unknown = std::numeric_limits<int>::max()
};

//! Selects how changefeed records are distributed among topic partitions.
enum class EChangefeedTopicPartitioningMode {
    KeyHash /* "KEY_HASH" */,
    KeyRange /* "KEY_RANGE" */,

    Unknown = std::numeric_limits<int>::max()
};

//! Reported state of a changefeed, including its initial scan phase.
enum class EChangefeedState {
    Enabled,
    Disabled,
    InitialScan,

    Unknown = std::numeric_limits<int>::max()
};

} // namespace NTable
} // namespace NYdb
