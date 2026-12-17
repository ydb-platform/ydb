#pragma once

#include <util/datetime/base.h>
#include <util/generic/size_literals.h>
#include <util/generic/string.h>

namespace NKikimr::NPQ {

const TString CLIENTID_COMPACTION_CONSUMER = "__ydb_compaction_consumer";
const TString CLIENTID_WITHOUT_CONSUMER = "$without_consumer";

constexpr TStringBuf MESSAGE_ATTRIBUTE_KEY = "__key";
constexpr TStringBuf MESSAGE_ATTRIBUTE_DEDUPLICATION_ID = "message_deduplication_id";
constexpr TStringBuf MESSAGE_ATTRIBUTE_ATTRIBUTES = "__message_attributes";
constexpr TStringBuf MESSAGE_ATTRIBUTE_DELAY_SECONDS = "__delay_seconds";

// Database user-attribute keys for the serverless rate limiter and billing ids.
constexpr TStringBuf RL_COORDINATION_NODE_ATTR = "serverless_rt_coordination_node_path";
constexpr TStringBuf RL_TOPIC_RESOURCE_ATTR = "serverless_rt_topic_resource_ru";
constexpr TStringBuf CLOUD_ID_ATTR = "cloud_id";
constexpr TStringBuf FOLDER_ID_ATTR = "folder_id";
constexpr TStringBuf DATABASE_ID_ATTR = "database_id";

constexpr ui32 METRICS_LEVEL_DISABLED = 0;
constexpr ui32 METRICS_LEVEL_DATABASE = 1;
constexpr ui32 METRICS_LEVEL_OBJECT = 2;
constexpr ui32 METRICS_LEVEL_DETAILED = 3;

constexpr i64 DEFAULT_MAX_DATABASE_MESSAGEGROUP_SEQNO_RETENTION_PERIOD_MS = TDuration::Days(16).MilliSeconds();
constexpr ui64 DEFAULT_PARTITION_SPEED = 1_MB;

// Upper bound on the write speed of one partition. Used by the public API
// validation and by SchemeShard when it enforces the same limit.
constexpr ui64 MAX_WRITE_SPEED_PER_PARTITION = 50 * 1_MB;

constexpr ui64 MAX_TOPIC_PARTITIONS = 35'000;
constexpr i32 MAX_READ_RULES_COUNT = 3000;
constexpr i32 MAX_SUPPORTED_CODECS_COUNT = 100;
constexpr i32 MIN_BATCH_CODEC_ID = 20000;
constexpr i32 MAX_BATCH_CODEC_ID = 29999;
constexpr ui64 DEFAULT_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND = 1024 * 1024;

// FIFO queues use a lower per-partition message rate because of ordering/dedup work.
constexpr ui32 FIFO_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND = 1000;
constexpr ui32 FIFO_PARTITION_WRITE_BURST_MESSAGES = 1000;

constexpr ui32 CONTENT_BASED_DEDUPLICATION_MESSAGE_LIMIT = FIFO_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND;
constexpr ui32 CONTENT_BASED_DEDUPLICATION_MESSAGE_BURST = FIFO_PARTITION_WRITE_BURST_MESSAGES;

} // namespace NKikimr::NPQ
