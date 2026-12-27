#pragma once
#include <cstddef>

#include <util/generic/string.h>

#define INFLY_LIMIT 120000

namespace NKikimr::NSQS {

constexpr size_t MAX_SHARDS_COUNT = 32;
constexpr size_t MAX_PARTITIONS_COUNT = 128;
constexpr size_t TOPIC_MIN_ACTIVE_PARTITIONS = 1;
constexpr size_t TOPIC_MAX_ACTIVE_PARTITIONS = 100;

constexpr char const ConsumerName[] = "ydb-sqs-consumer";

static const TString yaSqsArnPrefix = "yrn:ya:sqs";
static const TString cloudArnPrefix = "yrn:yc:ymq";

} // namespace NKikimr::NSQS
