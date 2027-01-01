#pragma once

#include <util/datetime/base.h>
#include <util/generic/size_literals.h>
#include <ydb/core/persqueue/public/constants.h>

namespace NKikimr::NPQ {

static const ui32 MAX_BLOB_PART_SIZE = 500_KB;

// Extra amount of time YDB should wait before deleting supportive partition for kafka transaction
// after transaction timeout has passed.
//
// Total time till kafka supportive partition deletion = AppData.KafkaProxyConfig.TransactionTimeoutMs + KAFKA_TRANSACTION_DELETE_DELAY_MS
static const ui32 KAFKA_TRANSACTION_DELETE_DELAY_MS = TDuration::Hours(1).MilliSeconds(); // 1 hour;

constexpr char TMP_REQUEST_MARKER[] = "__TMP__REQUEST__MARKER__";

// Memory usage of containers is estimated as size() * (element size + overhead), so it takes O(1).
// Hash buckets and allocator rounding are not taken into account.
constexpr ui64 HASH_NODE_OVERHEAD_BYTES = sizeof(void*);     // pointer to the next node
constexpr ui64 TREE_NODE_OVERHEAD_BYTES = 4 * sizeof(void*); // color, parent and two children
constexpr ui64 STRING_HEAP_OVERHEAD_BYTES = 32;              // refcount, length, capacity and allocator header

// Number of buckets in the sliding windows of partitions and consumers. Each bucket takes 8 bytes of the heap.
constexpr ui32 SECOND_WINDOW_BUCKETS = 1000;
constexpr ui32 MINUTE_WINDOW_BUCKETS = 1000;
constexpr ui32 HOUR_WINDOW_BUCKETS = 2000;
constexpr ui32 DAY_WINDOW_BUCKETS = 2000;
constexpr ui32 LAG_WINDOW_BUCKETS = 100;
// A set of the second, minute, hour and day windows
constexpr ui32 AVG_WINDOWS_BUCKETS = SECOND_WINDOW_BUCKETS + MINUTE_WINDOW_BUCKETS + HOUR_WINDOW_BUCKETS + DAY_WINDOW_BUCKETS;

}
