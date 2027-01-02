#pragma once

#include <ydb/library/yql/providers/s3/proto/source.pb.h>

#include <utility>

namespace NYql::NDq {

using NS3::EParquetUuidByteOrder;

// Parquet UUIDs use RFC 4122 byte order. YQL stores the first three fields in little-endian order.
inline void ParquetUuidToYql(char* bytes) {
    std::swap(bytes[0], bytes[3]);
    std::swap(bytes[1], bytes[2]);
    std::swap(bytes[4], bytes[5]);
    std::swap(bytes[6], bytes[7]);
}

}   // namespace NYql::NDq
