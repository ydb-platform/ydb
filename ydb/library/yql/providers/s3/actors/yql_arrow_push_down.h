#pragma once

#include "yql_parquet_uuid.h"

#include <ydb/library/yql/providers/generic/connector/api/service/protos/connector.pb.h>

#include <parquet/metadata.h>

namespace NYql::NDq {

TVector<ui64> MatchedRowGroups(std::shared_ptr<parquet::FileMetaData> fileMetadata, const NYql::NConnector::NApi::TPredicate& predicate,
    EParquetUuidByteOrder uuidByteOrder = EParquetUuidByteOrder::Rfc4122);

TVector<ui64> MatchedRowGroups(const std::unique_ptr<parquet::FileMetaData>& fileMetadata, const NYql::NConnector::NApi::TPredicate& predicate,
    EParquetUuidByteOrder uuidByteOrder = EParquetUuidByteOrder::Rfc4122);

}   // namespace NYql::NDq
