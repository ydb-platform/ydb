#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

namespace NIdxTest {

TMaybe<NYdb::NTable::TTableDescription> DescribeTable(const TString& tableName, NYdb::NTable::TTableClient client,
    NYdb::NTable::TDescribeTableSettings settings = {});

void EnsureSynchronousIndexesReady(const TString& tableName, const NYdb::NTable::TTableDescription& description);

}
