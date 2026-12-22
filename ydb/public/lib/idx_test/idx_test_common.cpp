#include "idx_test_common.h"

#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <util/generic/yexception.h>

using namespace NYdb;
using namespace NYdb::Dev::NTable;

namespace NIdxTest {

TMaybe<TTableDescription> DescribeTable(const TString& tableName, TTableClient client, TDescribeTableSettings settings) {
    TMaybe<TTableDescription> res;
    settings.WithKeyShardBoundary(true).ClientTimeout(TDuration::Seconds(5));
    auto describeFn = [&res, &tableName, &settings](TSession session) {
        auto describeResult = session.DescribeTable(tableName, settings).GetValueSync();
        if (!describeResult.IsSuccess())
            return describeResult;
        res = describeResult.GetTableDescription();
        return describeResult;
    };
    auto status = client.RetryOperationSync(describeFn, TRetryOperationSettings().Idempotent(true));
    NStatusHelpers::ThrowOnError(status);
    return res;
}

void EnsureSynchronousIndexesReady(const TString& tableName, const TTableDescription& description) {
    // TIndexDescription drops the build status. Reading a partially populated
    // indexImplTable would produce a false consistency failure.
    for (const auto& index : TProtoAccessor::GetProto(description).indexes()) {
        if (index.has_global_index() || index.has_global_unique_index()) {
            Y_ENSURE(index.status() != Ydb::Table::TableIndexDescription::STATUS_BUILDING,
                "Index " << index.name() << " on " << tableName << " is still building");
        }
    }
}

} // namespace NIdxTest
