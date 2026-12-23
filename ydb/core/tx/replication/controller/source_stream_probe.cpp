#include "source_stream_probe.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/library/actors/async/wait_for_event.h>

#include <util/generic/algorithm.h>
#include <util/generic/is_in.h>

namespace NKikimr::NReplication::NController {

namespace {

bool MayHaveImplTable(const NYdb::NTable::TIndexDescription& index, TStringBuf name) {
    using NYdb::NTable::EIndexType;
    if (IsIn({EIndexType::LocalBloomFilter, EIndexType::LocalBloomNgramFilter, EIndexType::LocalMinMax}, index.GetIndexType())) {
        return false;
    }
    TVector<TString> keys;
    for (const auto& key : index.GetIndexColumns()) {
        keys.emplace_back(key.data(), key.size());
    }
    // The remote source may use either fulltext layout. A type unknown to
    // this controller gives no evidence that the old table is gone.
    for (const bool compact : {false, true}) {
        const auto type = NTableIndex::TryConvertIndexType(index.GetIndexType(), compact);
        if (!type || IsIn(NTableIndex::GetImplTables(*type, keys), name)) {
            return true;
        }
    }
    return false;
}

}

NActors::async<NYdb::EStatus> ProbeSourceStream(const TActorId& proxy, const TSecretProbeTopic& topic,
        THashSet<ui64>& missingIndexStreams) {
    auto described = co_await NActors::ActorRequest<TEvYdbProxy::TEvDescribeTopicResponse>(proxy,
        new TEvYdbProxy::TEvDescribeTopicRequest(topic.Path, {}));
    const auto status = described->Get()->Result.GetStatus();
    if (status != NYdb::EStatus::SCHEME_ERROR || !topic.SchemaManagedIndex) {
        co_return status;
    }

    // DescribeTopic conceals both missing paths and ACL denials as SCHEME_ERROR.
    // If the index name has already been reused, inspect the owned feed on
    // the implementation table itself, using the same candidate credentials.
    const auto& index = *topic.SchemaManagedIndex;
    auto table = co_await NActors::ActorRequest<TEvYdbProxy::TEvDescribeTableResponse>(proxy,
        new TEvYdbProxy::TEvDescribeTableRequest(index.TablePath, {}));
    const auto& result = table->Get()->Result;
    if (!result.IsSuccess()) {
        co_return result.GetStatus();
    }
    const auto indexes = result.GetTableDescription().GetIndexDescriptions();
    const auto* present = FindIfPtr(indexes, [&](const auto& item) {
        return TStringBuf(item.GetIndexName()) == index.Name;
    });
    if (!present) {
        // The base stream will deliver the DROP INDEX record.
        co_return NYdb::EStatus::SUCCESS;
    }

    const TString implPath(ExtractParent(topic.Path));
    auto implTable = co_await NActors::ActorRequest<TEvYdbProxy::TEvDescribeTableResponse>(proxy,
        new TEvYdbProxy::TEvDescribeTableRequest(implPath, {}));
    const auto& impl = implTable->Get()->Result;
    if (impl.IsSuccess()) {
        for (const auto& feed : impl.GetTableDescription().GetChangefeedDescriptions()) {
            if (TStringBuf(feed.GetName()) == ExtractBase(topic.Path)) {
                co_return status;
            }
        }
    } else if (impl.GetStatus() != NYdb::EStatus::SCHEME_ERROR || MayHaveImplTable(*present, ExtractBase(implPath))) {
        co_return impl.GetStatus();
    }

    // The index name still exists but its current layout or feed list excludes
    // this stream. Fence it until the base stream delivers the schema change.
    missingIndexStreams.insert(index.TargetId);
    co_return NYdb::EStatus::SUCCESS;
}

} // NKikimr::NReplication::NController
