#include "source_stream_probe.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/library/actors/async/wait_for_event.h>

#include <util/generic/algorithm.h>
#include <util/generic/is_in.h>

namespace NKikimr::NReplication::NController {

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

NActors::async<NYdb::EStatus> ProbeSourceStream(const TActorId& proxy, const TSecretProbeTopic& topic,
        TIndexRecoveries& missingIndexStreams, TDuration timeout) {
    // A coroutine timeout alone leaves requests running on the shared SDK driver.
    const auto deadline = NYdb::TDeadline::AfterDuration(timeout);
    auto described = co_await NActors::ActorRequest<TEvYdbProxy::TEvDescribeTopicResponse>(proxy,
        new TEvYdbProxy::TEvDescribeTopicRequest(topic.Path,
            NYdb::NTopic::TDescribeTopicSettings().ClientTimeout(timeout).Deadline(deadline)));
    const auto status = described->Get()->Result.GetStatus();
    if (status != NYdb::EStatus::SCHEME_ERROR || (!topic.SchemaManagedIndex && topic.LegacyStreamPath.empty())) {
        co_return status;
    }

    // DescribeTopic conceals both missing paths and ACL denials as SCHEME_ERROR.
    const auto path = topic.SchemaManagedIndex
        ? topic.SchemaManagedIndex->TablePath : TString(ExtractParent(topic.LegacyStreamPath));
    const auto tableSettings = NYdb::NTable::TDescribeTableSettings().ClientTimeout(timeout).Deadline(deadline);
    auto table = co_await NActors::ActorRequest<TEvYdbProxy::TEvDescribeTableResponse>(proxy,
        new TEvYdbProxy::TEvDescribeTableRequest(path, tableSettings));
    const auto& result = table->Get()->Result;
    if (!result.IsSuccess()) {
        co_return result.GetStatus();
    }
    // Before adoption a recreated table has no catalog identity to compare.
    // A successful describe missing the old base feed lets TryAdopt classify it.
    if (!topic.LegacyStreamPath.empty() && !AnyOf(result.GetTableDescription().GetChangefeedDescriptions(), [&](const auto& feed) {
        return TStringBuf(feed.GetName()) == ExtractBase(topic.LegacyStreamPath);
    })) {
        co_return NYdb::EStatus::SUCCESS;
    }
    if (!topic.SchemaManagedIndex) {
        co_return status;
    }
    const auto& index = *topic.SchemaManagedIndex;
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
        new TEvYdbProxy::TEvDescribeTableRequest(implPath, tableSettings));
    const auto& impl = implTable->Get()->Result;
    if (impl.IsSuccess()) {
        for (const auto& feed : impl.GetTableDescription().GetChangefeedDescriptions()) {
            if (TStringBuf(feed.GetName()) == ExtractBase(topic.Path)) {
                co_return status;
            }
        }
        // ROW writes are immediately visible. Without proof of replacement,
        // keep the entire indexed table stopped until the catalog confirms DROP.
        if (index.RowFeedCreationStep
            && !IsNewerIndexTable(*index.RowFeedCreationStep, impl.GetEntry().CreatedAt.PlanStep))
        {
            missingIndexStreams.emplace(index.TargetId, EIndexRecovery::AwaitDrop);
            co_return NYdb::EStatus::SUCCESS;
        }
    } else if (impl.GetStatus() != NYdb::EStatus::SCHEME_ERROR || MayHaveImplTable(*present, ExtractBase(implPath))) {
        co_return impl.GetStatus();
    }

    // The index name still exists but its current layout or feed list excludes
    // this stream. Fence it until the base stream delivers the schema change.
    missingIndexStreams.emplace(index.TargetId, EIndexRecovery::AwaitCdc);
    co_return NYdb::EStatus::SUCCESS;
}

} // NKikimr::NReplication::NController
