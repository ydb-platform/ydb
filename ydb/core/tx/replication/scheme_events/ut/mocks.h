#pragma once

#include <ydb/core/tx/replication/scheme_events/clients/scheme_cache.h>
#include <ydb/core/tx/replication/scheme_events/clients/schemeshard.h>
#include <ydb/core/tx/replication/scheme_events/replication_source/topic_writer.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>
#include <ydb/library/actors/async/sleep.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/deque.h>
#include <util/generic/vector.h>

namespace NKikimr::NReplication::NSchemeEvents::NTesting {

template <typename TResult>
class TResultQueue {
public:
    void Push(TResult result) {
        Results.push_back(std::move(result));
    }

    NActors::async<TResult> WaitForNext() {
        while (Results.empty()) {
            co_await NActors::AsyncSleepFor(TDuration::Seconds(1));
        }
        auto result = std::move(Results.front());
        Results.pop_front();
        co_return result;
    }

private:
    TDeque<TResult> Results;
};

class TSchemeCacheClientMock final : public ISchemeCacheClient {
public:
    struct TCall {
        TPathId PathId;
        ui64 MinVersion = 0;
    };

    NActors::async<TDescribePathResult> DescribePath(TPathId pathId, ui64 minVersion) const override {
        Calls.push_back({pathId, minVersion});
        co_return co_await Results.WaitForNext();
    }

    mutable TVector<TCall> Calls;
    mutable TResultQueue<TDescribePathResult> Results;
};

class TSchemeShardClientMock final : public ISchemeShardClient {
public:
    NActors::async<TReadTxEventsResult> ReadTxEvents(ui64 confirmedSeqNo, ui64) const override {
        ConfirmedSeqNos.push_back(confirmedSeqNo);
        co_return co_await Batches.WaitForNext();
    }

    NActors::async<TFindPathResult> FindPath(TPathId pathId) const override {
        FoundPathIds.push_back(pathId);
        co_return co_await FindPathResults.WaitForNext();
    }

    mutable TVector<ui64> ConfirmedSeqNos;
    mutable TVector<TPathId> FoundPathIds;
    mutable TResultQueue<TReadTxEventsResult> Batches;
    mutable TResultQueue<TFindPathResult> FindPathResults;
};

class TTopicWriterMock final : public ITopicWriter {
public:
    struct TWrite {
        ui64 SeqNo = 0;
        NKikimrReplicationSchemeEvents::TEventBatch Batch;
    };

    NActors::async<TWriteResult> Write(ui64 seqNo, TString data, TDuration) const override {
        auto& write = Writes.emplace_back();
        write.SeqNo = seqNo;
        UNIT_ASSERT(write.Batch.ParseFromString(data));
        co_return co_await Results.WaitForNext();
    }

    mutable TVector<TWrite> Writes;
    mutable TResultQueue<TWriteResult> Results;
};

inline const TPathId PoolPathId = TPathId(41, 57);
inline const TString PoolPath = "/Root/.metadata/workload_manager/pools/pool27";

inline NKikimrScheme::TTxEvent MakeTxEvent(ui64 seqNo, ui32 txType) {
    NKikimrScheme::TTxEvent txEvent;
    txEvent.SetSeqNo(seqNo);
    txEvent.SetTxId(560);
    txEvent.SetPlanStep(9100);
    txEvent.SetTxType(txType);
    txEvent.SetCreatedAtUs(1000);
    auto& target = *txEvent.MutableTarget();
    PoolPathId.ToProto(target.MutablePathId());
    target.SetPath(PoolPath);
    target.SetVersion(4);
    return txEvent;
}

inline ISchemeCacheClient::TPathEntry MakePoolEntry(const TString& queryLimit) {
    using TNavigate = NSchemeCache::TSchemeCacheNavigate;

    auto self = MakeIntrusive<TNavigate::TDirEntryInfo>();
    self->Info.SetOwner("owner@builtin");
    self->Info.SetACL("acl");

    auto pool = MakeIntrusive<TNavigate::TResourcePoolInfo>();
    pool->Description.SetName("pool27");
    PoolPathId.ToProto(pool->Description.MutablePathId());
    (*pool->Description.MutableProperties()->MutableProperties())["concurrent_query_limit"] = queryLimit;

    ISchemeCacheClient::TPathEntry entry;
    entry.Status = TNavigate::EStatus::Ok;
    entry.Self = self;
    entry.ResourcePoolInfo = pool;
    return entry;
}

inline TString GetQueryLimit(const NKikimrReplicationSchemeEvents::TEvent& event) {
    const auto& properties = event.GetResourcePoolUpserted().GetDescription().GetProperties().GetProperties();
    return properties.at("concurrent_query_limit");
}

inline TError MakeUnavailable() {
    return TError{Ydb::StatusIds::UNAVAILABLE, "unavailable"};
}

}
