#pragma once

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/replication/controller/async_rpc/transport.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/library/actors/async/async.h>

#include <util/generic/deque.h>
#include <util/generic/vector.h>
#include <util/generic/yexception.h>

#include <utility>

namespace NKikimr::NReplication::NController::NGenerated {

using TModifySchemeReply = NAsyncRpc::TTransportOneOfResult<
    NKikimrScheme::TEvModifySchemeTransactionResult,
    NKikimrScheme::TEvNotifyTxCompletionResult>;

class ISchemeShardClient {
public:
    virtual ~ISchemeShardClient() = default;

    virtual void SetPipeCache(NActors::TActorId pipeCacheId) = 0;
    virtual void Unlink(ui64 tabletId) = 0;

    virtual NActors::async<NAsyncRpc::TTransportResult<NKikimrScheme::TEvDescribeSchemeResult>> DescribeScheme(
        ui64 tabletId,
        TPathId pathId) = 0;

    virtual NActors::async<TModifySchemeReply> ModifyScheme(
        ui64 tabletId,
        ui64 txId,
        NKikimrSchemeOp::TModifyScheme transaction) = 0;

    virtual NActors::async<NAsyncRpc::TTransportResult<NKikimrScheme::TEvNotifyTxCompletionResult>> NotifyTxCompletion(
        ui64 tabletId,
        ui64 txId) = 0;
};

class TSchemeShardClient final : public ISchemeShardClient {
public:
    void SetPipeCache(NActors::TActorId pipeCacheId) override {
        PipeCacheId = pipeCacheId;
    }

    void Unlink(ui64 tabletId) override {
        if (PipeCacheId && NActors::TlsActivationContext) {
            const NActors::TActorId selfId = NActors::TActivationContext::AsActorContext().SelfID;
            NActors::TActivationContext::Send(new NActors::IEventHandle(
                PipeCacheId,
                selfId,
                new TEvPipeCache::TEvUnlink(tabletId)));
            PipeCacheId = NActors::TActorId();
        }
    }

    NActors::async<NAsyncRpc::TTransportResult<NKikimrScheme::TEvDescribeSchemeResult>> DescribeScheme(
        ui64 tabletId,
        TPathId pathId) override
    {
        auto result = co_await NAsyncRpc::CallPipeCache<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>(
            PipeCacheId,
            tabletId,
            MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeScheme>(pathId));
        if (const auto* reply = std::get_if<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr>(&result)) {
            co_return (*reply)->Get()->GetRecord();
        }
        co_return NAsyncRpc::TDeliveryProblem{};
    }

    NActors::async<TModifySchemeReply> ModifyScheme(
        ui64 tabletId,
        ui64 txId,
        NKikimrSchemeOp::TModifyScheme transaction) override
    {
        auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(txId, tabletId);
        *request->Record.AddTransaction() = std::move(transaction);

        auto result = co_await NAsyncRpc::CallPipeCacheOneOf<
            NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult,
            NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(
            PipeCacheId,
            tabletId,
            std::move(request),
            true);
        if (const auto* proposed = std::get_if<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr>(&result)) {
            co_return (*proposed)->Get()->Record;
        }
        if (const auto* completed = std::get_if<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr>(&result)) {
            co_return (*completed)->Get()->Record;
        }
        co_return NAsyncRpc::TDeliveryProblem{};
    }

    NActors::async<NAsyncRpc::TTransportResult<NKikimrScheme::TEvNotifyTxCompletionResult>> NotifyTxCompletion(
        ui64 tabletId,
        ui64 txId) override
    {
        auto result = co_await NAsyncRpc::CallPipeCache<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(
            PipeCacheId,
            tabletId,
            MakeHolder<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion>(txId));
        if (const auto* reply = std::get_if<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr>(&result)) {
            co_return (*reply)->Get()->Record;
        }
        co_return NAsyncRpc::TDeliveryProblem{};
    }

private:
    NActors::TActorId PipeCacheId;
};

class TSchemeShardClientMock final : public ISchemeShardClient {
public:
    struct TRecordedModifyScheme {
        ui64 TabletId = 0;
        ui64 TxId = 0;
        NKikimrSchemeOp::TModifyScheme Transaction;
    };

    void PushDescribeSchemeResult(NAsyncRpc::TTransportResult<NKikimrScheme::TEvDescribeSchemeResult> result) {
        DescribeResults.push_back(std::move(result));
    }

    void PushModifySchemeResult(TModifySchemeReply result) {
        ModifyResults.push_back(std::move(result));
    }

    void PushNotifyTxCompletionResult(NAsyncRpc::TTransportResult<NKikimrScheme::TEvNotifyTxCompletionResult> result) {
        NotifyResults.push_back(std::move(result));
    }

    const TVector<TRecordedModifyScheme>& GetModifySchemeCalls() const {
        return RecordedModifyCalls;
    }

    const TVector<ui64>& GetNotifyTxCompletionCalls() const {
        return RecordedNotifyTxIds;
    }

    ui32 GetDescribeSchemeCallCount() const {
        return DescribeCalls;
    }

    void SetPipeCache(NActors::TActorId) override {
    }

    void Unlink(ui64) override {
    }

    NActors::async<NAsyncRpc::TTransportResult<NKikimrScheme::TEvDescribeSchemeResult>> DescribeScheme(
        ui64,
        TPathId) override
    {
        ++DescribeCalls;
        Y_ENSURE(!DescribeResults.empty(), "Unexpected ISchemeShardClient::DescribeScheme call");
        auto next = std::move(DescribeResults.front());
        DescribeResults.pop_front();
        co_return next;
    }

    NActors::async<TModifySchemeReply> ModifyScheme(
        ui64 tabletId,
        ui64 txId,
        NKikimrSchemeOp::TModifyScheme transaction) override
    {
        RecordedModifyCalls.push_back(TRecordedModifyScheme{
            .TabletId = tabletId,
            .TxId = txId,
            .Transaction = std::move(transaction),
        });
        Y_ENSURE(!ModifyResults.empty(), "Unexpected ISchemeShardClient::ModifyScheme call");
        auto next = std::move(ModifyResults.front());
        ModifyResults.pop_front();
        co_return next;
    }

    NActors::async<NAsyncRpc::TTransportResult<NKikimrScheme::TEvNotifyTxCompletionResult>> NotifyTxCompletion(
        ui64,
        ui64 txId) override
    {
        RecordedNotifyTxIds.push_back(txId);
        Y_ENSURE(!NotifyResults.empty(), "Unexpected ISchemeShardClient::NotifyTxCompletion call");
        auto next = std::move(NotifyResults.front());
        NotifyResults.pop_front();
        co_return next;
    }

private:
    TDeque<NAsyncRpc::TTransportResult<NKikimrScheme::TEvDescribeSchemeResult>> DescribeResults;
    TDeque<TModifySchemeReply> ModifyResults;
    TDeque<NAsyncRpc::TTransportResult<NKikimrScheme::TEvNotifyTxCompletionResult>> NotifyResults;
    TVector<TRecordedModifyScheme> RecordedModifyCalls;
    TVector<ui64> RecordedNotifyTxIds;
    ui32 DescribeCalls = 0;
};

}
