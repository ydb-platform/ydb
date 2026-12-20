#pragma once

#include <ydb/core/tx/replication/controller/async_rpc/transport.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/async/async.h>

#include <util/generic/deque.h>
#include <util/generic/yexception.h>

#include <utility>

namespace NKikimr::NReplication::NController::NGenerated {

struct TAllocatedTxId {
    ui64 TxId = 0;
    NActors::TActorId LeaderPipeCache;
};

class ITxProxyClient {
public:
    virtual ~ITxProxyClient() = default;

    virtual NActors::async<NAsyncRpc::TTransportResult<TAllocatedTxId>> AllocateTxId() = 0;
};

class TTxProxyClient final : public ITxProxyClient {
public:
    NActors::async<NAsyncRpc::TTransportResult<TAllocatedTxId>> AllocateTxId() override {
        auto result = co_await NAsyncRpc::CallLocalActor<TEvTxUserProxy::TEvAllocateTxIdResult>(
            MakeTxProxyID(),
            MakeHolder<TEvTxUserProxy::TEvAllocateTxId>());
        if (const auto* reply = std::get_if<TEvTxUserProxy::TEvAllocateTxIdResult::TPtr>(&result)) {
            co_return TAllocatedTxId{
                .TxId = (*reply)->Get()->TxId,
                .LeaderPipeCache = (*reply)->Get()->Services.LeaderPipeCache,
            };
        }
        co_return NAsyncRpc::TDeliveryProblem{};
    }
};

class TTxProxyClientMock final : public ITxProxyClient {
public:
    void PushAllocateTxIdResult(NAsyncRpc::TTransportResult<TAllocatedTxId> result) {
        AllocateTxIdResults.push_back(std::move(result));
    }

    ui32 GetAllocateTxIdCallCount() const {
        return AllocateTxIdCalls;
    }

    NActors::async<NAsyncRpc::TTransportResult<TAllocatedTxId>> AllocateTxId() override {
        ++AllocateTxIdCalls;
        Y_ENSURE(!AllocateTxIdResults.empty(), "Unexpected ITxProxyClient::AllocateTxId call");
        auto next = std::move(AllocateTxIdResults.front());
        AllocateTxIdResults.pop_front();
        co_return next;
    }

private:
    TDeque<NAsyncRpc::TTransportResult<TAllocatedTxId>> AllocateTxIdResults;
    ui32 AllocateTxIdCalls = 0;
};

}
