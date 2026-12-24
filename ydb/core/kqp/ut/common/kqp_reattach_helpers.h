#pragma once

#include "kqp_ut_common.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

namespace NKikimr::NKqp {

inline void CheckReattachDeliveryProblem(TKikimrRunner& kikimr) {
    using namespace NYdb::NQuery;

    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    auto db = kikimr.GetQueryClient();
    TActorId writer;
    ui64 tablet = 0;
    auto prepared = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>([&](auto& ev) {
        if (ev->Get()->IsPrepared()) {
            writer = ev->Recipient;
            tablet = ev->Get()->Record.GetOrigin();
        }
    });
    auto propose = runtime.AddObserver<TEvTxProxy::TEvProposeTransaction>([&](auto& ev) {
        UNIT_ASSERT(writer);
        const auto txId = ev->Get()->Record.GetTransaction().GetTxId();
        runtime.Send(writer, {}, new TEvDataShard::TEvProposeTransactionRestart(tablet, txId));
        runtime.Send(writer, {}, new TEvPipeCache::TEvDeliveryProblem(tablet, true));
        ev.Reset();
    });
    // Lose every attach, including the retries. The commit outcome remains unknown.
    size_t attempts = 0;
    auto attach = runtime.AddObserver<TEvDataShard::TEvProposeTransactionAttach>([&](auto& ev) {
        ++attempts;
        UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, attempts);
        runtime.Send(writer, {}, new TEvPipeCache::TEvDeliveryProblem(tablet, true));
        ev.Reset();
    });

    auto future = kikimr.RunInThreadPool([&] {
        return db.ExecuteQuery(R"(
            UPSERT INTO `/Root/TwoShard` (Key, Value1) VALUES (1u, 'value'), (4000000001u, 'value');
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    });
    auto result = runtime.WaitFuture(future, TDuration::Seconds(30));
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::UNDETERMINED, result.GetIssues().ToString());
    UNIT_ASSERT(attempts > 1);
}

} // namespace NKikimr::NKqp
