#pragma once

#include <ydb/core/kqp/common/kqp_event_ids.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/protos/tx_proxy.pb.h>
#include <ydb/core/tx/long_tx_service/public/snapshot_handle.h>
#include <ydb/core/scheme/scheme_tabledefs.h>

#include <ydb/library/actors/core/actor.h>

#include <optional>

namespace NKikimr {
namespace NKqp {

struct TEvKqpSnapshot {
    struct TEvCreateSnapshotRequest : public TEventLocal<TEvCreateSnapshotRequest,
        TKqpSnapshotEvents::EvCreateSnapshotRequest>
    {
        explicit TEvCreateSnapshotRequest(TVector<NKikimrTxUserProxy::TCreateVolatileSnapshotTx::TTable> tables,
            ui64 cookie, NLWTrace::TOrbit&& orbit = {})
            : Tables(std::move(tables))
            , MvccSnapshot(false)
            , Orbit(std::move(orbit))
            , Cookie(cookie) {}

        explicit TEvCreateSnapshotRequest(TVector<NKikimr::TTableId> tableIds, ui64 cookie, NLWTrace::TOrbit&& orbit = {})
            : Tables({})
            , MvccSnapshot(true)
            , TableIds(std::move(tableIds))
            , Orbit(std::move(orbit))
            , Cookie(cookie) {}

        const TVector<NKikimrTxUserProxy::TCreateVolatileSnapshotTx::TTable> Tables;
        const bool MvccSnapshot;
        const TVector<NKikimr::TTableId> TableIds;
        TString SessionId;
        NLWTrace::TOrbit Orbit;
        ui64 Cookie;
    };

    struct TEvCreateSnapshotResponse : public TEventLocal<TEvCreateSnapshotResponse,
        TKqpSnapshotEvents::EvCreateSnapshotResponse>
    {
        TEvCreateSnapshotResponse(const IKqpGateway::TKqpSnapshot& snapshot, TSnapshotHandle&& snapshotHandle,
            NKikimrIssues::TStatusIds::EStatusCode status, NYql::TIssues&& issues, NLWTrace::TOrbit&& orbit)
            : Snapshot(snapshot)
            , SnapshotHandle(std::move(snapshotHandle))
            , Status(status)
            , Issues(std::move(issues))
            , Orbit(std::move(orbit)) {}

        const IKqpGateway::TKqpSnapshot Snapshot;
        TSnapshotHandle SnapshotHandle;
        const NKikimrIssues::TStatusIds::EStatusCode Status;
        const NYql::TIssues Issues;
        NLWTrace::TOrbit Orbit;
    };

    struct TEvDiscardSnapshot : public TEventLocal<TEvDiscardSnapshot, TKqpSnapshotEvents::EvDiscardSnapshot> {
        TEvDiscardSnapshot() = default;
    };
};

NActors::IActor* CreateKqpSnapshotManager(const TString& database, TDuration queryTimeout,
    std::optional<TTableId> databaseTable = std::nullopt);

} // namespace NKqp
} // namespace NKikimr
