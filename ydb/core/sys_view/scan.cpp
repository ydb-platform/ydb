#include "factory.h"

#include <ydb/core/kqp/common/events/scan.h>

#include <ydb/core/sys_view/auth/group_members.h>
#include <ydb/core/sys_view/auth/groups.h>
#include <ydb/core/sys_view/auth/owners.h>
#include <ydb/core/sys_view/auth/permissions.h>
#include <ydb/core/sys_view/auth/users.h>
#include <ydb/core/sys_view/common/registry.h>
#include <ydb/core/sys_view/compile_cache/compile_cache.h>
#include <ydb/core/sys_view/nodes/nodes.h>
#include <ydb/core/sys_view/partition_stats/partition_stats.h>
#include <ydb/core/sys_view/partition_stats/top_partitions.h>
#include <ydb/core/sys_view/query_stats/query_metrics.h>
#include <ydb/core/sys_view/query_stats/query_stats.h>
#include <ydb/core/sys_view/resource_pool_classifiers/resource_pool_classifiers.h>
#include <ydb/core/sys_view/resource_pools/resource_pools.h>
#include <ydb/core/sys_view/sessions/sessions.h>
#include <ydb/core/sys_view/show_create/show_create.h>
#include <ydb/core/sys_view/storage/groups.h>
#include <ydb/core/sys_view/storage/pdisks.h>
#include <ydb/core/sys_view/storage/storage_pools.h>
#include <ydb/core/sys_view/storage/storage_stats.h>
#include <ydb/core/sys_view/storage/vslots.h>
#include <ydb/core/sys_view/streaming_queries/streaming_queries.h>
#include <ydb/core/sys_view/tablets/tablets.h>
#include <ydb/core/sys_view/udf_modules/udf_modules.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SYSTEM_VIEWS

namespace NKikimr {
namespace NSysView {

using NKikimrSysView::ESysViewType;

namespace {

THolder<NActors::IActor> CreateSystemViewScanImpl(const NActors::TActorId& ownerId, ui32 scanId,
    const TString& database, const TMaybe<NKikimrSysView::TSysViewDescription>& sysViewInfo,
    const TTableId& tableId, const TString& tablePath,
    TVector<TSerializedTableRange> ranges, const TArrayRef<NMiniKQL::TKqpComputeContextBase::TColumn>& columns,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken, bool reverse);

THolder<NActors::IActor> CreateSystemViewScanImpl(const NActors::TActorId& ownerId, ui32 scanId,
    const TString& database, const TMaybe<NKikimrSysView::TSysViewDescription>& sysViewInfo,
    const TTableId& tableId, const TString& tablePath,
    const TTableRange& tableRange, const TArrayRef<NMiniKQL::TKqpComputeContextBase::TColumn>& columns,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken, bool reverse);

class TSysViewRangesReader : public TActor<TSysViewRangesReader> {
public:
    using TBase = TActor<TSysViewRangesReader>;

    TSysViewRangesReader(
        const NActors::TActorId& ownerId,
        ui32 scanId,
        const TString& database,
        const TMaybe<NKikimrSysView::TSysViewDescription>& sysViewInfo,
        const TTableId& tableId,
        const TString& tablePath,
        TVector<TSerializedTableRange> ranges,
        const TArrayRef<NMiniKQL::TKqpComputeContextBase::TColumn>& columns,
        TIntrusiveConstPtr<NACLib::TUserToken> userToken,
        bool reverse)
        : TBase(&TSysViewRangesReader::ScanState)
        , OwnerId(ownerId)
        , ScanId(scanId)
        , TableId(tableId)
        , TablePath(tablePath)
        , SysViewInfo(sysViewInfo)
        , Ranges(std::move(ranges))
        , Columns(columns.begin(), columns.end())
        , UserToken(std::move(userToken))
        , Database(database)
        , Reverse(reverse)
    {
    }

    static constexpr auto ActorActivityType() {
        return NKikimrServices::TActivity::KQP_SYSTEM_VIEW_SCAN;
    }

    STFUNC(ScanState) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NKqp::TEvKqpCompute::TEvScanDataAck, Handle);
            hFunc(NKikimr::NKqp::TEvKqpCompute::TEvScanData, Handle);
            hFunc(NKikimr::NKqp::TEvKqpCompute::TEvScanError, ResendToOwnerAndDie);
            hFunc(NKikimr::NKqp::TEvKqpCompute::TEvScanWarning, Handle);
            hFunc(NKqp::TEvKqp::TEvAbortExecution, HandleAbortExecution);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
            hFunc(NActors::TEvInterconnect::TEvNodeDisconnected, ResendToOwnerAndDie);
            hFunc(TEvents::TEvUndelivered, ResendToOwnerAndDie);
            hFunc(NKqp::TEvKqpCompute::TEvScanInitActor, Handle);
            default:
                YDB_LOG_CRIT_CTX(*TlsActivationContext, "NSysView: unexpected event",
                    {"eventType", ev->GetTypeRewrite()});
        }
    }

    void Handle(NKqp::TEvKqpCompute::TEvScanInitActor::TPtr& msg) {
        ActorIdToProto(SelfId(), msg->Get()->Record.MutableScanActorId());
        Send(OwnerId, msg->Release().Release());
    }

    void Handle(NKqp::TEvKqpCompute::TEvScanDataAck::TPtr& ack) {
        Y_DEBUG_ABORT_UNLESS(ack->Sender == OwnerId);
        if (!ScanActorId) {
            if (CurrentRange < Ranges.size()) {
                auto actor = CreateSystemViewScanImpl(
                    SelfId(), ScanId, Database, SysViewInfo, TableId, TablePath, Ranges[CurrentRange].ToTableRange(),
                    Columns, UserToken, Reverse);
                ScanActorId = Register(actor.Release());
                CurrentRange += 1;
            } else {
                if (Ranges.empty()) {
                    auto batch = MakeHolder<NKqp::TEvKqpCompute::TEvScanData>(ScanId, ack->Get()->Generation);
                    batch->Finished = true;
                    Send(OwnerId, batch.Release());
                }
                PassAway();
                return;
            }
        }

        Send(*ScanActorId, new NKqp::TEvKqpCompute::TEvScanDataAck(ack->Get()->FreeSpace, ack->Get()->Generation));
    }

    void Handle(NKqp::TEvKqpCompute::TEvScanData::TPtr& data) {
        bool& finished = (*data->Get()).Finished;
        if (finished) {
            if (CurrentRange != Ranges.size()) {
                finished = false;
                ScanActorId.Clear();
            } else {
                TBase::Send(OwnerId, THolder(data->Release().Release()));
                PassAway();
                return;
            }
        }

        TBase::Send(OwnerId, THolder(data->Release().Release()));
    }

    void Handle(NKqp::TEvKqpCompute::TEvScanWarning::TPtr& ev) {
        TBase::Send(OwnerId, ev->Release().Release());
    }

    void HandleAbortExecution(NKqp::TEvKqp::TEvAbortExecution::TPtr& ev) {
        YDB_LOG_ERROR("Handle NKqp::TEvKqp::TEvAbortExecution: scan aborted",
            {"actorId", TBase::SelfId()},
            {"ownerId", OwnerId},
            {"scanId", ScanId},
            {"tableId", TableId},
            {"statusCode", NYql::NDqProto::StatusIds::StatusCode_Name(ev->Get()->Record.GetStatusCode())},
            {"error", ev->Get()->GetIssues().ToOneLineString()});

        if (ScanActorId) {
            Send(*ScanActorId, THolder(ev->Release().Release()));
        }

        PassAway();
    }

    void ResendToOwnerAndDie(auto& err) {
        TBase::Send(OwnerId, err->Release().Release());
        PassAway();
    }

    void PassAway() {
        if (ScanActorId) {
            Send(*ScanActorId, new TEvents::TEvPoison());
        }
        TBase::PassAway();
    }

private:
    TActorId OwnerId;
    ui32 ScanId;
    TTableId TableId;
    TString TablePath;
    const TMaybe<NKikimrSysView::TSysViewDescription> SysViewInfo;
    TVector<TSerializedTableRange> Ranges;
    TVector<NMiniKQL::TKqpComputeContextBase::TColumn> Columns;
    const TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    const TString Database;
    const bool Reverse;

    ui64 CurrentRange = 0;
    TMaybe<TActorId> ScanActorId;
};

THolder<NActors::IActor> CreateSystemViewScanImpl(
    const NActors::TActorId& ownerId,
    ui32 scanId,
    const TString& database,
    const TMaybe<NKikimrSysView::TSysViewDescription>& sysViewInfo,
    const TTableId& tableId,
    const TString& tablePath,
    TVector<TSerializedTableRange> ranges,
    const TArrayRef<NMiniKQL::TKqpComputeContextBase::TColumn>& columns,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken,
    bool reverse
) {
    if (ranges.size() == 1) {
        return CreateSystemViewScanImpl(ownerId, scanId, database, sysViewInfo, tableId, tablePath, ranges[0].ToTableRange(),
                                    columns, std::move(userToken), reverse);
    }

    if (ranges.empty()) {
        ESysViewType viewType{};
        if (sysViewInfo) {
            viewType = static_cast<ESysViewType>(sysViewInfo->GetType());
        } else if (const auto* legacyType = Registry.SysViewTypesMap.FindPtr(tableId.SysViewInfo)) {
            viewType = *legacyType;
        }

        if (viewType == ESysViewType::EAuthGroups || viewType == ESysViewType::EAuthGroupMembers) {
            // Run the group scanner's administrator check with an interval that excludes every key.
            const TCell minKey[] = {TCell()};
            const TTableRange emptyRange(minKey, true, minKey, false);
            return CreateSystemViewScanImpl(ownerId, scanId, database, sysViewInfo, tableId, tablePath, emptyRange,
                columns, std::move(userToken), reverse);
        }
    }

    return MakeHolder<TSysViewRangesReader>(ownerId, scanId, database, sysViewInfo, tableId, tablePath, std::move(ranges),
        columns, std::move(userToken), reverse);
}

THolder<NActors::IActor> CreateSystemViewScanImpl(
    const NActors::TActorId& ownerId,
    ui32 scanId,
    const TString& database,
    const TMaybe<NKikimrSysView::TSysViewDescription>& sysViewInfo,
    const TTableId& tableId,
    const TString& tablePath,
    const TTableRange& tableRange,
    const TArrayRef<NMiniKQL::TKqpComputeContextBase::TColumn>& columns,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken,
    bool reverse
) {
    Y_UNUSED(tablePath);
    NKikimrSysView::TSysViewDescription sysViewDescription;
    if (sysViewInfo) {
        sysViewDescription = *sysViewInfo;
    } else {
        auto typesIt = Registry.SysViewTypesMap.find(tableId.SysViewInfo);
        Y_ABORT_UNLESS(typesIt != Registry.SysViewTypesMap.end());
        sysViewDescription.SetType(typesIt->second);
        *sysViewDescription.MutableSourceObject() = tableId.PathId.ToProto();
    }

    const auto sysViewType = sysViewDescription.GetType();
    switch (sysViewType) {
    case ESysViewType::EPartitionStats:
        return CreatePartitionStatsScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::ENodes:
        return CreateNodesScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::EQuerySessions:
        return CreateSessionsScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::ECompileCacheQueries:
        return CreateCompileCacheQueriesScan(ownerId, scanId, database, sysViewDescription, tableRange, columns, std::move(userToken));
    case ESysViewType::ETopQueriesByDurationOneMinute:
    case ESysViewType::ETopQueriesByDurationOneHour:
    case ESysViewType::ETopQueriesByReadBytesOneMinute:
    case ESysViewType::ETopQueriesByReadBytesOneHour:
    case ESysViewType::ETopQueriesByCpuTimeOneMinute:
    case ESysViewType::ETopQueriesByCpuTimeOneHour:
    case ESysViewType::ETopQueriesByRequestUnitsOneMinute:
    case ESysViewType::ETopQueriesByRequestUnitsOneHour:
        return CreateQueryStatsScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::EPDisks:
        return CreatePDisksScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::EVSlots:
        return CreateVSlotsScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::EGroups:
        return CreateGroupsScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::EStoragePools:
        return CreateStoragePoolsScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::EStorageStats:
        return CreateStorageStatsScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::ETablets:
         return CreateTabletsScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::EQueryMetricsOneMinute:
    case ESysViewType::EQueryMetricsOneHour:
        return CreateQueryMetricsScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::ETopPartitionsByCpuOneMinute:
    case ESysViewType::ETopPartitionsByCpuOneHour:
        return CreateTopPartitionsByCpuScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::ETopPartitionsByTliOneMinute:
    case ESysViewType::ETopPartitionsByTliOneHour:
        return CreateTopPartitionsByTliScan(ownerId, scanId, database, sysViewDescription, tableRange, columns);
    case ESysViewType::EResourcePoolClassifiers:
        return CreateResourcePoolClassifiersScan(ownerId, scanId, database, sysViewDescription, tableRange, columns,
                                                 std::move(userToken), reverse);
    case ESysViewType::EResourcePools:
        return CreateResourcePoolsScan(ownerId, scanId, database, sysViewDescription, tableRange, columns,
                                       std::move(userToken), reverse);
    case ESysViewType::EAuthUsers:
        return NAuth::CreateUsersScan(ownerId, scanId, database, sysViewDescription, tableRange, columns, std::move(userToken));
    case ESysViewType::EAuthGroups:
        return NAuth::CreateGroupsScan(ownerId, scanId, database, sysViewDescription, tableRange, columns, std::move(userToken));
    case ESysViewType::EAuthGroupMembers:
        return NAuth::CreateGroupMembersScan(ownerId, scanId, database, sysViewDescription, tableRange, columns, std::move(userToken));
    case ESysViewType::EAuthOwners:
        return NAuth::CreateOwnersScan(ownerId, scanId, database, sysViewDescription, tableRange, columns, std::move(userToken));
    case ESysViewType::EAuthPermissions:
    case ESysViewType::EAuthEffectivePermissions:
        return NAuth::CreatePermissionsScan(sysViewType == ESysViewType::EAuthEffectivePermissions,
                                            ownerId, scanId, database, sysViewDescription, tableRange, columns, std::move(userToken));
    case ESysViewType::EShowCreate:
        return CreateShowCreate(ownerId, scanId, database, sysViewDescription, tableRange, columns, std::move(userToken));
    case ESysViewType::EStreamingQueries:
        return CreateStreamingQueriesScan(ownerId, scanId, database, sysViewDescription, tableRange, columns, std::move(userToken), reverse);
    case ESysViewType::EUdfModules:
        return CreateUdfModulesScan(ownerId, scanId, database, sysViewDescription, tableRange, columns, std::move(userToken), reverse);
    default:
        return {};
    }
}

class TSystemViewScanFactory final : public ISystemViewScanFactory {
public:
    THolder<NActors::IActor> Create(const NActors::TActorId& ownerId, ui32 scanId,
        const TString& database, const TMaybe<NKikimrSysView::TSysViewDescription>& sysViewInfo,
        const TTableId& tableId, const TString& tablePath,
        TVector<TSerializedTableRange> ranges, const TArrayRef<NMiniKQL::TKqpComputeContextBase::TColumn>& columns,
        TIntrusiveConstPtr<NACLib::TUserToken> userToken, bool reverse) const override
    {
        return CreateSystemViewScanImpl(ownerId, scanId, database, sysViewInfo, tableId, tablePath,
            std::move(ranges), columns, std::move(userToken), reverse);
    }

    THolder<NActors::IActor> Create(const NActors::TActorId& ownerId, ui32 scanId,
        const TString& database, const TMaybe<NKikimrSysView::TSysViewDescription>& sysViewInfo,
        const TTableId& tableId, const TString& tablePath,
        const TTableRange& tableRange, const TArrayRef<NMiniKQL::TKqpComputeContextBase::TColumn>& columns,
        TIntrusiveConstPtr<NACLib::TUserToken> userToken, bool reverse) const override
    {
        return CreateSystemViewScanImpl(ownerId, scanId, database, sysViewInfo, tableId, tablePath,
            tableRange, columns, std::move(userToken), reverse);
    }
};

} // namespace

ISystemViewScanFactory* CreateSystemViewScanFactory() {
    return new TSystemViewScanFactory;
}

} // NSysView
} // NKikimr
