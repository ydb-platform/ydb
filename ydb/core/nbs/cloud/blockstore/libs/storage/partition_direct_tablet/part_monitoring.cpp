#include "part_database.h"
#include "partition_direct_actor.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/fast_path_service.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/mon_page/mon_render.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/mon_page/mon_util.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/session/partition_session.h>

#include <ydb/core/nbs/cloud/storage/core/protos/media.pb.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/mon.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/cgiparam/cgiparam.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <numeric>
#include <optional>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

using EChaosMode = TChaosConfig::TChaosNodeConfig::EChaosMode;

struct TChaosAction
{
    ui32 NodeId = 0;
    // An absent index means all DBGs.
    std::optional<ui32> DbgIndex;
    EChaosMode Mode = EChaosMode::Enabled;
};

// Enum name of a stored media kind. Unknown values print as the number.
TString StorageMediaKindName(ui32 kind)
{
    TString name = NProto::EStorageMediaKind_Name(
        static_cast<NProto::EStorageMediaKind>(kind));
    if (name.empty()) {
        return ToString(kind);
    }
    return name;
}

std::optional<EChaosMode> ParseChaosMode(TStringBuf action)
{
    if (action == "disable") {
        return EChaosMode::Disabled;
    }
    if (action == "enable") {
        return EChaosMode::Enabled;
    }
    if (action == "lose_write_replies") {
        return EChaosMode::WriteRepliesLost;
    }
    return std::nullopt;
}

TString MakeRedirectResponse(
    ui64 tabletId,
    TStringBuf page,
    TStringBuf message,
    TStringBuf querySuffix = {})
{
    TStringBuilder reply;
    reply << "<p>" << message << "</p>"
          << "<meta http-equiv='refresh' content='0; ?TabletID=" << tabletId
          << "&page=" << page << querySuffix << "'/>";
    return reply;
}

EMonPage ParsePage(const TCgiParameters& cgi)
{
    const TString& page = cgi.Get("page");
    if (page == "dbg") {
        return EMonPage::Dbg;
    }
    if (page == "chaos") {
        return EMonPage::Chaos;
    }
    if (page == "localdb") {
        return EMonPage::LocalDb;
    }
    if (page == "vchunk") {
        return EMonPage::VChunk;
    }
    if (page == "vchunkcounters") {
        return EMonPage::VChunkCounters;
    }
    if (page == "latency") {
        return EMonPage::Latency;
    }
    if (page == "memory") {
        return EMonPage::Memory;
    }
    return EMonPage::Overview;
}

std::optional<size_t> ParseSelectedDbg(const TCgiParameters& cgi)
{
    ui32 dbgIndex = 0;
    if (cgi.Has("dbg") && TryFromString(cgi.Get("dbg"), dbgIndex)) {
        return dbgIndex;
    }
    return std::nullopt;
}

std::optional<TChaosAction> ParseChaosAction(const TCgiParameters& cgi)
{
    const auto mode = ParseChaosMode(cgi.Get("action"));
    if (!mode) {
        return std::nullopt;
    }

    ui32 nodeId = 0;
    if (!cgi.Has("node") || !TryFromString(cgi.Get("node"), nodeId)) {
        return std::nullopt;
    }

    if (cgi.Get("dbg") == "all") {
        return TChaosAction{
            .NodeId = nodeId,
            .Mode = *mode,
        };
    }

    ui32 dbgIndex = 0;
    if (!cgi.Has("dbg") || !TryFromString(cgi.Get("dbg"), dbgIndex)) {
        return std::nullopt;
    }

    return TChaosAction{
        .NodeId = nodeId,
        .DbgIndex = dbgIndex,
        .Mode = *mode,
    };
}

std::optional<ui32> ParseSelectedVChunk(const TCgiParameters& cgi)
{
    ui32 vchunkIndex = 0;
    if (cgi.Has("vchunk") && TryFromString(cgi.Get("vchunk"), vchunkIndex)) {
        return vchunkIndex;
    }
    return std::nullopt;
}

ELatencyPercentile ParseSelectedPercentile(const TCgiParameters& cgi)
{
    const TString& p = cgi.Get("p");
    if (p == "50") {
        return ELatencyPercentile::P50;
    }
    if (p == "90") {
        return ELatencyPercentile::P90;
    }
    if (p == "max") {
        return ELatencyPercentile::Max;
    }
    return ELatencyPercentile::P99;
}

// Per-vchunk row cap. all=1 dumps everything; limit=N overrides the default.
size_t ParseVChunkStatsLimit(const TCgiParameters& cgi)
{
    if (cgi.Get("all") == "1") {
        return 0;
    }
    size_t limit = 0;
    if (cgi.Has("limit") && TryFromString(cgi.Get("limit"), limit)) {
        return limit;
    }
    return DefaultVChunkStatsLimit;
}

std::optional<EOperation> ParseSelectedLatencyOperation(
    const TCgiParameters& cgi)
{
    ui32 opIndex = 0;
    if (cgi.Has("op") && TryFromString(cgi.Get("op"), opIndex) &&
        opIndex < OperationCount)
    {
        return static_cast<EOperation>(opIndex);
    }
    return std::nullopt;
}

template <typename TProto>
std::optional<TString> DumpProto(const TMaybe<TProto>& proto)
{
    if (!proto.Defined()) {
        return std::nullopt;
    }
    return proto->DebugString();
}

TLocalDbContents MakeLocalDbContents(const TTxPartition::TMonitoring& args)
{
    return {
        .VolumeConfig = DumpProto(args.VolumeConfig),
        .DirectBlockGroupsConnections =
            DumpProto(args.DirectBlockGroupsConnections),
        .AddHostInProgress = DumpProto(args.AddHostInProgress),
    };
}

struct TTouchedDDiskCounts
{
    size_t Enabled = 0;
    size_t Disabled = 0;
};

TTouchedDDiskCounts GetTouchedDDiskCounts(
    const TTouchedVChunks& touchedVChunks,
    const TVChunkConfigs& vChunkConfigs)
{
    TTouchedDDiskCounts result;
    size_t configuredTouchedVChunkCount = 0;
    for (const auto& [vChunkIndex, config]: vChunkConfigs) {
        if (touchedVChunks.Get(vChunkIndex)) {
            const size_t ddiskCount = config.GetDDisks().Count();
            const size_t enabledDDiskCount = config.GetEnabledDDisks().Count();
            result.Enabled += enabledDDiskCount;
            result.Disabled += ddiskCount - enabledDDiskCount;
            ++configuredTouchedVChunkCount;
        }
    }

    result.Enabled +=
        (touchedVChunks.GetCount() - configuredTouchedVChunkCount) *
        DefaultPrimaryCount;
    return result;
}

void SendRenderMonPageEvent(
    TActorSystem* actorSystem,
    const TActorId& tablet,
    const TActorId& requester,
    TMonPageData data)
{
    actorSystem->Send(
        tablet,
        new TEvPartitionDirectPrivate::TEvRenderMonPage(
            requester,
            std::move(data)));
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TTabletInfo TPartitionActor::MakeMonTabletInfo() const
{
    const ui32 blockSize = VolumeConfig.GetBlockSize();
    const auto touchedDDiskCounts =
        GetTouchedDDiskCounts(TouchedVChunks, VChunkConfigs);
    TTabletInfo info{
        .TabletId = TabletID(),
        .Generation = Executor()->Generation(),
        .BlockSize = blockSize,
        .BlockCount = 0,
        .VChunkSize = StorageConfig->GetVChunkSize(),
        .VolumeDirectBlockGroupCount = DefaultVolumeDirectBlockGroupCount,
        .TouchedVChunkCount = TouchedVChunks.GetCount(),
        .TouchedEnabledDDiskCount = touchedDDiskCounts.Enabled,
        .TouchedDisabledDDiskCount = touchedDDiskCounts.Disabled,
        .DiskId = VolumeConfig.GetDiskId(),
        .State = FastPathService ? "WORK" : "INIT",
        .MountedClientId = Session ? Session->GetClientId() : TString(),
        .StartTime = StartTime(),
    };
    if (VolumeConfig.PartitionsSize() == 0) {
        return info;
    }

    info.BlockCount = VolumeConfig.GetPartitions(0).GetBlockCount();
    info.FolderId = VolumeConfig.GetFolderId();
    info.CloudId = VolumeConfig.GetCloudId();
    info.ProjectId = VolumeConfig.GetProjectId();
    info.StorageMediaKind =
        StorageMediaKindName(VolumeConfig.GetStorageMediaKind());
    info.TabletVersion = VolumeConfig.GetTabletVersion();
    info.StoragePoolName = VolumeConfig.GetStoragePoolName();
    if (VolumeConfig.GetCreationTs() != 0) {
        info.CreationTime =
            TInstant::MicroSeconds(VolumeConfig.GetCreationTs());
    }
    return info;
}

void TPartitionActor::HandleRenderMonPage(
    const TEvPartitionDirectPrivate::TEvRenderMonPage::TPtr& ev,
    const TActorContext& ctx)
{
    auto* request = ev->Get();
    ctx.Send(
        request->Requester,
        new NMon::TEvRemoteHttpInfoRes(
            RenderMonPage(request->Data, VChunkConfigs, TouchedVChunks)));
}

bool TPartitionActor::OnRenderAppHtmlPage(
    NMon::TEvRemoteHttpInfo::TPtr ev,
    const TActorContext& ctx)
{
    if (!ev) {
        // Probe from the standard tablet page: report that the App page exists
        // so its link is shown.
        return true;
    }

    const auto& cgi = ev->Get()->Cgi();
    const EMonPage page = ParsePage(cgi);

    TMonPageData data{
        .Page = page,
        .SelectedDDiskBalanceStrategy =
            ParseDDiskBalanceStrategy(cgi.Get("strategy")),
        .TabletInfo = MakeMonTabletInfo(),
        .SelectedDbg = ParseSelectedDbg(cgi),
        .SelectedVChunk = ParseSelectedVChunk(cgi),
        .VChunkStatsLimit = ParseVChunkStatsLimit(cgi),
        .ShowVChunks = cgi.Get("showvchunks") == "1",
        .SelectedPercentile = ParseSelectedPercentile(cgi),
        .SelectedLatencyOperation = ParseSelectedLatencyOperation(cgi)};

    // The not-yet-ready tablet renders synchronously.
    if (!FastPathService) {
        data.RuntimeError = "tablet is still initializing";
        ctx.Send(
            ev->Sender,
            new NMon::TEvRemoteHttpInfoRes(
                RenderMonPage(data, VChunkConfigs, TouchedVChunks)));
        return true;
    }

    const bool isBalancePage =
        page == EMonPage::Overview ||
        (page == EMonPage::Dbg && data.SelectedDbg.has_value());
    if (isBalancePage && cgi.Get("action") == "balance" &&
        ev->Get()->GetMethod() == HTTP_METHOD_POST)
    {
        ui32 from = 0;
        ui32 to = 0;
        bool requested = false;
        const bool hasValidRange =
            cgi.Has("from") && cgi.Has("to") &&
            TryFromString(cgi.Get("from"), from) &&
            TryFromString(cgi.Get("to"), to) && from < to &&
            to <= data.TabletInfo.VolumeDirectBlockGroupCount;
        const bool isSelectedDbgRange =
            page != EMonPage::Dbg ||
            (from == *data.SelectedDbg && to == from + 1);
        if (hasValidRange && isSelectedDbgRange) {
            for (ui32 i = from; i < to; ++i) {
                if (auto dbg = FastPathService->GetDirectBlockGroup(i)) {
                    dbg->BalanceDDisks(data.SelectedDDiskBalanceStrategy);
                    requested = true;
                }
            }
        }

        TStringBuilder querySuffix;
        if (page == EMonPage::Dbg) {
            querySuffix << "&dbg=" << *data.SelectedDbg;
        }
        querySuffix << "&strategy="
                    << DDiskBalanceStrategyParam(
                           data.SelectedDDiskBalanceStrategy);

        ctx.Send(
            ev->Sender,
            new NMon::TEvRemoteHttpInfoRes(MakeRedirectResponse(
                TabletID(),
                PageParam(page),
                requested ? "DDisk balancing requested."
                          : "Invalid DDisk balancing request.",
                querySuffix)));
        return true;
    }

    if (page == EMonPage::Overview) {
        data.FastPathServiceInfo = FastPathService->GetMonInfo();
        FastPathService->GatherMonSnapshots(std::nullopt)
            .Subscribe(
                [data = std::move(data),
                 requester = ev->Sender,
                 tablet = SelfId(),
                 actorSystem = TActivationContext::ActorSystem()]   //
                (const TFuture<TVector<TDbgSnapshot>>& future) mutable
                {
                    data.Dbgs = future.GetValue();
                    SendRenderMonPageEvent(
                        actorSystem,
                        tablet,
                        requester,
                        std::move(data));
                });
        return true;
    }

    // Local DB page: read the persisted state in a transaction;
    // CompleteMonitoring renders and replies.
    if (page == EMonPage::LocalDb) {
        ExecuteTx(ctx, CreateTx<TMonitoring>(ev->Sender));
        return true;
    }

    // VChunk page: no index - just the input form (synchronous); with an
    // index - gather the snapshot from the owning DBG's executor.
    if (page == EMonPage::VChunk) {
        if (!data.SelectedVChunk) {
            ctx.Send(
                ev->Sender,
                new NMon::TEvRemoteHttpInfoRes(
                    RenderMonPage(data, VChunkConfigs, TouchedVChunks)));
            return true;
        }

        FastPathService->GatherVChunkMonSnapshot(*data.SelectedVChunk)
            .Subscribe(
                [data = std::move(data),
                 requester = ev->Sender,
                 tablet = SelfId(),
                 actorSystem = TActivationContext::ActorSystem()]   //
                (const TFuture<std::optional<TVChunkSnapshot>>& future) mutable
                {
                    data.VChunk = future.GetValue();
                    SendRenderMonPageEvent(
                        actorSystem,
                        tablet,
                        requester,
                        std::move(data));
                });
        return true;
    }

    if (page == EMonPage::VChunkCounters) {
        const auto detail = (data.ShowVChunks && data.SelectedDbg)
                                ? EVChunkStatsDetail::PerVChunk
                                : EVChunkStatsDetail::TotalOnly;
        FastPathService->GatherVChunkStats(detail, data.SelectedDbg)
            .Subscribe(
                [data = std::move(data),
                 requester = ev->Sender,
                 tablet = SelfId(),
                 actorSystem = TActivationContext::ActorSystem()]   //
                (const TFuture<TVChunkStatsGatherResult>& future) mutable
                {
                    data.VChunkStats = future.GetValue();
                    SendRenderMonPageEvent(
                        actorSystem,
                        tablet,
                        requester,
                        std::move(data));
                });
        return true;
    }

    if (page == EMonPage::Chaos && ev->Get()->GetMethod() == HTTP_METHOD_POST) {
        const auto action = ParseChaosAction(cgi);
        if (action) {
            LOG_INFO(
                ctx,
                NKikimrServices::NBS_PARTITION,
                "%s Mon page requested chaos action=%s nodeId=%u dbg=%s",
                LogTitle.GetWithTime().c_str(),
                cgi.Get("action").c_str(),
                action->NodeId,
                cgi.Get("dbg").c_str());

            FastPathService->SetNodeChaosMode(
                action->NodeId,
                action->DbgIndex,
                action->Mode);
        }

        const TStringBuf message = action
                                       ? "Chaos configuration updated."
                                       : "Invalid chaos configuration request.";
        ctx.Send(
            ev->Sender,
            new NMon::TEvRemoteHttpInfoRes(
                MakeRedirectResponse(TabletID(), "chaos", message)));
        return true;
    }

    // The "Add host" button. POST only: link prefetching must not add hosts.
    // The index is user input from the URL, but HandleAddHostToDBG treats an
    // out-of-range index as a bug and aborts - so bounds-check it here. All
    // other checks live there. The reply bounces back to the same DBG page.
    if (page == EMonPage::Dbg && data.SelectedDbg &&
        cgi.Get("action") == "addhost" &&
        ev->Get()->GetMethod() == HTTP_METHOD_POST)
    {
        TStringBuilder reply;
        if (FastPathService->GetDirectBlockGroup(*data.SelectedDbg)) {
            LOG_INFO(
                ctx,
                NKikimrServices::NBS_PARTITION,
                "%s Mon page requested AddHost dbgId=%lu",
                LogTitle.GetWithTime().c_str(),
                *data.SelectedDbg);

            FastPathService->QueryAddHost(
                *data.SelectedDbg,
                DirectBlockGroupsConnections
                    .GetDirectBlockGroupConnections(*data.SelectedDbg)
                    .GetDBGConnectionsConfigGeneration());
            reply << "<p>Add host requested for "
                  << PrintDbgId(*data.SelectedDbg) << ".</p>";
        } else {
            reply << "<p>" << PrintDbgId(*data.SelectedDbg)
                  << " not found.</p>";
        }

        // Bounce straight back to the same DBG page.
        reply << "<meta http-equiv='refresh' content='0; ?TabletID="
              << TabletID() << "&page=dbg&dbg=" << *data.SelectedDbg << "'/>";
        ctx.Send(ev->Sender, new NMon::TEvRemoteHttpInfoRes(reply));
        return true;
    }

    // The "Remove" button of a host. POST only: link prefetching must not
    // remove hosts. The DBG validates the removal itself.
    if (page == EMonPage::Dbg && data.SelectedDbg &&
        cgi.Get("action") == "removehost" &&
        ev->Get()->GetMethod() == HTTP_METHOD_POST)
    {
        ui32 host = 0;
        const bool hasValidHost = cgi.Has("host") &&
                                  TryFromString(cgi.Get("host"), host) &&
                                  host < MaxHostCount;
        auto dbg = FastPathService->GetDirectBlockGroup(*data.SelectedDbg);
        const bool requested = hasValidHost && dbg;
        if (requested) {
            LOG_INFO(
                ctx,
                NKikimrServices::NBS_PARTITION,
                "%s Mon page requested RemoveHost dbgId=%u hostIndex=%s",
                LogTitle.GetWithTime().c_str(),
                *data.SelectedDbg,
                PrintHostIndex(static_cast<THostIndex>(host)).c_str());

            dbg->RequestRemoveHost(static_cast<THostIndex>(host));
        }

        ctx.Send(
            ev->Sender,
            new NMon::TEvRemoteHttpInfoRes(MakeRedirectResponse(
                TabletID(),
                "dbg",
                requested ? "Remove host requested."
                          : "Invalid remove host request.",
                TStringBuilder() << "&dbg=" << *data.SelectedDbg)));
        return true;
    }

    if (page == EMonPage::Dbg) {
        FastPathService->GatherMonSnapshots(data.SelectedDbg)
            .Subscribe(
                [data = std::move(data),
                 requester = ev->Sender,
                 tablet = SelfId(),
                 actorSystem = TActivationContext::ActorSystem()]   //
                (const TFuture<TVector<TDbgSnapshot>>& future) mutable
                {
                    data.Dbgs = future.GetValue();
                    SendRenderMonPageEvent(
                        actorSystem,
                        tablet,
                        requester,
                        std::move(data));
                });
        return true;
    }

    if (page == EMonPage::Latency || page == EMonPage::Memory) {
        data.FastPathServiceInfo = FastPathService->GetMonInfo();
        FastPathService->GatherMonSnapshots(std::nullopt)
            .Subscribe(
                [data = std::move(data),
                 requester = ev->Sender,
                 tablet = SelfId(),
                 actorSystem = TActivationContext::ActorSystem()]   //
                (const TFuture<TVector<TDbgSnapshot>>& future) mutable
                {
                    data.Dbgs = future.GetValue();
                    SendRenderMonPageEvent(
                        actorSystem,
                        tablet,
                        requester,
                        std::move(data));
                });
        return true;
    }

    if (page == EMonPage::Chaos) {
        data.Chaos = FastPathService->GetChaosConfig();
        FastPathService->GatherMonSnapshots(std::nullopt)
            .Subscribe(
                [data = std::move(data),
                 requester = ev->Sender,
                 tablet = SelfId(),
                 actorSystem = TActivationContext::ActorSystem()]   //
                (const TFuture<TVector<TDbgSnapshot>>& future) mutable
                {
                    data.Dbgs = future.GetValue();
                    SendRenderMonPageEvent(
                        actorSystem,
                        tablet,
                        requester,
                        std::move(data));
                });
        return true;
    }

    return true;
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionActor::PrepareMonitoring(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TMonitoring& args)
{
    Y_UNUSED(ctx);

    TPartitionDatabase db(tx.DB);

    std::initializer_list<bool> results = {
        db.ReadVolumeConfig(args.VolumeConfig),
        db.ReadDirectBlockGroupsConnections(args.DirectBlockGroupsConnections),
        db.ReadAddHostInProgress(args.AddHostInProgress),
    };

    return std::accumulate(
        results.begin(),
        results.end(),
        true,
        std::logical_and<>());
}

void TPartitionActor::ExecuteMonitoring(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TMonitoring& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);
}

void TPartitionActor::CompleteMonitoring(
    const TActorContext& ctx,
    TTxPartition::TMonitoring& args)
{
    TMonPageData data{
        .Page = EMonPage::LocalDb,
        .TabletInfo = MakeMonTabletInfo(),
        .LocalDb = MakeLocalDbContents(args),
    };
    ctx.Send(
        args.Requester,
        new NMon::TEvRemoteHttpInfoRes(
            RenderMonPage(data, VChunkConfigs, TouchedVChunks)));
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
