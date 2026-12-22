#include "schemeshard_impl.h"

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include "schemeshard__operation_common.h"

#include <ydb/core/base/mon_auth.h>
#include <ydb/core/tx/schemeshard/schemeshard__monitoring.h_serialized.h>  // for enum ESweepAlert support methods
#include <ydb/core/protos/schemeshard_database_settings.pb.h>  // for NKikimrDatabaseSettings::TDatabaseSettings

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/tx/datashard/range_ops.h>
#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <library/cpp/html/pcdata/pcdata.h>
#include <library/cpp/protobuf/json/proto2json.h>

#include <algorithm>
#include <util/string/cast.h>
#include <util/string/strip.h>

#include <format>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace std {

// Inherit TString* formatters from std::string* ones.
template <>
struct std::formatter<TString> : std::formatter<std::string> {
    auto format(const TString& s, std::format_context& ctx) const {
        return std::formatter<std::string>::format(s, ctx);
    }
};
template <>
struct std::formatter<TStringBuf> : std::formatter<std::string_view> {
    auto format(const TStringBuf& s, std::format_context& ctx) const {
        return std::formatter<std::string_view>::format(s, ctx);
    }
};

}  // namespace std

namespace {

ui64 TryParseTabletId(TStringBuf tabletIdParam) {
    ui64 tabletId = ui64(NKikimr::NSchemeShard::InvalidTabletId);
    if (tabletIdParam.StartsWith("0x")) {
        TryIntFromString<16>(tabletIdParam.substr(2), tabletId);
    } else {
        TryFromString(tabletIdParam, tabletId);
    }
    return tabletId;
}

bool ParseTablePartitionsFormat(const TStringBuf& input, bool* result) {
    if (input == "shardidx") {
        *result = true;
        return true;
    } else if (input == "position") {
        *result = false;
        return true;
    }
    return false;
}

}  // anonymous namespace

namespace NKikimr {
namespace NSchemeShard {

struct TCgi {
    struct TParam {
        const TStringBuf Name;

        inline TParam(const TStringBuf name) noexcept
            : Name(name)
        {}

        operator TStringBuf () const {
            return Name;
        }

        operator TString () const {
            return ToString(Name);
        }

        template <class TDefVal>
        TString AsHiddenInput(const TDefVal value) const {
            return TStringBuilder()
                << "<input type=\"hidden\" id=\"" << Name << "\" name=\"" << Name << "\" value=\"" << value << "\"/>";
        }

        template <class TDefVal>
        TString AsInput(const TDefVal defValue) const {
            return TStringBuilder()
                << "<div class=\"col-md-4\">"
                << "<label for=\"" << Name << "\"> " << Name << ": <input type=\"text\" class=\"form-control\" id=\"" << Name << "\" name=\"" << Name << "\" value=\"" << defValue << "\" /> </label>"
                << "</div>";
        }

        TString AsInput() const {
            return TStringBuilder()
                << "<div class=\"col-md-4\">"
                << "<label for=\"" << Name << "\"> " << Name << ": <input type=\"text\" class=\"form-control\" id=\"" << Name << "\" name=\"" << Name << "\" /> </label>"
                << "</div>";
        }

        template <class TVal>
        TString AsCgiParam(const TVal value) const {
            return TStringBuilder() << Name << "=" << value;
        }
    };

    static const TParam TabletID;
    static const TParam TxId;
    static const TParam PartId;
    static const TParam OperationId;
    static const TParam OwnerShardIdx;
    static const TParam LocalShardIdx;
    static const TParam ShardID;
    static const TParam OwnerPathId;
    static const TParam LocalPathId;
    static const TParam IsReadOnlyMode;
    // Deprecated: connect (ConnectDatabase) right is now always inherited via DefaultInheritanceType.
    // static const TParam UpdateAccessDatabaseRights;
    // static const TParam UpdateAccessDatabaseRightsDryRun;
    // static const TParam FixAccessDatabaseInheritance;
    // static const TParam FixAccessDatabaseInheritanceDryRun;
    static const TParam Page;
    static const TParam BuildIndexId;
    static const TParam UpdateCoordinatorsConfig;
    static const TParam UpdateCoordinatorsConfigDryRun;
    static const TParam Action;
    static const TParam TablePartitionsFormat;
    static const TParam Start;
    static const TParam Pause;
    static const TParam Resume;
    static const TParam Cancel;
    static const TParam SweepAlert;
    static const TParam StoragePool;
    static const TParam ConfirmSamePool;

    // Settings page tabs (selected via the Page param): DatabaseSettings
    // (effective settings + override editor), BaseSettings (ICB/config/
    // feature flags), SubDomainsSettings (direct subdomains).
    struct TPages {
        static constexpr TStringBuf MainPage = "Main";
        static constexpr TStringBuf AdminPage = "Admin";
        static constexpr TStringBuf AdminRequest = "AdminRequest";
        static constexpr TStringBuf DatabaseSettings = "DatabaseSettings";
        static constexpr TStringBuf BaseSettings = "BaseSettings";
        static constexpr TStringBuf SubDomainsSettings = "SubDomainsSettings";
        static constexpr TStringBuf TransactionList = "TxList";
        static constexpr TStringBuf TransactionInfo = "TxInfo";
        static constexpr TStringBuf PathInfo = "PathInfo";
        static constexpr TStringBuf ShardInfoByTabletId = "ShardInfoByTabletId";
        static constexpr TStringBuf ShardInfoByShardIdx = "ShardInfoByShardIdx";
        static constexpr TStringBuf BuildIndexInfo = "BuildIndexInfo";
    };

    struct TActions {
        static constexpr TStringBuf ChangeDatabaseSettings = "ChangeDatabaseSettings";
        static constexpr TStringBuf SplitOneToOne = "SplitOneToOne";
        static constexpr TStringBuf ForceDropUnsafe = "ForceDropUnsafe";
        static constexpr TStringBuf TablePartitionsFormatSwitch = "TablePartitionsFormatSwitch";
        static constexpr TStringBuf TablePartitionsFormatSweep = "TablePartitionsFormatSweep";
        static constexpr TStringBuf MoveToStoragePool = "MoveToStoragePool";
    };
};

const TCgi::TParam TCgi::TabletID = TStringBuf("TabletID");
const TCgi::TParam TCgi::TxId = TStringBuf("TxId");
const TCgi::TParam TCgi::PartId = TStringBuf("PartId");
const TCgi::TParam TCgi::OperationId = TStringBuf("OperationId");
const TCgi::TParam TCgi::OwnerShardIdx = TStringBuf("OwnerShardIdx");
const TCgi::TParam TCgi::LocalShardIdx = TStringBuf("LocalShardIdx");
const TCgi::TParam TCgi::ShardID = TStringBuf("ShardID");
const TCgi::TParam TCgi::OwnerPathId = TStringBuf("OwnerPathId");
const TCgi::TParam TCgi::LocalPathId = TStringBuf("LocalPathId");
const TCgi::TParam TCgi::IsReadOnlyMode = TStringBuf("IsReadOnlyMode");
// Deprecated: connect (ConnectDatabase) right is now always inherited via DefaultInheritanceType.
// const TCgi::TParam TCgi::UpdateAccessDatabaseRights = TStringBuf("UpdateAccessDatabaseRights");
// const TCgi::TParam TCgi::UpdateAccessDatabaseRightsDryRun = TStringBuf("UpdateAccessDatabaseRightsDryRun");
// const TCgi::TParam TCgi::FixAccessDatabaseInheritance = TStringBuf("FixAccessDatabaseInheritance");
// const TCgi::TParam TCgi::FixAccessDatabaseInheritanceDryRun = TStringBuf("FixAccessDatabaseInheritanceDryRun");
const TCgi::TParam TCgi::Page = TStringBuf("Page");
const TCgi::TParam TCgi::BuildIndexId = TStringBuf("BuildIndexId");
const TCgi::TParam TCgi::UpdateCoordinatorsConfig = TStringBuf("UpdateCoordinatorsConfig");
const TCgi::TParam TCgi::UpdateCoordinatorsConfigDryRun = TStringBuf("UpdateCoordinatorsConfigDryRun");
const TCgi::TParam TCgi::TablePartitionsFormat = TStringBuf("format");
const TCgi::TParam TCgi::Start = TStringBuf("Start");
const TCgi::TParam TCgi::Pause = TStringBuf("Pause");
const TCgi::TParam TCgi::Resume = TStringBuf("Resume");
const TCgi::TParam TCgi::Cancel = TStringBuf("Cancel");
const TCgi::TParam TCgi::SweepAlert = TStringBuf("sweepalert");
const TCgi::TParam TCgi::Action = TStringBuf("Action");
const TCgi::TParam TCgi::StoragePool = TStringBuf("StoragePool");
const TCgi::TParam TCgi::ConfirmSamePool = TStringBuf("ConfirmSamePool");

namespace {

bool IsSchemeShardDevUiMonitoringPage(TStringBuf page) {
    return page == TCgi::TPages::MainPage
        || page == TCgi::TPages::DatabaseSettings
        || page == TCgi::TPages::BaseSettings
        || page == TCgi::TPages::SubDomainsSettings
        || page == TCgi::TPages::TransactionList
        || page == TCgi::TPages::TransactionInfo
        || page == TCgi::TPages::PathInfo
        || page == TCgi::TPages::ShardInfoByTabletId
        || page == TCgi::TPages::ShardInfoByShardIdx
        || page == TCgi::TPages::BuildIndexInfo;
}

bool IsSchemeShardDevUiAdminRequest(const TCgiParameters& cgi, const TActorContext& ctx) {
    if (cgi.Has(TCgi::Action)) {
        return true;
    }

    // The merged view may carry several Page values (query and body may
    // disagree). Classify position-independently and conservatively: admin
    // unless EVERY Page value names a monitoring page — a body value must
    // never mask the query value the dispatcher acts on.
    const auto pages = cgi.equal_range(TCgi::Page);
    if (pages.first == pages.second) {
        return false; // no Page: the dispatcher routes to MainPage (monitoring)
    }
    for (auto it = pages.first; it != pages.second; ++it) {
        const TStringBuf page = it->second;
        if (page == TCgi::TPages::AdminPage || page == TCgi::TPages::AdminRequest) {
            return true;
        }
        if (!IsSchemeShardDevUiMonitoringPage(page)) {
            YDB_LOG_WARN_CTX(ctx, "SchemeShard DevUI request to unknown page",
                {"page", page},
                {"cgi", cgi.Print()},
            );
            return true;
        }
    }
    return false;
}

// Cgi() carries only the query parameters (POST body parameters live in
// ExtendedQuery and are missed by Cgi(), see ydb/core/tablet/
// tablet_monitoring_proxy.cpp): merge both for decisions that must not depend
// on where a parameter rode — the admin gate and the action dispatch. Body
// values win over query values (the sibling forms duplicate their params into
// the query "for knowledge", the body is authoritative).
TCgiParameters MergeCgiParams(const NMon::TEvRemoteHttpInfo& request) {
    TCgiParameters params;
    if (request.ExtendedQuery) {
        for (const auto& i : request.ExtendedQuery->GetPostParams()) {
            params.emplace(i.GetKey(), i.GetValue());
        }
        for (const auto& i : request.ExtendedQuery->GetQueryParams()) {
            params.emplace(i.GetKey(), i.GetValue());
        }
    } else {
        params = request.Cgi();
    }
    return params;
}

} // namespace

class TUpdateCoordinatorsConfigActor : public TActorBootstrapped<TUpdateCoordinatorsConfigActor> {
public:
    struct TItem {
        TPathId PathId;
        TString PathString;
        NKikimrSubDomains::TProcessingParams Params;
    };

    using TCallback = std::function<void(const TString&, const TActorContext&)>;

public:
    TUpdateCoordinatorsConfigActor(TVector<TItem> items, TCallback callback, bool dryRun)
        : Items(std::move(items))
        , Callback(std::move(callback))
        , DryRun(dryRun)
    { }

public:
    void Bootstrap(const TActorContext& ctx) {
        if (Items.empty()) {
            Finish(ctx);
            return;
        }

        ctx.Send(MakeTxProxyID(), new TEvTxUserProxy::TEvGetProxyServicesRequest(), IEventHandle::FlagTrackDelivery);
        Become(&TThis::StateWork);
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev, const TActorContext& ctx) {
        Y_UNUSED(ev);
        Log << "One or more services is unavailable" << Endl;
        Finish(ctx);
    }

    void Handle(TEvTxUserProxy::TEvGetProxyServicesResponse::TPtr& ev, const TActorContext& ctx) {
        Services = ev->Get()->Services;

        for (const auto& item : Items) {
            for (ui64 coordinator : item.Params.GetCoordinators()) {
                if (DryRun) {
                    Log << item.PathString << " (" << coordinator << ") UPDATE SKIPPED (DRY RUN)" << Endl;
                    continue;
                }
                bool inserted = InFlight.emplace(coordinator, &item).second;
                if (inserted) {
                    ctx.Send(Services.LeaderPipeCache, new TEvPipeCache::TEvForward(
                            new TEvSubDomain::TEvConfigure(item.Params),
                            coordinator, true),
                        IEventHandle::FlagTrackDelivery);
                }
            }
        }

        if (!InFlight) {
            Finish(ctx);
        }
    }

    void Handle(TEvSubDomain::TEvConfigureStatus::TPtr& ev, const TActorContext& ctx) {
        auto status = ev->Get()->Record.GetStatus();
        ui64 tabletId = ev->Get()->Record.GetOnTabletId();
        auto it = InFlight.find(tabletId);
        if (it == InFlight.end()) {
            return; // already processed
        }

        const auto* item = it->second;
        Log << item->PathString << " (" << tabletId << ") " << NKikimrTx::TEvSubDomainConfigurationAck::EStatus_Name(status) << Endl;
        InFlight.erase(it);

        if (!InFlight) {
            Finish(ctx);
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev, const TActorContext& ctx) {
        ui64 tabletId = ev->Get()->TabletId;
        auto it = InFlight.find(tabletId);
        if (it == InFlight.end()) {
            return; // already processed
        }

        const auto* item = it->second;
        Log << item->PathString << " (" << tabletId << ") DELIVERY PROBLEM" << Endl;
        InFlight.erase(it);

        if (!InFlight) {
            Finish(ctx);
        }
    }

    void Finish(const TActorContext& ctx) {
        if (Services.LeaderPipeCache) {
            ctx.Send(Services.LeaderPipeCache, new TEvPipeCache::TEvUnlink(0));
        }
        Callback(Log, ctx);
        Die(ctx);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvents::TEvUndelivered, Handle);
            HFunc(TEvTxUserProxy::TEvGetProxyServicesResponse, Handle);
            HFunc(TEvSubDomain::TEvConfigureStatus, Handle);
            HFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
        }
    }

private:
    TVector<TItem> Items;
    TCallback Callback;
    bool DryRun;

    TStringBuilder Log;
    NTxProxy::TTxProxyServices Services;
    THashMap<ui64, const TItem*> InFlight;
};

class TMonitoringShardSplitOneToOne : public TActorBootstrapped<TMonitoringShardSplitOneToOne> {
public:
    TMonitoringShardSplitOneToOne(NMon::TEvRemoteHttpInfo::TPtr&& ev, ui64 schemeShardId, const TPathId& pathId, TTabletId shardId)
        : Ev(std::move(ev))
        , SchemeShardId(schemeShardId)
        , PathId(pathId)
        , ShardId(shardId)
    {}

    void Bootstrap() {
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateWaitTxId);
    }

    STFUNC(StateWaitTxId) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
        }
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        TxId = ev->Get()->TxId;

        auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(TxId, SchemeShardId);

        auto& modifyScheme = *propose->Record.AddTransaction();
        modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);
        modifyScheme.SetInternal(true);

        auto& info = *modifyScheme.MutableSplitMergeTablePartitions();
        info.SetTableOwnerId(PathId.OwnerId);
        info.SetTableLocalId(PathId.LocalPathId);
        info.AddSourceTabletId(ui64(ShardId));
        info.SetAllowOneToOneSplitMerge(true);

        PipeCache = MakePipePerNodeCacheID(EPipePerNodeCache::Leader);
        Send(PipeCache, new TEvPipeCache::TEvForward(propose.Release(), SchemeShardId, /* subscribe */ true));
        Become(&TThis::StateWaitProposed);
    }

    STFUNC(StateWaitProposed) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
        }
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        TString text;
        try {
            NProtobufJson::Proto2Json(ev->Get()->Record, text, {
                .EnumMode = NProtobufJson::TProto2JsonConfig::EnumName,
                .FieldNameMode = NProtobufJson::TProto2JsonConfig::FieldNameSnakeCaseDense,
                .MapAsObject = true,
            });
        } catch (const std::exception& e) {
            Send(Ev->Sender, new NMon::TEvRemoteBinaryInfoRes(
                "HTTP/1.1 500 Internal Error\r\nConnection: Close\r\n\r\nUnexpected failure to serialize the response\r\n"));
            PassAway();
        }

        Send(Ev->Sender, new NMon::TEvRemoteJsonInfoRes(text));
        PassAway();
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr&) {
        Send(Ev->Sender, new NMon::TEvRemoteBinaryInfoRes(
            TStringBuilder() << "HTTP/1.1 502 Bad Gateway\r\nConnection: Close\r\n\r\nSchemeShard tablet disconnected\r\n"));
        PassAway();
    }

    void PassAway() override {
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(0));
        }
        TActorBootstrapped::PassAway();
    }

private:
    NMon::TEvRemoteHttpInfo::TPtr Ev;
    ui64 SchemeShardId;
    TPathId PathId;
    TTabletId ShardId;
    ui64 TxId = 0;
    TActorId PipeCache;
};

class TMonitoringForceDropUnsafe : public TActorBootstrapped<TMonitoringForceDropUnsafe> {
private:
    NMon::TEvRemoteHttpInfo::TPtr Ev;
    ui64 SchemeShardId;
    TString Path;

    ui64 TxId = 0;
    TActorId PipeCache;

public:
    TMonitoringForceDropUnsafe(NMon::TEvRemoteHttpInfo::TPtr&& ev, ui64 schemeShardId, const TString& path)
        : Ev(std::move(ev))
        , SchemeShardId(schemeShardId)
        , Path(path)
    {}

    void Bootstrap() {
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateWaitTxId);
    }

    STFUNC(StateWaitTxId) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
        }
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        TxId = ev->Get()->TxId;

        auto propose = [&]() {
            auto result = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(TxId, SchemeShardId);

            auto& modifyScheme = *result->Record.AddTransaction();
            modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpForceDropUnsafe);
            modifyScheme.SetInternal(true);
            modifyScheme.SetWorkingDir(TString(ExtractParent(Path)));

            auto& drop = *modifyScheme.MutableDrop();
            drop.SetName(TString(ExtractBase(Path)));

            return result;
        }();

        PipeCache = MakePipePerNodeCacheID(EPipePerNodeCache::Leader);
        Send(PipeCache, new TEvPipeCache::TEvForward(propose.Release(), SchemeShardId, /* subscribe */ true));

        Become(&TThis::StateWaitProposed);
    }

    STFUNC(StateWaitProposed) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
        }
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        TString text;
        try {
            NProtobufJson::Proto2Json(ev->Get()->Record, text, {
                .EnumMode = NProtobufJson::TProto2JsonConfig::EnumName,
                .FieldNameMode = NProtobufJson::TProto2JsonConfig::FieldNameSnakeCaseDense,
                .MapAsObject = true,
            });
        } catch (const std::exception& e) {
            Send(Ev->Sender, new NMon::TEvRemoteBinaryInfoRes(
                "HTTP/1.1 500 Internal Error\r\nConnection: Close\r\n\r\nUnexpected failure to serialize the response\r\n"));
            PassAway();
        }

        Send(Ev->Sender, new NMon::TEvRemoteJsonInfoRes(text));
        PassAway();
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr&) {
        Send(Ev->Sender, new NMon::TEvRemoteBinaryInfoRes(
            TStringBuilder() << "HTTP/1.1 502 Bad Gateway\r\nConnection: Close\r\n\r\nSchemeShard tablet disconnected\r\n"));
        PassAway();
    }

    void PassAway() override {
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(0));
        }
        TActorBootstrapped::PassAway();
    }
};

// Moves a shard's channels to other storage pool: notify Hive first, then (only on ack) ask the
// schemeshard to persist the new bindings via TEvMoveShardToStoragePool. Hive-first keeps a
// failed move retryable — nothing is persisted, so the recorded bindings still name the old pool.
class TMonitoringMoveShardToStoragePool : public TActorBootstrapped<TMonitoringMoveShardToStoragePool> {
private:
    NMon::TEvRemoteHttpInfo::TPtr Ev;
    TActorId SchemeShard;
    TTabletId Hive;  // the Hive the request is currently addressed to; updated on a redirect
    TShardIdx ShardIdx;
    TChannelsBindings NewBindings;
    // Keep the request record so it can be re-sent to another Hive on INVALID_OWNER. The
    // TEvCreateTablet event itself is consumed by each send, so it is rebuilt from this record.
    NKikimrHive::TEvCreateTablet CreateRecord;
    bool Redirected = false;

    TActorId PipeCache;

public:
    TMonitoringMoveShardToStoragePool(NMon::TEvRemoteHttpInfo::TPtr&& ev, TActorId schemeShard, TTabletId hive,
            TShardIdx shardIdx, TChannelsBindings newBindings, THolder<TEvHive::TEvCreateTablet> createEv)
        : Ev(std::move(ev))
        , SchemeShard(schemeShard)
        , Hive(hive)
        , ShardIdx(shardIdx)
        , NewBindings(std::move(newBindings))
        , CreateRecord(createEv->Record)
    {}

    void SendCreateTablet() {
        auto ev = MakeHolder<TEvHive::TEvCreateTablet>();
        ev->Record = CreateRecord;
        Send(PipeCache, new TEvPipeCache::TEvForward(ev.Release(), ui64(Hive), /* subscribe */ true));
    }

    void Bootstrap() {
        PipeCache = MakePipePerNodeCacheID(EPipePerNodeCache::Leader);
        SendCreateTablet();
        Become(&TThis::StateWait);
    }

    STFUNC(StateWait) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvHive::TEvCreateTabletReply, Handle);
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
        }
    }

    void SendError(ui32 httpCode, const TString& reason, const TString& details) {
        // Nothing has been persisted, so the action stays retryable.
        Send(Ev->Sender, new NMon::TEvRemoteBinaryInfoRes(TStringBuilder()
            << "HTTP/1.1 " << httpCode << " " << reason << "\r\nConnection: Close\r\n\r\n"
            << details << "\r\n"));
    }

    void Handle(TEvHive::TEvCreateTabletReply::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        const NKikimrProto::EReplyStatus status = record.GetStatus();

        // The tablet lives on a different Hive: re-send the request there. Bindings are persisted
        // only after the owning Hive acks with OK/ALREADY, so a redirect must not persist anything.
        // A tablet is owned by exactly one Hive (the root Hive or a tenant Hive), so a correct Hive
        // redirects at most once; a second INVALID_OWNER means something is wrong, so bail out.
        if (status == NKikimrProto::INVALID_OWNER) {
            const TTabletId redirectTo = TTabletId(record.GetForwardRequest().GetHiveTabletId());
            if (!redirectTo || Redirected) {
                SendError(502, "Bad Gateway", TStringBuilder()
                    << "Hive redirected the request (INVALID_OWNER) but no valid target Hive was"
                       " provided or it redirected more than once; nothing was changed");
                PassAway();
                return;
            }
            Redirected = true;
            // Stop subscribing to the old Hive before addressing the new one.
            Send(PipeCache, new TEvPipeCache::TEvUnlink(ui64(Hive)));
            Hive = redirectTo;
            SendCreateTablet();
            return;  // keep waiting for the reply from the new Hive
        }

        // Any status other than OK/ALREADY means Hive did not apply the move (e.g. BLOCKED or
        // ERROR). Report it and persist nothing, so the recorded bindings still name the old pool.
        if (status != NKikimrProto::OK && status != NKikimrProto::ALREADY) {
            SendError(409, "Conflict", TStringBuilder()
                << "Hive rejected the move: status " << NKikimrProto::EReplyStatus_Name(status)
                << ", error reason " << NKikimrHive::EErrorReason_Name(record.GetErrorReason())
                << "; nothing was changed");
            PassAway();
            return;
        }

        TString text;
        try {
            NProtobufJson::Proto2Json(record, text, {
                .EnumMode = NProtobufJson::TProto2JsonConfig::EnumName,
                .FieldNameMode = NProtobufJson::TProto2JsonConfig::FieldNameSnakeCaseDense,
                .MapAsObject = true,
            });
        } catch (const std::exception& e) {
            Send(Ev->Sender, new NMon::TEvRemoteBinaryInfoRes("HTTP/1.1 500 Internal Error\r\nConnection: Close\r\n\r\nUnexpected failure to serialize the response\r\n"));
            PassAway();
            return;
        }

        // Hive acked; hand the sender and serialized reply to the schemeshard to persist the
        // bindings. That tx answers the HTTP request, so success is reported only once durable.
        Send(SchemeShard, NActors::NewEvent<TEvPrivate::TEvMoveShardToStoragePool>(ShardIdx, std::move(NewBindings), Ev->Sender, std::move(text)));
        PassAway();
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        if (ev->Get()->TabletId != ui64(Hive)) {
            // Stale problem from a Hive we already redirected away from; ignore.
            return;
        }
        // Hive not reached: nothing persisted, so the action is retryable.
        Send(Ev->Sender, new NMon::TEvRemoteBinaryInfoRes(TStringBuilder() << "HTTP/1.1 502 Bad Gateway\r\nConnection: Close\r\n\r\nHive tablet disconnected\r\n"));
        PassAway();
    }

    void PassAway() override {
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(0));
        }
        TActorBootstrapped::PassAway();
    }
};

struct TSchemeShard::TTxMonitoring : public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    NMon::TEvRemoteHttpInfo::TPtr Ev;
    TStringStream Answer;

public:
    TTxMonitoring(TSchemeShard *self, NMon::TEvRemoteHttpInfo::TPtr ev)
        : TBase(self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override { return TXTYPE_MONITORING; }

    bool Execute(NTabletFlatExecutor::TTransactionContext &txc, const TActorContext &ctx) override {
        Y_UNUSED(txc);

        const TCgiParameters& cgi = Ev->Get()->Cgi();

        YDB_LOG_DEBUG_CTX(ctx, "TTxMonitoring.Execute",
            {"cgi", cgi.Print()},
        );

        if (cgi.Has(TCgi::Action)) {
            NIceDb::TNiceDb db(txc.DB);
            db.NoMoreReadsForTx();

            HandleAction(cgi.Get(TCgi::Action), db, ctx);
            return true;
        }

        const TString page = cgi.Has(TCgi::Page) ? cgi.Get(TCgi::Page) : ToString(TCgi::TPages::MainPage);

        if (page ==  TCgi::TPages::AdminRequest) {
            NIceDb::TNiceDb db(txc.DB);
            db.NoMoreReadsForTx();

            LinkToMain(Answer);
            OutputAdminRequestPage(Answer, db, cgi, ctx);
            return true;
        }

        if (page == TCgi::TPages::MainPage) {
            OutputMainPage(Answer);
            return true;
        }

        LinkToMain(Answer);

        if (page == TCgi::TPages::TransactionList)
        {
            OutputTxListPage(Answer);
        }
        else if (page == TCgi::TPages::TransactionInfo)
        {
            auto txId = TTxId(FromStringWithDefault<ui64>(cgi.Get(TCgi::TxId), ui64(InvalidTxId)));
            auto partId = cgi.Has(TCgi::PartId)
                ? TSubTxId(FromStringWithDefault<ui64>(cgi.Get(TCgi::PartId), ui64(InvalidSubTxId)))
                : FirstSubTxId;
            OutputTxInfoPage(TOperationId(txId, partId), Answer);
        }
        else if (page == TCgi::TPages::ShardInfoByTabletId)
        {
            TTabletId tabletId = TTabletId(TryParseTabletId(cgi.Get(TCgi::ShardID)));
            OutputShardInfoPageByShardID(tabletId, Answer);
        }
        else if (page == TCgi::TPages::ShardInfoByShardIdx)
        {
            auto shardIdx = TShardIdx(
                FromStringWithDefault<ui64>(cgi.Get(TCgi::OwnerShardIdx), InvalidOwnerId),
                TLocalShardIdx(FromStringWithDefault<ui64>(cgi.Get(TCgi::LocalShardIdx), ui64(InvalidLocalShardIdx)))
                );
            OutputShardInfoPageByShardIdx(shardIdx, Answer);
        }
        else if (page == TCgi::TPages::PathInfo)
        {
            TLocalPathId ownerPathId = FromStringWithDefault<ui64>(cgi.Get(TCgi::OwnerPathId), InvalidOwnerId);
            TLocalPathId localPathId = FromStringWithDefault<ui64>(cgi.Get(TCgi::LocalPathId), InvalidLocalPathId);
            TPathId pathId(ownerPathId, localPathId);
            OutputPathInfoPage(pathId, Answer);
        }
        else if (page == TCgi::TPages::AdminPage)
        {
            OutputAdminPage(Answer);
            OutputTablePartitionsFormatSweepSection(Answer);
        }
        else if (page == TCgi::TPages::DatabaseSettings)
        {
            OutputSettingsTabs(Answer, page);
            OutputDatabaseSettingsPage(Answer);
        }
        else if (page == TCgi::TPages::BaseSettings)
        {
            OutputSettingsTabs(Answer, page);
            OutputBaseSettingsPage(Answer);
        }
        else if (page == TCgi::TPages::SubDomainsSettings)
        {
            OutputSettingsTabs(Answer, page);
            OutputSubDomainsSettingsPage(Answer);
        }
        else if (page == TCgi::TPages::BuildIndexInfo)
        {
            auto id = TIndexBuildId(FromStringWithDefault<ui64>(cgi.Get(TCgi::BuildIndexId), ui64(InvalidIndexBuildId)));
            BuildIndexInfoPage(id, Answer);
        }

        return true;
    }

    void Complete(const TActorContext &ctx) override {
        if (Ev && Answer) {
            ctx.Send(Ev->Sender, new NMon::TEvRemoteHttpInfoRes(Answer.Str()));
        }
    }

private:
    void LinkToMain(TStringStream& str) const {
        str << "<a href='app?" << TCgi::TabletID.AsCgiParam(Self->TabletID())
                               << "&" << TCgi::Page.AsCgiParam(TCgi::TPages::MainPage) << "'>";
        str << "Back to main scheme shard page";
        str << "</a><br>";
    }

    void OutputAdminRequestPage(TStringStream& str, NIceDb::TNiceDb& db, const TCgiParameters& cgi, const TActorContext& ctx) const {
        if (cgi.Has(TCgi::IsReadOnlyMode)) {
            TString rowStr = cgi.Get(TCgi::IsReadOnlyMode);
            auto value = FromStringWithDefault<ui64>(rowStr, ui64(0));
            auto valueStr =  ToString(value);

            TStringBuilder debug;
            debug << "IsReadOnlyMode changed from " << ToString(Self->IsReadOnlyMode)
                  << " to " << valueStr;

            YDB_LOG_EMERG_CTX(ctx, "TSchemeShard::TTxMonitoring AdminRequest",
                {"debug", debug},
            );
            str << debug;

            db.Table<Schema::SysParams>().Key(Schema::SysParam_IsReadOnlyMode).Update(
                    NIceDb::TUpdate<Schema::SysParams::Value>(valueStr));
            Self->IsReadOnlyMode = value;
        }

        // Deprecated: connect (ConnectDatabase) right is now always inherited via DefaultInheritanceType.
        // These admin actions (UpdateAccessDatabaseRights / FixAccessDatabaseInheritance) are no longer available.
        /*
        if (cgi.Has(TCgi::UpdateAccessDatabaseRights)) {
            TString rowDryRunStr = cgi.Get(TCgi::UpdateAccessDatabaseRightsDryRun);
            auto valueDryRun = FromStringWithDefault<ui64>(rowDryRunStr, ui64(1));
            auto valueDryRunStr =  ToString(valueDryRun);

            TStringBuilder debug;
            debug << "Triggered UpdateAccessDatabaseRights with DryRunVal: " << valueDryRunStr;

            YDB_LOG_EMERG_CTX(ctx, "TSchemeShard::TTxMonitoring AdminRequest",
                {"debug", debug},
            );
            str << debug;

            TStringStream templateAnswer = str;
            str.clear();

            OutputAdminPage(templateAnswer);
            OutputTablePartitionsFormatSweepSection(templateAnswer);

            auto func = [templateAnswer] (const TMap<TPathId, TSet<TString>>& done) -> NActors::IEventBase* {
                TStringStream str = templateAnswer;
                HTML(str) {
                    TABLE_SORTABLE_CLASS("table") {
                        TABLEHEAD() {
                            TABLER() {
                                TABLEH() {str << "DomainId";}
                                TABLEH() {str << "Sid";}
                            }
                            str << "\n";
                        }

                        for (const auto& item: done) {
                            const TPathId& domainId = item.first;

                            for (const auto& sid: item.second) {
                                TABLER() {
                                    TABLED() { str << domainId; }
                                    TABLED() { str << sid; }
                                }
                                str << "\n";
                            }
                        }
                    }
                }

                return new NMon::TEvRemoteHttpInfoRes(str.Str());
            };

            Self->Execute(Self->CreateTxUpgradeAccessDatabaseRights(Ev->Sender, bool(valueDryRun), func), ctx);

            return;
        }

        if (cgi.Has(TCgi::FixAccessDatabaseInheritance)) {
            TString rowDryRunStr = cgi.Get(TCgi::FixAccessDatabaseInheritanceDryRun);
            auto valueDryRun = FromStringWithDefault<ui64>(rowDryRunStr, ui64(1));
            auto valueDryRunStr =  ToString(valueDryRun);

            TStringBuilder debug;
            debug << "Triggered FixAccessDatabaseInheritance with DryRunVal: " << valueDryRunStr;

            YDB_LOG_EMERG_CTX(ctx, "TSchemeShard::TTxMonitoring AdminRequest",
                {"debug", debug},
            );
            str << debug;

            TStringStream templateAnswer = str;
            str.clear();

            OutputAdminPage(templateAnswer);
            OutputTablePartitionsFormatSweepSection(templateAnswer);

            auto func = [templateAnswer] (const TMap<TPathId, TSet<TString>>& done) -> NActors::IEventBase* {
                TStringStream str = templateAnswer;
                HTML(str) {
                    TABLE_SORTABLE_CLASS("table") {
                        TABLEHEAD() {
                            TABLER() {
                                TABLEH() {str << "DomainId";}
                                TABLEH() {str << "Sid";}
                            }
                            str << "\n";
                        }

                        for (const auto& item: done) {
                            const TPathId& domainId = item.first;

                            for (const auto& sid: item.second) {
                                TABLER() {
                                    TABLED() { str << domainId; }
                                    TABLED() { str << sid; }
                                }
                                str << "\n";
                            }
                        }
                    }
                }

                return new NMon::TEvRemoteHttpInfoRes(str.Str());
            };

            Self->Execute(Self->CreateTxMakeAccessDatabaseNoInheritable(Ev->Sender, bool(valueDryRun), func), ctx);

            return;
        }
        */

        if (cgi.Has(TCgi::UpdateCoordinatorsConfig)) {
            TString rawDryRunStr = cgi.Get(TCgi::UpdateCoordinatorsConfigDryRun);
            auto valueDryRun = FromStringWithDefault<ui64>(rawDryRunStr, ui64(1));

            TStringBuilder debug;
            debug << "Triggered UpdateCoordinatorsConfig, dryRun = " << valueDryRun;

            YDB_LOG_EMERG_CTX(ctx, "TSchemeShard::TTxMonitoring AdminRequest",
                {"debug", debug},
            );
            str << "<pre>";
            str << debug << Endl;

            TVector<TUpdateCoordinatorsConfigActor::TItem> items;
            for (const auto& kv : Self->SubDomains) {
                auto pathId = kv.first;
                auto path = TPath::Init(pathId, Self);
                auto pathString = path.PathString();
                const auto& subDomain = kv.second;
                if (subDomain->GetAlter()) {
                    str << "Skipping " << pathString << ": active alter found" << Endl;
                    continue;
                }
                if (path.Base()->IsRoot()) {
                    str << "Skipping " << pathString << ": not updating root" << Endl;
                    continue;
                }
                auto params = subDomain->GetProcessingParams();
                if (params.GetVersion() <= 0) {
                    str << "Skipping " << pathString << ": processing params version is " << params.GetVersion() << Endl;
                    continue;
                }
                auto& item = items.emplace_back();
                item.PathId = pathId;
                item.PathString = pathString;
                item.Params = std::move(params);
            }

            str << "</pre>";
            OutputAdminPage(str);
            OutputTablePartitionsFormatSweepSection(str);

            auto callback = [sender = Ev->Sender, str = std::move(str)] (const TString& log, const TActorContext& ctx) mutable {
                str << "<pre>" << log << "</pre>";

                ctx.Send(sender, new NMon::TEvRemoteHttpInfoRes(str.Str()));
            };
            str.clear();

            ctx.Register(new TUpdateCoordinatorsConfigActor(std::move(items), std::move(callback), valueDryRun));
            return;
        }
    }

    TString AttrDisabled(bool enabled) const {
        return (enabled ? "" : "disabled='disabled'");
    };

    TString SubmitButton(const TStringBuf value, bool enabled = true) const {
        return TStringBuilder()
            << "<div class='col-md-4'><input class='btn btn-default' type='submit' value='" << value << "'" << AttrDisabled(enabled) << "></div>" << Endl;
    }

    TStringBuf TabletDevUiAppPath() const {
        return AppData()->FeatureFlags.GetEnableTabletDevUiSecurePath()
            ? TABLET_DEV_UI_SECURE_MON_RELATIVE_PATH
            : TStringBuf("app");
    }

    void ActionForceDropUnsafe(const TPathId pathId, TStringStream& str) const {
        // Duplicate params in query string in addition to form-urlencoded body
        // to give user clear knowledge what parameters were.
        // Params in the body are the actually used ones, query parameters will be ignored
        // (see ydb/core/tablet/tablet_monitoring_proxy.cpp).
        const TStringBuf appPath = TabletDevUiAppPath();
        const TString actionUrl = TStringBuilder() << appPath << "?" << TCgi::TabletID.AsCgiParam(Self->TabletID())
            << "&" << TCgi::Action.AsCgiParam(TCgi::TActions::ForceDropUnsafe)
            << "&" << TCgi::OwnerPathId.AsCgiParam(pathId.OwnerId)
            << "&" << TCgi::LocalPathId.AsCgiParam(pathId.LocalPathId)
        ;
        str << "<form action='" << actionUrl << "' method='POST' id='tblMonSSFrm' name='tblMonSSFrm' class='form-group' accept-charset='utf-8'>" << Endl;
        str << TCgi::TabletID.AsHiddenInput(Self->TabletID());
        str << TCgi::Action.AsHiddenInput(TCgi::TActions::ForceDropUnsafe);
        str << TCgi::OwnerPathId.AsHiddenInput(pathId.OwnerId);
        str << TCgi::LocalPathId.AsHiddenInput(pathId.LocalPathId);
        str << R"(<div style='display: flex; align-items: center;'>)" << SubmitButton("ForceDropUnsafe") << "</div>";
        str << "</form>" << Endl;
    }

    void ActionSwitchTablePartitionsFormat(const TPathId pathId, TStringStream& str) const {
        auto* tableInfoPtr = Self->Tables.FindPtr(pathId);
        if (!tableInfoPtr) {
            return;
        }

        const bool switchEnabled = AppData()->FeatureFlags.GetEnableTablePartitionsFormatShardIdx();

        const bool currentShardIdxFormat = (*tableInfoPtr)->PartitionsInShardIdxFormat;
        const TStringBuf format = currentShardIdxFormat ? "position" : "shardidx";

        // Duplicate params in query string in addition to form-urlencoded body
        // to give user clear knowledge what parameters were.
        // Params in the body are the actually used ones, query parameters will be ignored
        // (see ydb/core/tablet/tablet_monitoring_proxy.cpp, TTabletMonitoringProxyActor::Handle(NMon::TEvHttpInfo::TPtr))
        const TStringBuf appPath = TabletDevUiAppPath();
        const TString actionUrl = TStringBuilder() << appPath << "?" << TCgi::TabletID.AsCgiParam(Self->TabletID())
            << "&" << TCgi::Action.AsCgiParam(TCgi::TActions::TablePartitionsFormatSwitch)
            << "&" << TCgi::OwnerPathId.AsCgiParam(pathId.OwnerId)
            << "&" << TCgi::LocalPathId.AsCgiParam(pathId.LocalPathId)
            << "&" << TCgi::TablePartitionsFormat.AsCgiParam(format)
        ;

        str << "Current table partitions storage format: <code>" << (currentShardIdxFormat ? "shardidx" : "position") << "</code><br>" << Endl;

        str << std::format(R"(
                <div class='container col-md-12'>
                    <form method='POST' class='form-horizontal col-md-12' action='{0}' {7}>
                        <input type='hidden' id='TabletID' name='{1}' value='{2}' />
                        <input type='hidden' id='Action' name='{3}' value='{4}' />
                        <input type='hidden' id='format' name='{5}' value='{6}'/>
                        <div class='form-group col-md-12'>
                            <input class='btn btn-primary btn-lg' type='submit' {7}>
                        </div>
                    </form>
                </div>
            )",
            /* {0} */ actionUrl,
            /* {1} */ TCgi::TabletID.Name,
            /* {2} */ Self->TabletID(),
            /* {3} */ TCgi::Action.Name,
            /* {4} */ TCgi::TActions::TablePartitionsFormatSwitch,
            /* {5} */ TCgi::TablePartitionsFormat.Name,
            /* {6} */ format,
            /* {7} */ AttrDisabled(switchEnabled)
        );
    }

    void OutputTablePartitionsFormatSweepSection(TStringStream& str) const {
        const auto& sweep = Self->TablePartitionsFormatSweep;

        const bool switchEnabled = AppData()->FeatureFlags.GetEnableTablePartitionsFormatShardIdx()
            && (Self->Tables.size() > 0)
        ;

        bool startEnabled = switchEnabled && (sweep.Status == TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Idle);
        bool pauseEnabled = switchEnabled && (sweep.Status == TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Running);
        bool resumeEnabled = switchEnabled && (sweep.Status == TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Paused);
        bool cancelEnabled = switchEnabled && (sweep.Status != TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Idle);

        // Duplicate params in query string in addition to form-urlencoded body
        // to give user clear knowledge what parameters were.
        // Params in the body are the actually used ones, query parameters will be ignored
        // (see ydb/core/tablet/tablet_monitoring_proxy.cpp, TTabletMonitoringProxyActor::Handle(NMon::TEvHttpInfo::TPtr)).
        const TStringBuf appPath = TabletDevUiAppPath();
        const TString actionUrl = TStringBuilder() << appPath
            << "?" << TCgi::TabletID.AsCgiParam(Self->TabletID())
            << "&" << TCgi::Page.AsCgiParam(TCgi::TPages::AdminPage)
            << "&" << TCgi::Action.AsCgiParam(TCgi::TActions::TablePartitionsFormatSweep)
        ;

        str << "<legend>Table partitions storage format sweep:</legend>" << Endl;

        const TCgiParameters& params = Ev->Get()->Cgi();

        // Alert
        if (params.Has(TCgi::SweepAlert)) {
            ui8 num;
            if (TryFromString<ui8>(params.Get(TCgi::SweepAlert), num) && num < GetEnumItemsCount<ESweepAlert>()) {
                str << "<div class='alert alert-info' role='alert'>" << ESweepAlert(num) << "</div>" << Endl;
            }
        }

        // Current status
        str << "<div class='container col-md-12'>" << Endl;
        str << "<h4>Status</h4>" << Endl;
        str << "Currently: <code>" << sweep.Status << "</code>";
        if (sweep.Status != TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Idle) {
            str << ", switch to format: <code>" << (sweep.TargetIsShardIdx ? "shardidx" : "position") << "</code>" << Endl;
        }
        str << "<br>" << Endl;
        str << "Tables:"
            << " " << Self->TabletCounters->Simple()[COUNTER_FORMAT_POSITION_TABLE_COUNT].Get() << " in <code>position</code>"
            << ", " << Self->TabletCounters->Simple()[COUNTER_FORMAT_SHARDIDX_TABLE_COUNT].Get() << " in <code>shardidx</code>"
            << ", total " << Self->Tables.size()
            << "<br>" << Endl;
        str << "</div>" << Endl;

        // Progress
        if (sweep.Status != TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Idle) {
            str << std::format(R"(
                    <div class='container col-md-12'>
                        <h4>Progress</h4>
                        <div class='col-md-2'>Done: {}</div>
                        <div class='col-md-2'>Skipped: {}</div>
                        <div class='col-md-2'>Queued: {}</div>
                    </div>
                )",
                sweep.Done,
                sweep.Skipped,
                sweep.Queue.size()
            );
        }

        // Start block
        str << std::format(R"(
                <div class='container col-md-12'>
                    <h4>Start sweep</h4>
                    <form method='POST' class='form-horizontal col-md-12' action='{0}' {9}>
                        <input type='hidden' id='TabletID' name='{1}' value='{2}' />
                        <input type='hidden' id='Page' name='{3}' value='{4}' />
                        <input type='hidden' id='Action' name='{5}' value='{6}' />
                        <input type='hidden' id='Start' name='{8}' value='1'/>
                        <div class='form-inline'>
                            <input class='form-control' type='radio' id='shardidx' name='{7}' value='shardidx' aria-describedby='start-help' checked {9}>
                            <label class='control-label' for='shardidx'>shardidx</label>
                            <input class='form-control' type='radio' id='position' name='{7}' value='position' aria-describedby='start-help' {9}>
                            <label class='control-label' for='position'>position</label>
                            <span id='start-help' class='help-block'>Tables will be converted to a selected partitions storage format.</span>
                        </div>
                        <div class='form-group col-md-12'>
                            <input class='btn btn-primary btn-lg' type='submit' value='{8}' {9}>
                        </div>
                    </form>
                </div>
            )",
            /* {0} */ actionUrl,
            /* {1} */ TCgi::TabletID.Name,
            /* {2} */ Self->TabletID(),
            /* {3} */ TCgi::Page.Name,
            /* {4} */ TCgi::TPages::AdminPage,
            /* {5} */ TCgi::Action.Name,
            /* {6} */ TCgi::TActions::TablePartitionsFormatSweep,
            /* {7} */ TCgi::TablePartitionsFormat.Name,
            /* {8} */ TCgi::Start.Name,
            /* {9} */ AttrDisabled(startEnabled)
        );

        // Control block
        str << std::format(R"(
                <div class='container col-md-12'>
                    <h4>Controls</h4>
                    <div class='btn-toolbar'>
                        <div class='btn-group'>
                            <form method='POST' action='{0}' {8}>
                                <input type='hidden' id='TabletID' name='{1}' value='{2}' />
                                <input type='hidden' id='Page' name='{3}' value='{4}' />
                                <input type='hidden' id='Action' name='{5}' value='{6}' />
                                <input type='hidden' id='Pause' name='{7}' value='1'/>
                                <input class='btn btn-default' type='submit' value='{7}' {8}/>
                            </form>
                        </div>
                        <div class='btn-group'>
                            <form method='POST' action='{0}' {10}>
                                <input type='hidden' id='TabletID' name='{1}' value='{2}' />
                                <input type='hidden' id='Page' name='{3}' value='{4}' />
                                <input type='hidden' id='Action' name='{5}' value='{6}' />
                                <input type='hidden' id='Resume' name='{9}' value='1'/>
                                <input class='btn btn-default' type='submit' value='{9}' {10}/>
                            </form>
                        </div>
                        <div class='btn-group'>
                            <form method='POST' action='{0}' {12}>
                                <input type='hidden' id='TabletID' name='{1}' value='{2}' />
                                <input type='hidden' id='Page' name='{3}' value='{4}' />
                                <input type='hidden' id='Action' name='{5}' value='{6}' />
                                <input type='hidden' id='Cancel' name='{11}' value='1'/>
                                <input class='btn btn-default' type='submit' value='{11}' {12}/>
                            </form>
                        </div>
                    </div>
                </div>
            )",
            /* {0} */ actionUrl,
            /* {1} */ TCgi::TabletID.Name,
            /* {2} */ Self->TabletID(),
            /* {3} */ TCgi::Page.Name,
            /* {4} */ TCgi::TPages::AdminPage,
            /* {5} */ TCgi::Action.Name,
            /* {6} */ TCgi::TActions::TablePartitionsFormatSweep,
            /* {7} */ TCgi::Pause.Name,
            /* {8} */ AttrDisabled(pauseEnabled),
            /* {9} */ TCgi::Resume.Name,
            /* {10} */ AttrDisabled(resumeEnabled),
            /* {11} */ TCgi::Cancel.Name,
            /* {12} */ AttrDisabled(cancelEnabled)
        );
    }

    void OutputAdminPage(TStringStream& str) const {
        {
            str << "<form method=\"GET\" id=\"tblMonSSFrm\" name=\"tblMonSSFrm\" class=\"form-group\">" << Endl;
            str << "<legend> Settings to change: </legend>";
            str << TCgi::TabletID.AsHiddenInput(Self->TabletID());
            str << TCgi::Page.AsHiddenInput(TCgi::TPages::AdminRequest);
            str << "<div style=\"display: flex; align-items: center;\">";
            str << TCgi::IsReadOnlyMode.AsInput(Self->IsReadOnlyMode);
            str << SubmitButton("Set");
            str << "</div>";
            str << "</form>" << Endl;
        }
        // Deprecated: connect (ConnectDatabase) right is now always inherited via DefaultInheritanceType.
        // These admin sections (UpdateAccessDatabaseRights / FixAccessDatabaseInheritance) are no longer shown.
        /*
        {
            str << "<form method=\"GET\" id=\"tblMonSSFrm\" name=\"tblMonSSFrm\" class=\"form-group\">" << Endl;
            str << "<legend> Execute upgrade DB's ACL, grant ACCESS to all existed users: </legend>";
            str << TCgi::TabletID.AsHiddenInput(Self->TabletID());
            str << TCgi::Page.AsHiddenInput(TCgi::TPages::AdminRequest);
            str << TCgi::UpdateAccessDatabaseRights.AsHiddenInput("1");
            str << "<div style=\"display: flex; align-items: center;\">";
            str << TCgi::UpdateAccessDatabaseRightsDryRun.AsInput(1);
            str << SubmitButton("Run");
            str << "</div>";
            str << "</form>" << Endl;
        }
        {
            str << "<form method=\"GET\" id=\"tblMonSSFrm\" name=\"tblMonSSFrm\" class=\"form-group\">" << Endl;
            str << "<legend> Make all Access Database rights no inheritable at all database: </legend>";
            str << TCgi::TabletID.AsHiddenInput(Self->TabletID());
            str << TCgi::Page.AsHiddenInput(TCgi::TPages::AdminRequest);
            str << TCgi::FixAccessDatabaseInheritance.AsHiddenInput("1");
            str << "<div style=\"display: flex; align-items: center;\">";
            str << TCgi::FixAccessDatabaseInheritanceDryRun.AsInput(1);
            str << SubmitButton("Run");
            str << "</div>";
            str << "</form>" << Endl;
        }
        */
        {
            str << "<form method=\"GET\" id=\"tblMonSSFrmUpdateCoordinatorsConfig\" name=\"tblMonSSFrmUpdateCoordinatorsConfig\" class=\"form-group\">" << Endl;
            str << "<legend> Send configuration update to all coordinators: </legend>";
            str << TCgi::TabletID.AsHiddenInput(Self->TabletID());
            str << TCgi::Page.AsHiddenInput(TCgi::TPages::AdminRequest);
            str << TCgi::UpdateCoordinatorsConfig.AsHiddenInput("1");
            str << "<div style=\"display: flex; align-items: center;\">";
            str << TCgi::UpdateCoordinatorsConfigDryRun.AsInput(1);
            str << SubmitButton("Run");
            str << "</div>";
            str << "</form>" << Endl;
        }
    }

    // Renders one ICB control row with its value's source label
    // (CONFIG/ICB/CODE); a non-default value is highlighted.
    void OutputControlRow(
        TStringStream& str,
        const TStringBuf name,
        const TControlWrapper& control,
        const google::protobuf::Message* configSection = nullptr
    ) const {
        const auto* configField = configSection
            ? configSection->GetDescriptor()->FindFieldByName(name)
            : nullptr;
        const auto source = Self->ResolveBaseControlSource(control, configSection, configField);
        HTML(str) {
            TABLER() {
                TABLED() { str << name; }
                if (!control.IsDefault()) {
                    TABLED() { str << "<b><font color='red'>" << i64(control) << "</font></b>"; }
                } else {
                    TABLED() { str << i64(control); }
                }
                TABLED() { str << control.GetDefault(); }
                TABLED() { str << ToString(source); }
            }
            str << "\n";
        }
    }

    void OutputControlSection(
        TStringStream& str,
        const TStringBuf title,
        const TVector<std::pair<TStringBuf, TControlWrapper*>>& controls,
        const google::protobuf::Message* configSection = nullptr
    ) const {
        HTML(str) {
            TAG(TH3) { str << title; }
            TABLE_SORTABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() { str << "Control"; }
                        TABLEH() { str << "Current value"; }
                        TABLEH() { str << "Default"; }
                        TABLEH() { str << "Source"; }
                    }
                    str << "\n";
                }
                for (const auto& [name, control] : controls) {
                    OutputControlRow(str, name, *control, configSection);
                }
            }
        }
    }

    // Shared tab navigation of the settings pages.
    void OutputSettingsTabs(TStringStream& str, TStringBuf activePage) const {
        const TStringBuf appPath = TabletDevUiAppPath();
        const auto tabUrl = [&](TStringBuf page) {
            return TStringBuilder() << appPath
                << "?" << TCgi::TabletID.AsCgiParam(Self->TabletID())
                << "&" << TCgi::Page.AsCgiParam(page);
        };
        const auto tab = [&](TStringBuf page, TStringBuf label) {
            str << "<li role='presentation' class='" << (page == activePage ? "active" : "") << "'>"
                << "<a href='" << tabUrl(page) << "'>" << label << "</a></li>";
        };
        HTML(str) {
            TAG(TH3) { str << "Settings:"; }
            str << "<ul class='nav nav-tabs'>";
            tab(TCgi::TPages::DatabaseSettings, "Database settings");
            tab(TCgi::TPages::BaseSettings, "Base settings");
            // Pure subdomains can live on the domain schemeshard too (stuck
            // between CreateSubDomain and the hive's tenant-SS creation), so
            // the tab is unconditional; the page lists the applicable rows.
            tab(TCgi::TPages::SubDomainsSettings, "Subdomains settings");
            str << "</ul>";
            str << "<br/>";
        }
    }

    // Feature flags as seen by this schemeshard, rendered from the shared
    // registry: the config field name, the member value and the discipline.
    void OutputFeatureFlagsSection(TStringStream& str) const {
        HTML(str) {
            TAG(TH3) { str << "Feature flags:"; }
            str << "<p>As seen by this schemeshard. Live flags are refreshed on every "
                   "config delivery (a reload suffices); boot-only flags are baked at "
                   "tablet start and marked restart required.</p>";
            TABLE_SORTABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() { str << "Flag"; }
                        TABLEH() { str << "Value"; }
                        TABLEH() { str << "Discipline"; }
                    }
                    str << "\n";
                }
                for (const auto& desc : FeatureFlagRegistry) {
                    TABLER() {
                        TABLED() { str << desc.ConfigName; }
                        TABLED() { str << (Self->*desc.Member ? 1 : 0); }
                        TABLED() {
                            if (desc.BootOnly) {
                                str << "Boot-only (restart required)";
                            } else {
                                str << "Live (config reload)";
                            }
                        }
                    }
                }
            }
        }
    }

    // BaseSettings tab: base values before any database-level overrides —
    // node-level ICB controls, config values and feature flags.
    void OutputBaseSettingsPage(TStringStream& str) const {
        HTML(str) {
            TAG(TH3) { str << "Base settings (before database-level overrides):"; }

            OutputControlSection(str, "ICB controls: SchemeShard", {
                {"AllowConditionalEraseOperations", &Self->AllowConditionalEraseOperations},
                {"AllowServerlessStorageBilling", &Self->AllowServerlessStorageBilling},
                {"DisablePublicationsOfDropping", &Self->DisablePublicationsOfDropping},
                {"FillAllocatePQ", &Self->FillAllocatePQ},
                {"TolerateOrphanedPaths", &Self->TolerateOrphanedPaths},
                {"AllowDataColumnForIndexTable", &Self->AllowDataColumnForIndexTable},
            }, &Self->LastConfigView.GetSchemeShardControls());

            // MaxCommitRedoMB's config field lives in TabletControls, not
            // SchemeShardControls — hence a separate section with the right join
            OutputControlSection(str, "ICB controls: Tablet", {
                {"MaxCommitRedoMB", &Self->MaxCommitRedoMB},
            }, &Self->LastConfigView.GetTabletControls());

            OutputControlSection(str, "ICB controls: Split/merge", {
                {"SplitMergePartCountLimit", &Self->SplitSettingsICBControls.SplitMergePartCountLimit},
                {"FastSplitSizeThreshold", &Self->SplitSettingsICBControls.FastSplitSizeThreshold},
                {"FastSplitRowCountThreshold", &Self->SplitSettingsICBControls.FastSplitRowCountThreshold},
                {"FastSplitCpuPercentageThreshold", &Self->SplitSettingsICBControls.FastSplitCpuPercentageThreshold},
                {"SplitByLoadEnabled", &Self->SplitSettingsICBControls.SplitByLoadEnabled},
                {"SplitByLoadMaxShardsDefault", &Self->SplitSettingsICBControls.SplitByLoadMaxShardsDefault},
                {"MergeByLoadMinUptimeSec", &Self->SplitSettingsICBControls.MergeByLoadMinUptimeSec},
                {"MergeByLoadMinLowLoadDurationSec", &Self->SplitSettingsICBControls.MergeByLoadMinLowLoadDurationSec},
                {"ForceShardSplitDataSize", &Self->SplitSettingsICBControls.ForceShardSplitDataSize},
                {"DisableForceShardSplit", &Self->SplitSettingsICBControls.DisableForceShardSplit},
                {"EnableSplitMergeFairScheduling", &Self->SplitSettingsICBControls.EnableSplitMergeFairScheduling},
                {"MergeBySizeEnabled", &Self->SplitSettingsICBControls.MergeBySizeEnabled},
                {"MaxShardsToMerge", &Self->SplitSettingsICBControls.MaxShardsToMerge},
                {"SplitMergeInFlightLimit", &Self->SplitSettingsICBControls.SplitMergeInFlightLimit},
            }, &Self->LastConfigView.GetSchemeShardControls());

            OutputControlSection(str, "ICB controls: Backup/S3", {
                {"EnableAsyncReplicationExport", &Self->BackupSettings.S3Settings.EnableAsyncReplicationExport},
                {"EnableAsyncReplicationImport", &Self->BackupSettings.S3Settings.EnableAsyncReplicationImport},
                {"EnableTransferExport", &Self->BackupSettings.S3Settings.EnableTransferExport},
                {"EnableTransferImport", &Self->BackupSettings.S3Settings.EnableTransferImport},
                {"EnableExternalDataSourceExport", &Self->BackupSettings.S3Settings.EnableExternalDataSourceExport},
                {"EnableExternalDataSourceImport", &Self->BackupSettings.S3Settings.EnableExternalDataSourceImport},
                {"EnableExternalTableExport", &Self->BackupSettings.S3Settings.EnableExternalTableExport},
                {"EnableExternalTableImport", &Self->BackupSettings.S3Settings.EnableExternalTableImport},
                {"EnableSysViewPermissionsExport", &Self->BackupSettings.S3Settings.EnableSysViewPermissionsExport},
                {"EnableSysViewPermissionsImport", &Self->BackupSettings.S3Settings.EnableSysViewPermissionsImport},
            }, &Self->LastConfigView.GetS3Controls());

            OutputControlSection(str, "ICB controls: Incremental restore", {
                {"MaxIncrementalRestoreTablesInFlight", &Self->IncrementalRestoreSettings.MaxIncrementalRestoreTablesInFlight},
                {"MaxIncrementalRestoreOverallDurationSeconds", &Self->IncrementalRestoreSettings.MaxIncrementalRestoreOverallDurationSeconds},
                {"MaxIncrementalRestoreStageDurationSeconds", &Self->IncrementalRestoreSettings.MaxIncrementalRestoreStageDurationSeconds},
            }, &Self->LastConfigView.GetSchemeShardControls());

            OutputFeatureFlagsSection(str);

            TAG(TH3) { str << "Config-derived values:"; }
            str << "<p>Console config (SchemeShardConfig section) as last delivered to this "
                   "node. Set values are config-sourced: CONFIG_DATABASE for a dedicated "
                   "database (it owns its nodes, so the delivered config is its own); "
                   "serverless databases run on the shared database's nodes and see its "
                   "config, so a database-scoped redefinition is not applicable there "
                   "(marked n/a). Unset values fall back to the compiled-in defaults "
                   "(CODE).</p>";
            TABLE_SORTABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() { str << "Setting"; }
                        TABLEH() { str << "Value"; }
                        TABLEH() { str << "Source"; }
                    }
                    str << "\n";
                }
                const auto& schemeShardConfig = Self->LastConfigView.GetSchemeShardConfig();
                const auto* configDescriptor = schemeShardConfig.GetDescriptor();
                const auto* configReflection = schemeShardConfig.GetReflection();
                // the main database of the root schemeshard is never
                // serverless; on a tenant schemeshard the only subdomain is
                // serverless iff its resources come from a foreign domain
                const auto mainSubDomain = Self->SubDomains.FindPtr(Self->RootPathId());
                const bool serverless = mainSubDomain && Self->IsServerlessDomain(*mainSubDomain);
                for (int i = 0; i < configDescriptor->field_count(); ++i) {
                    const auto* field = configDescriptor->field(i);
                    if (field->is_repeated()
                        || field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
                        continue; // composite sections: skip
                    }
                    if (!configReflection->HasField(schemeShardConfig, field)) {
                        continue; // unset: compiled-in default in force
                    }
                    TString value;
                    switch (field->cpp_type()) {
                        case google::protobuf::FieldDescriptor::CPPTYPE_BOOL:
                            value = ToString(configReflection->GetBool(schemeShardConfig, field) ? 1 : 0);
                            break;
                        case google::protobuf::FieldDescriptor::CPPTYPE_STRING:
                            // never render raw strings into HTML
                            value = EncodeHtmlPcdata(configReflection->GetString(schemeShardConfig, field));
                            break;
                        case google::protobuf::FieldDescriptor::CPPTYPE_UINT64:
                            value = ToString(configReflection->GetUInt64(schemeShardConfig, field));
                            break;
                        case google::protobuf::FieldDescriptor::CPPTYPE_INT64:
                            value = ToString(configReflection->GetInt64(schemeShardConfig, field));
                            break;
                        case google::protobuf::FieldDescriptor::CPPTYPE_UINT32:
                            value = ToString(configReflection->GetUInt32(schemeShardConfig, field));
                            break;
                        case google::protobuf::FieldDescriptor::CPPTYPE_INT32:
                            value = ToString(configReflection->GetInt32(schemeShardConfig, field));
                            break;
                        default:
                            continue; // not a rendered scalar kind
                    }
                    TABLER() {
                        TABLED() { str << field->name(); }
                        TABLED() { str << value; }
                        TABLED() {
                            if (serverless) {
                                // The config belongs to the shared database's
                                // nodes; a database-scoped redefinition is not
                                // applicable.
                                str << ToString(ESplitMergeSettingSource::CONFIG) << " ("
                                    << ToString(ESplitMergeSettingSource::CONFIG_DATABASE) << ": n/a)";
                            } else {
                                str << ToString(ESplitMergeSettingSource::CONFIG_DATABASE);
                            }
                        }
                    }
                    str << "\n";
                }
            }

            TAG(TH3) { str << "Feature flags (as seen by schemeshard):"; }
            TABLE_SORTABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() { str << "Flag"; }
                        TABLEH() { str << "Value"; }
                    }
                    str << "\n";
                }
                TABLER() {
                    TABLED() { str << "EnableDatabaseLevelSettings"; }
                    TABLED() { str << AppData()->FeatureFlags.GetEnableDatabaseLevelSettings(); }
                }
                str << "\n";
            }
        }
    }

    // Split/merge editor of the main subdomain: stored overrides, base and
    // effective values with source labels, and a POST form to
    // ChangeDatabaseSettings (empty field = clear the override).
    // Reflection-driven: a new knob in TSplitMergeSettings appears without
    // per-field code.
    void OutputDatabaseSettingsEditor(
        TStringStream& str,
        const TSubDomainInfo::TPtr& subDomainInfo
    ) const {
        const TStringBuf appPath = TabletDevUiAppPath();
        const auto& stored = subDomainInfo->GetDatabaseSettings().GetSplitMergeSettings();
        const auto base = Self->BuildBaseSplitMergeSettings();
        // one fresh resolution for both value and provenance, so the row
        // never mixes the recompute-cached snapshot with live labels
        TSplitMergeSettings effective;
        const auto sources = [&] {
            std::array<TSchemeShard::TSplitMergeProvenance, SplitMergeSettingsOverridableCount> sources;
            Self->ResolveSplitMergeSettings(effective, &sources);
            return sources;
        }();

        const auto* descriptor = NKikimrDatabaseSettings::TSplitMergeSettings::descriptor();
        const auto* storedReflection = stored.GetReflection();

        // Only the types the parse side admits may be rendered: bool and
        // int64 get values, anything else renders an empty editable field
        // (the POST side rejects it). The loop below additionally skips
        // fields outside the provenance array.
        const auto formatValue = [](
            const google::protobuf::Message& message,
            const google::protobuf::FieldDescriptor* field
        ) {
            const auto* reflection = message.GetReflection();
            if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_BOOL) {
                return ToString(reflection->GetBool(message, field) ? 1 : 0);
            }
            if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_INT64) {
                return ToString(reflection->GetInt64(message, field));
            }
            return TString();
        };

        // Format a resolved plain-value struct member by proto knob order
        // (pinned by the mirror-mapping UT)
        const auto formatEffective = [&effective](int fieldIndex) {
            switch (ESplitMergeSetting(fieldIndex)) {
                case ESplitMergeSetting::SplitByLoadEnabled:
                    return ToString(effective.SplitByLoadEnabled ? 1 : 0);
                case ESplitMergeSetting::MergeBySizeEnabled:
                    return ToString(effective.MergeBySizeEnabled ? 1 : 0);
                case ESplitMergeSetting::MergeByLoadMinUptimeSec:
                    return ToString(effective.MergeByLoadMinUptimeSec);
                case ESplitMergeSetting::MergeByLoadMinLowLoadDurationSec:
                    return ToString(effective.MergeByLoadMinLowLoadDurationSec);
                case ESplitMergeSetting::MaxShardsToMerge:
                    return ToString(effective.MaxShardsToMerge);
            }
            return TString();
        };

        HTML(str) {
            TAG(TH4) { str << "Split/merge settings:"; }
            if (!AppData()->FeatureFlags.GetEnableDatabaseLevelSettings()
                && subDomainInfo->GetDatabaseSettings().HasSplitMergeSettings()) {
                str << "<p class='text-warning'>The EnableDatabaseLevelSettings feature flag is off:"
                       " stored overrides are kept but not applied — effective values come from"
                       " the node-level settings.</p>";
            }
            if (Self->IsServerlessDomain(subDomainInfo)) {
                str << "<p class='text-muted'>This is a serverless database: it is served by the "
                       "shared database's nodes, so a config redefinition is not applicable "
                       "here (CONFIG_DATABASE: n/a).</p>";
            }
            str << "<p class='text-muted'>An empty field clears the override (inherit); fields "
                   "not included in the request are left unchanged. An override equal to the "
                   "base value changes nothing (clearing it is cosmetic). The node-level kill "
                   "switches force the gates off but do not clamp the hysteresis timers.</p>";
            // Duplicate the dispatch params into the query string in addition
            // to the form-urlencoded body: the action dispatch and the admin
            // gate read the query parameters only (see
            // ydb/core/tablet/tablet_monitoring_proxy.cpp), the body carries
            // the knob values.
            const TString actionUrl = TStringBuilder() << appPath
                << "?" << TCgi::TabletID.AsCgiParam(Self->TabletID())
                << "&" << TCgi::Page.AsCgiParam(TCgi::TPages::DatabaseSettings)
                << "&" << TCgi::Action.AsCgiParam(TCgi::TActions::ChangeDatabaseSettings);
            str << "<form method='POST' action='" << actionUrl << "'>"
                << TCgi::TabletID.AsHiddenInput(Self->TabletID())
                << TCgi::Page.AsHiddenInput(TCgi::TPages::DatabaseSettings)
                << TCgi::Action.AsHiddenInput(TCgi::TActions::ChangeDatabaseSettings);
            TABLE_SORTABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() { str << "Field"; }
                        TABLEH() { str << "Stored value (empty = inherit)"; }
                        TABLEH() { str << "Base value"; }
                        TABLEH() { str << "Base source"; }
                        TABLEH() { str << "Effective value"; }
                        TABLEH() { str << "Effective source"; }
                    }
                }
                for (int i = 0; i < descriptor->field_count(); ++i) {
                    const auto* field = descriptor->field(i);
                    // Knob order mirrors ESplitMergeSetting; a field outside the
                    // mapping (pinned by the mirror-mapping UT) is skipped rather
                    // than mislabeled.
                    if (field->number() < 1 || size_t(field->number() - 1) >= sources.size()) {
                        Y_DEBUG_ABORT_UNLESS(
                            false,
                            "TSplitMergeSettings field %d is outside the provenance array",
                            field->number()
                        );
                        continue;
                    }
                    const auto& provenance = sources[size_t(field->number() - 1)];
                    const bool hasStored = storedReflection->HasField(stored, field);
                    const auto storedValue = hasStored
                        ? formatValue(stored, field)
                        : TString();
                    TABLER() {
                        TABLED() { str << field->name(); }
                        TABLED() { str << "<input type='text' name='" << field->name() << "' value='" << storedValue << "'/>"; }
                        TABLED() { str << formatValue(base, field); }
                        TABLED() { str << ToString(provenance.Base); }
                        TABLED() { str << formatEffective(field->number() - 1); }
                        TABLED() { str << ToString(provenance.Effective); }
                    }
                }
                str << "\n";
            }
            str << SubmitButton("Change") << "</form>";
        }
    }

    // DatabaseSettings tab: effective settings of the main subdomain.
    void OutputDatabaseSettingsPage(TStringStream& str) const {
        HTML(str) {
            TAG(TH3) { str << "Database settings (effective values driving the runtime):"; }
            str << "<p>Effective settings of the database served by this schemeshard: "
                   "database-level overrides take precedence; unset fields inherit the base values "
                   "(see the Base settings tab).</p>";

            auto subDomainInfo = Self->SubDomains.FindPtr(Self->RootPathId());
            if (!subDomainInfo) {
                str << "<p>Main subdomain not found</p>";
                return;
            }

            OutputDatabaseSettingsEditor(str, *subDomainInfo);
        }
    }

    // SubDomainsSettings tab: subdomains served directly by this schemeshard.
    // Extsubdomains are not listed (owned by their own schemeshard); pure
    // subdomains have no split/merge settings of their own.
    void OutputSubDomainsSettingsPage(TStringStream& str) const {
        HTML(str) {
            TAG(TH3) { str << "Subdomains settings:"; }

            TABLE_SORTABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() { str << "Subdomain"; }
                        TABLEH() { str << "PathId"; }
                    }
                }
                for (const auto& [pathId, subDomainInfo] : Self->SubDomains) {
                    if (pathId == Self->RootPathId()) {
                        continue; // the main subdomain has its own DatabaseSettings tab
                    }
                    if (subDomainInfo->GetTenantSchemeShardID()) {
                        continue; // served by its own schemeshard, not this one
                    }
                    const auto pathIt = Self->PathsById.find(pathId);
                    const TString pathString = (pathIt != Self->PathsById.end())
                        ? TPath::Init(pathId, Self).PathString()
                        : TStringBuilder() << pathId;
                    TABLER() {
                        TABLED() { str << EncodeHtmlPcdata(pathString); }
                        TABLED() { str << pathId; }
                    }
                }
                str << "\n";
            }
        }
    }

    void OutputMainPage(TStringStream& str) const {
        HTML(str) {
            TAG(TH3) {str << "SchemeShard main page:";}

            {
                const TStringBuf appPath = TabletDevUiAppPath();
                str << "<legend>";
                str << "<a href='" << appPath << "?"
                    << TCgi::TabletID.AsCgiParam(Self->TabletID())
                    << "&" << TCgi::Page.AsCgiParam(TCgi::TPages::AdminPage)
                    << "'> Administration settings </a>";
                str << "</legend>";
            }

            {
                const TStringBuf appPath = TabletDevUiAppPath();
                str << "<legend>";
                str << "<a href='" << appPath << "?"
                    << TCgi::TabletID.AsCgiParam(Self->TabletID())
                    << "&" << TCgi::Page.AsCgiParam(TCgi::TPages::DatabaseSettings)
                    << "'> Settings </a>";
                str << "</legend>";
            }

            {
                str << "<form method=\"GET\" id=\"tblMonSSFrm\" name=\"tblMonSSFrm\" class=\"form-group\">" << Endl;
                str << "<legend> Hierarchy of SS items: </legend>";
                str << TCgi::TabletID.AsHiddenInput(Self->TabletID());
                str << TCgi::Page.AsHiddenInput(TCgi::TPages::PathInfo);
                str << TCgi::OwnerPathId.AsHiddenInput(Self->TabletID());
                str << TCgi::LocalPathId.AsHiddenInput("1");
                str << "<div style=\"display: flex; align-items: center;\">";
                str << SubmitButton("Watch");
                str << "</div>";
                str << "</form>" << Endl;
            }

            {
                str << "<form method=\"GET\" id=\"tblMonSSFrm\" name=\"tblMonSSFrm\" class=\"form-group\">" << Endl;
                str << "<legend> Path info by Path Id: </legend>" << Endl;
                str << TCgi::TabletID.AsHiddenInput(Self->TabletID());
                str << TCgi::Page.AsHiddenInput(TCgi::TPages::PathInfo);
                str << "<div style=\"display: flex; align-items: center;\">";
                str << TCgi::OwnerPathId.AsInput(Self->TabletID());
                str << TCgi::LocalPathId.AsInput();
                str << SubmitButton("Watch");
                str << "</div>";
                str << "</form>" << Endl;
            }

            {
                str << "<form method=\"GET\" id=\"tblMonSSFrm\" name=\"tblMonSSFrm\" class=\"form-group\">" << Endl;
                str << "<legend> Shard info by ID: </legend>";
                str << TCgi::TabletID.AsHiddenInput(Self->TabletID());
                str << TCgi::Page.AsHiddenInput(TCgi::TPages::ShardInfoByTabletId);
                str << "<div style=\"display: flex; align-items: center;\">";
                str << TCgi::ShardID.AsInput();
                str << SubmitButton("Watch");
                str << "</div>";
                str << "</form>" << Endl;
            }
            {
                str << "<form method=\"GET\" id=\"tblMonSSFrm\" name=\"tblMonSSFrm\" class=\"form-group\">" << Endl;
                str << "<legend> Shard info by Idx: </legend>";
                str << TCgi::TabletID.AsHiddenInput(Self->TabletID());
                str << TCgi::Page.AsHiddenInput(TCgi::TPages::ShardInfoByShardIdx);
                str << "<div style=\"display: flex; align-items: center;\">";
                str << TCgi::OwnerShardIdx.AsInput(Self->TabletID());
                str << TCgi::LocalShardIdx.AsInput();
                str << SubmitButton("Watch");
                str << "</div>";
                str << "</form>" << Endl;
            }

            {
                str << "<form method=\"GET\" id=\"tblMonSSFrm\" name=\"tblMonSSFrm\" class=\"form-group\">" << Endl;
                str << "<fieldset>";
                str << "<legend>TxInFly info by OperationId: </legend>";
                str << TCgi::TabletID.AsHiddenInput(Self->TabletID());
                str << TCgi::Page.AsHiddenInput(TCgi::TPages::TransactionInfo);
                str << "<div style=\"display: flex; align-items: center;\">";
                str << TCgi::TxId.AsInput();
                str << TCgi::PartId.AsInput();
                str << SubmitButton("Watch");
                str << "</div>";
                str << "</fieldset>";
                str << "</form>" << Endl;
            }

            {
                str << "<legend>";
                TAG(TH3) {str << "Transactions in flight:"; }
                str << "</legend>";
                TableTxInfly(str);
            }

            {
                str << "<legend>";
                TAG(TH3) {str << "Active Build Indexes in flight:"; }
                str << "</legend>";
                BuildIndexesInfly(str, /*forActive=*/ true);
            }

            {
                str << "<legend>";
                TAG(TH3) {str << "Finished Build Indexes:"; }
                str << "</legend>";
                BuildIndexesInfly(str, /*forActive=*/ false);
            }
        }
    }

    void BuildIndexesInfly(TStringStream& str, bool forActive) const {
        HTML(str) {
            TABLE_SORTABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() {str << "Id";}
                        TABLEH() {str << "State";}
                    }
                    str << "\n";
                }

                for (const auto& item : Self->IndexBuilds) {
                    TIndexBuildId buildIndexId = item.first;
                    const auto& info = *item.second;

                    bool print = false;
                    if (forActive) {
                        print = !info.IsFinished();
                    } else {
                        print = info.IsFinished();
                    }

                    if (print) {
                        TABLER() {
                            TABLED() {
                                str << "<a href='app?" << TCgi::Page.AsCgiParam(TCgi::TPages::BuildIndexInfo)
                                    << "&" << TCgi::TabletID.AsCgiParam(Self->TabletID())
                                    << "&" << TCgi::BuildIndexId.AsCgiParam(ui64(buildIndexId))
                                    << "'>" << buildIndexId << "</a>"; }
                            TABLED() { str << info.State; }
                        }
                        str << "\n";
                    }
                }
            }
        }
    }

    void BuildIndexInfoPage(TIndexBuildId buildIndexId, TStringStream& str) const {
        HTML(str) {
            TAG(TH3) {str << "Build index id " << buildIndexId;}

            const auto* indexInfoPtr = Self->IndexBuilds.FindPtr(buildIndexId);
            if (!indexInfoPtr) {
                PRE() {
                    str << "Unknown Tx\n";
                }
                return;
            }
            const auto& info = *indexInfoPtr->get();
            TAG(TH4) {str << "Fields";}
            PRE () {
                str << "BuildInfoId: " << info.Id << Endl
                    << "Uid: " << info.Uid << Endl

                    << "CancelRequested: " << (info.CancelRequested ? "YES" : "NO") << Endl

                    << "State: " << info.State << Endl
                    << "SubState: " << info.SubState << Endl
                    << "KMeans: " << info.KMeans.DebugString() << Endl
                    << "Sample: " << info.Sample.DebugString() << Endl
                    << "IsBroken: " << (info.IsBroken ? "YES" : "NO") << Endl
                    << "Issue: " << info.GetIssue() << Endl

                    << "Shards.size: " << info.Shards.size() << Endl
                    << "ToUploadShards.size: " << info.ToUploadShards.size() << Endl
                    << "DoneShards.size: " << info.DoneShards.size() << Endl
                    << "InProgressShards.size: " << info.InProgressShards.size() << Endl

                    << "DomainPathId: " << LinkToPathInfo(info.DomainPathId) << Endl
                    << "DomainPath: " << TPath::Init(info.DomainPathId, Self).PathString() << Endl

                    << "TablePathId: " << LinkToPathInfo(info.TablePathId) << Endl
                    << "TablePath: " << TPath::Init(info.TablePathId, Self).PathString() << Endl

                    << "IndexType: " <<  NKikimrSchemeOp::EIndexType_Name(info.IndexType) << Endl

                    << "IndexName: " << info.IndexName << Endl;

                for (const auto& column: info.IndexColumns) {
                    str << "IndexColumns: " << column << Endl;
                }

                str << "Subscribers.size: " << info.Subscribers.size() << Endl

                    << "AlterMainTableTxId: " << info.AlterMainTableTxId << Endl
                    << "AlterMainTableTxStatus: " << NKikimrScheme::EStatus_Name(info.AlterMainTableTxStatus) << Endl
                    << "AlterMainTableTxDone: " << (info.AlterMainTableTxDone ? "DONE": "not done") << Endl

                    << "LockTxId: " << info.LockTxId << Endl
                    << "LockTxStatus: " << NKikimrScheme::EStatus_Name(info.LockTxStatus) << Endl
                    << "LockTxDone: " << (info.LockTxDone ? "DONE" : "not done") << Endl

                    << "InitiateTxId: " << info.InitiateTxId << Endl
                    << "InitiateTxStatus: " << NKikimrScheme::EStatus_Name(info.InitiateTxStatus) << Endl
                    << "InitiateTxDone: " << (info.InitiateTxDone ? "DONE" : "not done") << Endl

                    << "ApplyTxId: " << info.ApplyTxId << Endl
                    << "ApplyTxStatus: " << NKikimrScheme::EStatus_Name(info.ApplyTxStatus) << Endl
                    << "ApplyTxDone: " << (info.ApplyTxDone ? "DONE" : "not done") << Endl

                    << "UnlockTxId: " << info.UnlockTxId << Endl
                    << "UnlockTxStatus: " << NKikimrScheme::EStatus_Name(info.UnlockTxStatus) << Endl
                    << "UnlockTxDone: " << (info.UnlockTxDone ? "DONE" : "not done") << Endl

                    << "DropColumnsTxId: " << info.DropColumnsTxId << Endl
                    << "DropColumnsTxStatus: " << NKikimrScheme::EStatus_Name(info.DropColumnsTxStatus) << Endl
                    << "DropColumnsTxDone: " << (info.DropColumnsTxDone ? "DONE" : "not done") << Endl

                    << "SnapshotStep: " << info.SnapshotStep << Endl
                    << "SnapshotTxId: " << info.SnapshotTxId << Endl;

                TString requestUnitsExplain;
                ui64 requestUnits = TRUCalculator::Calculate(info.Processed, requestUnitsExplain);
                str << "Processed: " << info.Processed.ShortDebugString() << Endl
                    << "Request Units: " << requestUnits << " (" << requestUnitsExplain << ")" << Endl
                    << "Billed: " << info.Billed.ShortDebugString() << Endl;
            }

            auto getKeyTypes = [&](TPathId pathId) {
                TVector<NScheme::TTypeInfo> keyTypes;

                auto tableInfo = Self->Tables.FindPtr(pathId);
                if (!tableInfo) {
                    return keyTypes;
                }

                for (ui32 keyPos: tableInfo->Get()->KeyColumnIds) {
                    keyTypes.push_back(tableInfo->Get()->Columns.at(keyPos).PType);
                }

                return keyTypes;
            };

            {
                TAG(TH3) {str << "Shards : " << info.Shards.size() << "\n";}
                TABLE_SORTABLE_CLASS("table") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() {str << "ShardIdx";}
                            TABLEH() {str << "DatashardId";}
                            TABLEH() {str << "Range";}
                            TABLEH() {str << "LastKeyAck";}
                            TABLEH() {str << "Status";}
                            TABLEH() {str << "UploadStatus";}
                            TABLEH() {str << "DebugMessage";}
                            TABLEH() {str << "SeqNo";}
                            TABLEH() {str << "Processed";}
                        }
                    }
                    for (auto item : info.Shards) {
                        TShardIdx idx = item.first;
                        const TIndexBuildShardStatus& status = item.second;
                        TABLER() {
                            TABLED() {
                                str << idx;
                            }
                            TABLED() {
                                if (Self->ShardInfos.contains(idx)) {
                                    str << Self->ShardInfos.at(idx).TabletID;
                                } else {
                                    str << "deleted shard";
                                }
                            }
                            TABLED() {
                                if (Self->ShardInfos.contains(idx)) {
                                    if (auto keyTypes = getKeyTypes(Self->ShardInfos.at(idx).PathId)) {
                                        str << DebugPrintRange(keyTypes, status.Range.ToTableRange(), *AppData()->TypeRegistry);
                                    } else {
                                        str << "deleted table";
                                    }
                                } else {
                                    str << "deleted shard";
                                }
                            }
                            TABLED() {
                                if (Self->ShardInfos.contains(idx)) {
                                    if (auto keyTypes = getKeyTypes(Self->ShardInfos.at(idx).PathId)) {
                                        TSerializedCellVec vec;
                                        vec.Parse(status.LastKeyAck);
                                        str << DebugPrintPoint(keyTypes, vec.GetCells(), *AppData()->TypeRegistry);
                                    } else {
                                        str << "deleted table";
                                    }
                                } else {
                                    str << "deleted shard";
                                }
                            }
                            TABLED() {
                                str << NKikimrIndexBuilder::EBuildStatus_Name(status.Status);
                            }
                            TABLED() {
                                str << Ydb::StatusIds::StatusCode_Name(status.UploadStatus);
                            }
                            TABLED() {
                                str << status.DebugMessage;
                            }
                            TABLED() {
                                str << Self->Generation() << ":" << status.SeqNoRound;
                            }
                            TABLED() {
                                str << status.Processed.ShortDebugString();
                            }
                        }
                        str << "\n";
                    }
                }
            }
        }
    }

    void TableTxInfly(TStringStream& str) const {
        HTML(str) {
            TABLE_SORTABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() {str << "OpId";}
                        TABLEH() {str << "Type";}
                        TABLEH() {str << "State";}
                        TABLEH() {str << "Shards in progress";}
                    }
                    str << "\n";
                }

                for (const auto& tx : Self->TxInFlight) {
                    TOperationId opId = tx.first;
                    const TTxState& txState = tx.second;
                    TABLER() {
                        TABLED() { str << "<a href='app?" << TCgi::Page.AsCgiParam(TCgi::TPages::TransactionInfo)
                                                          << "&" << TCgi::TabletID.AsCgiParam(Self->TabletID())
                                                          << "&" << TCgi::TxId.AsCgiParam(opId.GetTxId())
                                                          << "&" << TCgi::PartId.AsCgiParam(opId.GetSubTxId())
                                            << "'>" << opId << "</a>"; }
                        TABLED() { str << TTxState::TypeName(txState.TxType); }
                        TABLED() { str << TTxState::StateName(txState.State); }
                        TABLED() { str << txState.ShardsInProgress.size(); }
                    }
                    str << "\n";
                }
            }
        }
    }

    void OutputTxListPage(TStringStream& str) const {
        HTML(str) {
            TAG(TH3) {str << "Transactions in flight:";}

            TableTxInfly(str);
        }
    }

    void OutputTxInfoPage(TOperationId operationId, TStringStream& str) const {
        HTML(str) {
            TAG(TH3) {str << "Operation " << operationId;}

            auto txInfo = Self->FindTx(operationId);
            if (!txInfo) {
                PRE() {
                    str << "Unknown Tx\n";
                }
            } else {
                const TTxState& txState = *txInfo;

                OutputOperationPartInfo(operationId, str);

                TAG(TH3) {str << "Shards in progress : " << txState.ShardsInProgress.size();}
                TABLE_SORTABLE_CLASS("table") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() {str << "OwnerShardIdx";}
                            TABLEH() {str << "LocalShardIdx";}
                            TABLEH() {str << "TabletId";}
                        }
                    }
                    for (auto shardIdx : txState.ShardsInProgress) {
                        TABLER() {
                            TABLED() {
                                str << "<a href='../tablets/app?" << TCgi::TabletID.AsCgiParam(Self->TabletID())
                                    << "&" << TCgi::Page.AsCgiParam(TCgi::TPages::ShardInfoByShardIdx)
                                    << "&" << TCgi::OwnerShardIdx.AsCgiParam(shardIdx.GetOwnerId())
                                    << "&" << TCgi::LocalShardIdx.AsCgiParam(shardIdx.GetLocalId())
                                    << "'>" << shardIdx <<"</a>";
                            }
                            TABLED() {
                                if (Self->ShardInfos.contains(shardIdx)) {
                                    TTabletId tabletId = Self->ShardInfos.FindPtr(shardIdx)->TabletID;
                                    str << "<a href='../tablets?"
                                        << TCgi::TabletID.AsCgiParam(tabletId)
                                        << "'>" << tabletId <<"</a>";
                                } else {
                                    str << "UNKNOWN_TABLET!";
                                }
                            }
                        }
                        str << "\n";
                    }
                }
            }
        }
    }

    void OutputShardInfo(TShardIdx shardIdx, TStringStream& str) const {
        HTML(str) {
            if (!Self->ShardInfos.contains(shardIdx)) {
                TAG(TH4) {
                    str << "No shard item for shard " << shardIdx << "</a>";
                }
                return;
            }

            const TShardInfo& shard = Self->ShardInfos.at(shardIdx);

            TAG(TH4) {str << "Shard idx " << shardIdx << "</a>";}
            PRE () {
                str << "TabletID: " << shard.TabletID<< Endl
                    << "CurrentTxId: " << shard.CurrentTxId << Endl
                    << "PathId: " << LinkToPathInfo(shard.PathId) << Endl
                    << "TabletType: " << TTabletTypes::TypeToStr(shard.TabletType) << Endl;
            }

            TAG(TH4) {str << "BindedChannels for shard idx " << shardIdx << "</a>";}
            TABLE_SORTABLE_CLASS("BindedChannels") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() {str << "ChannelId";}
                        TABLEH() {str << "PoolName";}
                    }
                }
                ui32 channelId = 0;
                for (auto& bind: shard.BindedChannels) {
                    TABLER() {
                        TABLED() { str << channelId; }
                        TABLED() { str << bind.GetStoragePoolName(); }
                    }
                    ++channelId;
                }
            }

            ActionMoveToStoragePool(shard, str);
        }
    }

    void ActionMoveToStoragePool(const TShardInfo& shard, TStringStream& str) const {
        if (shard.TabletID == InvalidTabletId) {
            return;
        }
        // A shard with no channel bindings can't be rebound to a new pool. On a tenant
        // schemeshard this is expected for the tenant's system tablets: their storage pool
        // bindings are kept only on the root schemeshard, so point the operator there. On
        // the root schemeshard itself empty bindings are anomalous, so say so plainly
        // rather than blaming a tenant that isn't involved.
        if (shard.BindedChannels.empty()) {
            if (Self->IsDomainSchemeShard) {
                str << R"(
                    <div class='container col-md-12'>
                        <p>This is the <b>root schemeshard</b>, and this shard has no channel bindings
                        recorded &mdash; that is unexpected. The tablet cannot be moved to another storage
                        pool without bindings; investigate the shard's state before moving it.</p>
                    </div>
                )";
                return;
            }
            const TStringBuf appPath = TabletDevUiAppPath();
            const TString rootShardUrl = TStringBuilder() << appPath
                << "?" << TCgi::TabletID.AsCgiParam(ui64(Self->ParentDomainId.OwnerId))
                << "&" << TCgi::Page.AsCgiParam(TCgi::TPages::ShardInfoByTabletId)
                << "&" << TCgi::ShardID.AsCgiParam(ui64(shard.TabletID))
            ;
            str << std::format(R"(
                <div class='container col-md-12'>
                    <p>This is a <b>tenant schemeshard</b>, and this shard has no channel bindings here:
                    it is a tenant system tablet whose storage pool bindings are kept only on the root
                    schemeshard. Move it to another storage pool from the
                    <a href='{0}'>shard-info page on the root schemeshard</a>.</p>
                </div>
            )",
                /* {0} */ rootShardUrl
            );
            return;
        }
        const TPathId subdomainPathId = Self->ResolvePathIdForDomain(shard.PathId);
        auto itSubDomain = Self->SubDomains.find(subdomainPathId);
        if (itSubDomain == Self->SubDomains.end()) {
            return;
        }
        const auto& pools = itSubDomain->second->EffectiveStoragePools();
        if (pools.empty()) {
            return;
        }

        TStringBuilder options;
        for (const auto& pool : pools) {
            // Pool name/kind are not user-controlled, but escape them anyway as basic HTML hygiene
            // so values with special characters render literally.
            const TString name = EncodeHtmlPcdata(pool.GetName());
            const TString kind = EncodeHtmlPcdata(pool.GetKind());
            options << std::format("<option value='{0}'>{0} ({1})</option>", name, kind);
        }

        // Duplicate params in query string in addition to form-urlencoded body
        // to give user clear knowledge what parameters were.
        // Params in the body are the actually used ones, query parameters will be ignored
        // (see ydb/core/tablet/tablet_monitoring_proxy.cpp, TTabletMonitoringProxyActor::Handle(NMon::TEvHttpInfo::TPtr))
        const TStringBuf appPath = TabletDevUiAppPath();
        const TString actionUrl = TStringBuilder() << appPath << "?" << TCgi::TabletID.AsCgiParam(Self->TabletID())
            << "&" << TCgi::Action.AsCgiParam(TCgi::TActions::MoveToStoragePool)
            << "&" << TCgi::ShardID.AsCgiParam(shard.TabletID)
        ;

        str << std::format(R"(
                <div class='container col-md-12'>
                    <form method='POST' class='form-horizontal col-md-12' action='{0}'>
                        <input type='hidden' id='TabletID' name='{1}' value='{2}' />
                        <input type='hidden' id='Action' name='{3}' value='{4}' />
                        <input type='hidden' id='ShardID' name='{5}' value='{6}' />
                        <div class='form-group col-md-12'>
                            <label for='{7}'>Target storage pool:</label>
                            <select id='{7}' name='{7}'>{8}</select>
                            <input class='btn btn-primary btn-lg' type='submit' value='Move tablet to storage pool' />
                        </div>
                        <div class='form-group col-md-12'>
                            <label><input type='checkbox' name='{9}' value='1' /> Move even if already on this pool (re-notify Hive)</label>
                        </div>
                    </form>
                </div>
            )",
            /* {0} */ actionUrl,
            /* {1} */ TCgi::TabletID.Name,
            /* {2} */ Self->TabletID(),
            /* {3} */ TCgi::Action.Name,
            /* {4} */ TCgi::TActions::MoveToStoragePool,
            /* {5} */ TCgi::ShardID.Name,
            /* {6} */ ui64(shard.TabletID),
            /* {7} */ TCgi::StoragePool.Name,
            /* {8} */ TString(options),
            /* {9} */ TCgi::ConfirmSamePool.Name
        );
    }

    TString LinkToPathInfo(TPathId pathId) const {
        return TStringBuilder()
            << "<a href='../tablets/app?" << TCgi::TabletID.AsCgiParam(Self->TabletID())
            << "&" << TCgi::Page.AsCgiParam(TCgi::TPages::PathInfo)
            << "&" << TCgi::OwnerPathId.AsCgiParam(pathId.OwnerId)
            << "&" << TCgi::LocalPathId.AsCgiParam(pathId.LocalPathId)
            << "'>" << pathId <<"</a>";
    }

    TString LinkToShardInfo(TShardIdx shardIdx) const {
        return TStringBuilder()
            << "<a href='../tablets/app?" << TCgi::TabletID.AsCgiParam(Self->TabletID())
            << "&" << TCgi::Page.AsCgiParam(TCgi::TPages::ShardInfoByShardIdx)
            << "&" << TCgi::OwnerShardIdx.AsCgiParam(shardIdx.GetOwnerId())
            << "&" << TCgi::LocalShardIdx.AsCgiParam(shardIdx.GetLocalId())
             << "'>" << shardIdx <<"</a>";
    }

    TString LinkToTablet(TShardIdx shardIdx) const {
        if (Self->ShardInfos.contains(shardIdx)) {
            TTabletId tabletId = Self->ShardInfos.FindPtr(shardIdx)->TabletID;
            return TStringBuilder()
                << "<a href='../tablets?"
                << TCgi::TabletID.AsCgiParam(tabletId)
                << "'>" << tabletId <<"</a>";
        } else {
            return TStringBuilder()
                    << "UNKNOWN_TABLET!";
        }
    }

    void OutputPathInfo(TPathId pathId, TStringStream& str) const {
        HTML(str) {
            if (!Self->PathsById.contains(pathId)) {
                TAG(TH4) {
                    str << "No path item for shard " << pathId << "</a>";
                }
                return;
            }

            auto& path = Self->PathsById.at(pathId);

            auto localACL = TSecurityObject(path->Owner, path->ACL, path->IsContainer());
            auto effectiveACL = TSecurityObject(path->Owner, path->CachedEffectiveACL.GetForSelf(), path->IsContainer());

            TAG(TH3) {str << "Path info " << pathId;}
            PRE () {
                str << "Path: " << Self->PathToString(path) << Endl
                    << "PathId: " << pathId << Endl
                    << "Parent Path Id: " << LinkToPathInfo(path->ParentPathId) << Endl
                    << "Name: " << path->Name << Endl
                    << "Owner: " << path->Owner << Endl
                    << "ACL: " << localACL.ToString() << Endl
                    << "ACLVersion: " << path->ACLVersion << Endl
                    << "EffectiveACL: " << effectiveACL.ToString() << Endl
                    << "Path Type: " << NKikimrSchemeOp::EPathType_Name(path->PathType) << Endl
                    << "Path State: " << NKikimrSchemeOp::EPathState_Name(path->PathState) << Endl
                    << "Created step: " << path->StepCreated << Endl
                    << "Dropped step: " << path->StepDropped << Endl
                    << "Created tx: " << path->CreateTxId << Endl
                    << "Dropped tx: " << path->DropTxId << Endl
                    << "Last tx: " << path->LastTxId << Endl
                    << "Has PreSerializedChildrenListing: " << !path->PreSerializedChildrenListing.empty() << Endl
                    << "Children count: " << path->GetChildren().size() << Endl
                    << "Alive children count: " << path->GetAliveChildren() << Endl
                    << "Dir alter version: " << path->DirAlterVersion << Endl
                    << "User attrs alter version  " << path->UserAttrs->AlterVersion << Endl
                    << "User attrs count          " << path->UserAttrs->Attrs.size() << Endl
                    << "DbRefCount count          " << path->DbRefCount << Endl
                    << "Shards inside count       " << path->GetShardsInside() << Endl;
            }

            if (path->UserAttrs->Attrs) {
                TAG(TH4) {str << "UserAttrs : " << path->UserAttrs->Attrs.size();}
                TABLE_SORTABLE_CLASS("UserAttrs") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() {str << "Name";}
                            TABLEH() {str << "Value";}
                        }
                    }
                    for (auto& item: path->UserAttrs->Attrs) {
                        TABLER() {
                            TABLED() { str << item.first; }
                            TABLED() { str << item.second; }
                        }
                    }
                }
            }

            if (path->GetChildren().size()) {
                TAG(TH4) {str << "Childrens : " << path->GetChildren().size();}
                TABLE_SORTABLE_CLASS("UserAttrs") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() {str << "Name";}
                            TABLEH() {str << "PathId";}
                            TABLEH() {str << "IsAlive";}
                        }
                    }
                    for (auto& item: path->GetChildren()) {
                        auto& child = Self->PathsById.at(item.second);

                        TABLER() {
                            TABLED() { str << item.first; }
                            TABLED() {
                                str << LinkToPathInfo(item.second);
                            }
                            TABLED() {
                                str << (child->Dropped() ? "Deleted" : "Alive");
                            }
                        }
                    }
                }
            }

            const auto& shards = Self->CollectAllShards({pathId});

            if (!shards.empty()) {
                TAG(TH4) {str << "Shards inside : " << shards.size();}
                TABLE_SORTABLE_CLASS("ShardForPath") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() {str << "ShardIdx";}
                            TABLEH() {str << "TableId";}
                            TABLEH() {str << "IsActive";}
                        }
                    }

                    TPath path_ = TPath::Init(pathId, Self);

                    for (const auto& shardIdx: shards) {
                        TABLER() {
                            TABLED() {
                                str << LinkToShardInfo(shardIdx);
                            }
                            TABLED() {
                                str << LinkToTablet(shardIdx);
                            }
                            TABLED() {
                                if (path->Dropped() || !path->IsTable() || !Self->Tables.contains(pathId)) {
                                    str << "path is dropped or is not a table";
                                } else {
                                    const TTableInfo::TPtr table = Self->Tables.at(pathId);
                                    str << (table->GetPartitionStore().contains(shardIdx) ? "Active" : "Inactive");
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    void OutputOperationPartInfo(TOperationId opId, TStringStream& str) const {
        HTML(str) {
            if (!Self->Operations.contains(opId.GetTxId())) {
                TAG(TH4) {
                    str << "No operations for tx id " << opId;
                }
                return;
            }

            TOperation::TPtr operation = Self->Operations.at(opId.GetTxId());

            if (ui64(opId.GetSubTxId()) >= operation->Parts.size()) {
                TAG(TH4) {
                    str << "No suboperations for operation " << opId;
                }
                return;
            }

            if (!Self->TxInFlight.contains(opId)) {
                TAG(TH4) {
                    str << "No txState for operation " << opId;
                }
                return;
            }

            const TTxState& txState = Self->TxInFlight.at(opId);

            TAG(TH4) {str << "Suboperation " << opId << " TxState info";}
            PRE () {
                str << "StartTime: " << txState.StartTime << " (" << (::Now() - txState.StartTime) << " ago)" << Endl
                    << Endl
                    << "TxType: " << TTxState::TypeName(txState.TxType) << Endl
                    << "TargetPathId: " << LinkToPathInfo(txState.TargetPathId) << Endl
                    << "SourcePathId: " << LinkToPathInfo(txState.SourcePathId) << Endl
                    << "State: " << TTxState::StateName(txState.State) << Endl
                    << "MinStep: " << txState.MinStep << Endl
                    << "PlanStep: " << txState.PlanStep << Endl
                    << "NeedUpdateObject: " << txState.NeedUpdateObject << Endl
                    << "NeedSyncHive: " << txState.NeedSyncHive << Endl
                    << Endl
                    << "Progress:" << Endl
                    << "- ReadyForNotifications: " << txState.ReadyForNotifications << Endl
                    << "- TxShardsListFinalized: " << txState.TxShardsListFinalized << Endl
                    << "- SchemeOpSeqNo: " << txState.SchemeOpSeqNo.Generation << ":" << txState.SchemeOpSeqNo.Round << Endl
                    << "- Shards count: " << txState.Shards.size() << Endl
                    << "- Shards in progress count: " << txState.ShardsInProgress.size() << Endl
                    << "- SchemeChangeNotificationReceived count: " << txState.SchemeChangeNotificationReceived.size() << Endl
                    << Endl
                    << "Dependency:" << Endl
                    << "- Transactions we-waiting-for count: " << operation->WaitOperations.size() << Endl
                    << "- Transactions waiting-for-us count: " << operation->DependentOperations.size() << Endl
                    << Endl
                    << "Split/Merge:" << Endl
                    << "- SplitDescription: " << (txState.SplitDescription ? txState.SplitDescription->ShortDebugString() : "") << Endl
                    << Endl
                    << "CDC:" << Endl
                    << "- CdcPathId: " << LinkToPathInfo(txState.CdcPathId) << Endl
                    << "- TargetPathTargetState: " << txState.TargetPathTargetState << Endl
                    << Endl
                    << "Backup/Restore:" << Endl
                    << "- Cancel: " << txState.Cancel << Endl
                    << "- DataTotalSize: " << txState.DataTotalSize << Endl
                    << "- ShardStatuses count: " << txState.ShardStatuses.size() << Endl
                ;
            }

            if (!operation->WaitOperations.empty()) {
                TAG(TH4) {str << "Transactions we waiting for : " << operation->WaitOperations.size();}
                TABLE_SORTABLE_CLASS("WaitTxId") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() {str << "TxId";}
                        }
                    }
                    for (auto& txId: operation->WaitOperations) {
                        TABLER() {
                            TABLED() { str << txId; }
                        }
                    }
                }
            }

            if (!operation->DependentOperations.empty()) {
                TAG(TH4) {str << "Transactions waiting for us : " << operation->DependentOperations.size();}
                TABLE_SORTABLE_CLASS("DependentTxId") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() {str << "TxId";}
                        }
                    }
                    for (auto& txId: operation->DependentOperations) {
                        TABLER() {
                            TABLED() { str << txId; }
                        }
                    }
                }
            }

            if (!txState.Shards.empty()) {
                TAG(TH4) {str << "Shards : " << txState.Shards.size();}
                TABLE_SORTABLE_CLASS("Shards") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() {str << "ShardId";}
                            TABLEH() {str << "TabletType";}
                            TABLEH() {str << "Operation";}
                            TABLEH() {str << "RangeEnd";}
                        }
                    }
                    ui32 maxItems = 100;
                    for (auto& item: txState.Shards) {
                        if (0 == maxItems) { break; }
                        --maxItems;
                        TABLER() {
                            TABLED() { str << item.Idx; }
                            TABLED() { str << TTabletTypes::TypeToStr(item.TabletType); }
                            TABLED() { str << TTxState::StateName(item.Operation); }
                            TABLED() { str << item.RangeEnd; }
                        }
                    }
                }
            }

            if (!txState.ShardsInProgress.empty()) {
                TAG(TH4) {str << "Shards in progress : " << txState.ShardsInProgress.size();}
                TABLE_SORTABLE_CLASS("Shards") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() {str << "ShardId";}
                        }
                    }
                    ui32 maxItems = 100;
                    for (auto& shardId: txState.ShardsInProgress) {
                        if (0 == maxItems) { break; }
                        --maxItems;
                        TABLER() {
                            TABLED() { str << shardId; }
                        }
                    }
                }
            }

            if (!txState.SchemeChangeNotificationReceived.empty()) {
                TAG(TH4) {str << "SchemeChangeNotificationReceived : " << txState.SchemeChangeNotificationReceived.size();}
                TABLE_SORTABLE_CLASS("SchemeChangeNotificationReceived") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() {str << "ShardId";}
                        }
                    }
                    ui32 maxItems = 100;
                    for (auto& item: txState.SchemeChangeNotificationReceived) {
                        if (0 == maxItems) { break; }
                        --maxItems;
                        TABLER() {
                            TABLED() { str << item.first; }
                        }
                    }
                }
            }

            if (!txState.ShardStatuses.empty()) {
                TAG(TH4) {str << "ShardStatuses : " << txState.ShardStatuses.size();}
                TABLE_SORTABLE_CLASS("ShardStatuses") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() {str << "ShardId";}
                            TABLEH() {str << "Success";}
                            TABLEH() {str << "Error";}
                            TABLEH() {str << "BytesProcessed";}
                            TABLEH() {str << "RowsProcessed";}
                        }
                    }
                    ui32 maxItems = 10;
                    for (auto& item: txState.ShardStatuses) {
                        if (0 == maxItems) { break; }
                        --maxItems;
                        TABLER() {
                            TABLED() { str << item.first; }
                            TABLED() { str << item.second.Success; }
                            TABLED() { str << item.second.Error; }
                            TABLED() { str << item.second.BytesProcessed; }
                            TABLED() { str << item.second.RowsProcessed; }
                        }
                    }
                }
            }
        }
    }

    void OutputOperationInfo(TTxId txId, TStringStream& str) const {
        HTML(str) {
            if (!Self->Operations.contains(txId)) {
                TAG(TH4) {
                    str << "No operations for tx id " << txId << "</a>";
                }
                return;
            }

            TOperation::TPtr operation = Self->Operations.at(txId);
            TAG(TH4) {str << "Suboperations : " << operation->Parts.size();}
            for (ui32 partId = 0; partId < operation->Parts.size(); ++partId) {
                OutputOperationPartInfo(TOperationId(txId, partId), str);
            }
        }
    }

    void OutputPathInfoPage(TPathId pathId, TStringStream& str) {
        HTML(str) {
            if (!Self->PathsById.contains(pathId)) {
                TAG(TH4) {str << "No path item for pathId " << pathId;}
                return;
            }

            OutputPathInfo(pathId, str);

            auto& path = Self->PathsById.at(pathId);

            if (Self->Operations.contains(path->LastTxId)) {
                TAG(TH3) {str << "Active transaction " << path->LastTxId;}
                OutputOperationInfo(path->LastTxId, str);
            }

            //add path specific object

            TAG(TH3) {str << "Admin actions:";}
            ActionForceDropUnsafe(pathId, str);
            if (path->IsTable()) {
                ActionSwitchTablePartitionsFormat(pathId, str);
            }
        }
    }
    void OutputShardInfoPageByShardIdx(TShardIdx shardIdx, TStringStream& str) const {
        HTML(str) {
            if (!Self->ShardInfos.contains(shardIdx)) {
                TAG(TH4) {
                    str << "No shard info for shard idx " << shardIdx;
                }
                return;
            }

            OutputShardInfo(shardIdx, str);

            const TShardInfo& shard = Self->ShardInfos[shardIdx];

            if (!Self->PathsById.contains(shard.PathId)) {
                TAG(TH4) {
                    str << "No path item path id " << shard.PathId;
                }
                return;
            }

            OutputPathInfo(shard.PathId, str);

            if (Self->Operations.contains(shard.CurrentTxId)) {
                OutputOperationInfo(shard.CurrentTxId, str);
            }
        }
    }

    void OutputShardInfoPageByShardID(TTabletId tabletId, TStringStream& str) const {
        HTML(str) {
            if (!Self->TabletIdToShardIdx.contains(tabletId)) {
                TAG(TH4) {
                    str << "No shard info for shard ID "
                        << "<a href='../tablets?TabletID=" << tabletId << "'>" << tabletId << "</a>";
                }
                return;
            }

            TShardIdx shardIdx = Self->TabletIdToShardIdx[tabletId];
            OutputShardInfoPageByShardIdx(shardIdx, str);
        }
    }

private:
    void SendBadRequest(const TString& details, const TActorContext& ctx) {
        ctx.Send(Ev->Sender, new NMon::TEvRemoteBinaryInfoRes(
            TStringBuilder() << "HTTP/1.1 400 Bad Request\r\nConnection: Close\r\n\r\n" << details << "\r\n"
        ));
    }

    void SendRedirect(const TString& location, const TActorContext& ctx) {
        ctx.Send(Ev->Sender, new NMon::TEvRemoteBinaryInfoRes(
            TStringBuilder() << "HTTP/1.1 303 See Other\r\nLocation: " << location << "\r\n\r\n"
        ));
    }

    void SendOk(const TString& details, const TActorContext& ctx) {
        ctx.Send(Ev->Sender, new NMon::TEvRemoteBinaryInfoRes(
            TStringBuilder() << "HTTP/1.1 200 OK\r\nConnection: Close\r\n\r\n" << details << "\r\n"
        ));
    }

private:
    void HandleAction(const TString& action, NIceDb::TNiceDb& db, const TActorContext& ctx) {
        if (Ev->Get()->GetMethod() != HTTP_METHOD_POST) {
            SendBadRequest("Action requires a POST method", ctx);
            return;
        }

        TCgiParameters params = MergeCgiParams(*Ev->Get());

        if (action == TCgi::TActions::ChangeDatabaseSettings) {
            if (!AppData()->FeatureFlags.GetEnableDatabaseLevelSettings()) {
                SendBadRequest("EnableDatabaseLevelSettings feature flag is off", ctx);
                return;
            }

            // Serves the main subdomain only: the others have no
            // split/merge settings of their own.
            const TPathId pathId = Self->RootPathId();
            auto subDomainInfo = Self->SubDomains.FindPtr(pathId);
            if (!subDomainInfo) {
                SendBadRequest("Main subdomain not found", ctx);
                return;
            }
            NKikimrDatabaseSettings::TDatabaseSettings newSettings;
            const auto& oldSettings = (*subDomainInfo)->GetDatabaseSettings();
            // PATCH semantics: the request carries only the fields it
            // touches; the rest of the stored record is kept as is — copy the
            // whole record first, so unknown future fields survive the edit.
            newSettings.CopyFrom(oldSettings);
            auto& splitMerge = *newSettings.MutableSplitMergeSettings();
            const auto* descriptor = NKikimrDatabaseSettings::TSplitMergeSettings::descriptor();
            auto* reflection = splitMerge.GetReflection();
            // Admissible ranges — must match the TSplitMergeICBControls
            // constructor bounds; the mirror-mapping UT pins the field set.
            const std::pair<TStringBuf, std::pair<i64, i64>> ranges[] = {
                {"SplitByLoadEnabled", {0, 1}},
                {"MergeBySizeEnabled", {0, 1}},
                {"MergeByLoadMinUptimeSec", {0, 4ll * 1000 * 1000 * 1000}},
                {"MergeByLoadMinLowLoadDurationSec", {0, 4ll * 1000 * 1000 * 1000}},
                {"MaxShardsToMerge", {2, 100000}},
            };
            // Tri-state parse of each field: absent = keep the stored value,
            // empty = inherit (clear the override), unparsable/negative/
            // out-of-range = error, else = override. Only bool and int64 are
            // admissible: a future uint/enum/string member must be decided
            // here, not coerced through SetInt64.
            for (int i = 0; i < descriptor->field_count(); ++i) {
                if (params.NumOfValues(descriptor->field(i)->name()) > 1) {
                    SendBadRequest(TStringBuilder() << "Duplicate field: " << descriptor->field(i)->name(), ctx);
                    return;
                }
            }
            for (int i = 0; i < descriptor->field_count(); ++i) {
                const auto* field = descriptor->field(i);
                if (params.NumOfValues(field->name()) == 0) {
                    continue; // absent from the request: unchanged
                }
                const TString raw = StripString(params.Get(field->name()));
                if (raw.empty()) {
                    reflection->ClearField(&splitMerge, field);
                    continue;
                }
                i64 value = 0;
                if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_BOOL) {
                    if (raw == "0" || raw == "false") {
                        value = 0;
                    } else if (raw == "1" || raw == "true") {
                        value = 1;
                    } else {
                        SendBadRequest("Invalid field value (booleans: 0/1/true/false, integers: within range; empty = inherit)", ctx);
                        return;
                    }
                    reflection->SetBool(&splitMerge, field, value != 0);
                    continue;
                }
                if (field->type() != google::protobuf::FieldDescriptor::TYPE_INT64) {
                    SendBadRequest(TStringBuilder() << "Field has an unsupported type: " << field->name(), ctx);
                    return;
                }
                if (!TryFromString(raw, value) || value < 0) {
                    SendBadRequest("Invalid field value (booleans: 0/1/true/false, integers: within range; empty = inherit)", ctx);
                    return;
                }
                const auto* range = std::find_if(
                    std::begin(ranges), std::end(ranges),
                    [&](const auto& entry) { return entry.first == field->name(); });
                if (!range || value < range->second.first || value > range->second.second) {
                    SendBadRequest(TStringBuilder() << "Field value out of range: " << field->name(), ctx);
                    return;
                }
                reflection->SetInt64(&splitMerge, field, value);
            }

            YDB_LOG_NOTICE_CTX(ctx, "ChangeDatabaseSettings",
                {"pathId", pathId},
                {"oldValue", oldSettings.ShortUtf8DebugString()},
                {"newValue", newSettings.ShortUtf8DebugString()},
            );
            (*subDomainInfo)->SetDatabaseSettings(std::move(newSettings));
            Self->PersistSubDomainDatabaseSettings(db, pathId, **subDomainInfo);
            Self->RecomputeSplitMergeSettings();

            const TStringBuf appPath = TabletDevUiAppPath();
            SendRedirect(
                TStringBuilder() << appPath
                    << "?" << TCgi::TabletID.AsCgiParam(Self->TabletID())
                    << "&" << TCgi::Page.AsCgiParam(TCgi::TPages::DatabaseSettings),
                ctx
            );
            return;
        }

        if (action == TCgi::TActions::SplitOneToOne) {
            TTabletId tabletId = TTabletId(TryParseTabletId(params.Get(TCgi::ShardID)));
            TShardIdx shardIdx = Self->GetShardIdx(tabletId);
            if (!shardIdx) {
                SendBadRequest("Cannot find the specified shard", ctx);
                return;
            }
            auto* info = Self->ShardInfos.FindPtr(shardIdx);
            if (!info) {
                SendBadRequest("Cannot find the specified shard info", ctx);
                return;
            }
            TPathId pathId = info->PathId;
            auto* table = Self->Tables.FindPtr(pathId);
            if (!table) {
                SendBadRequest("Cannot find the specified shard's table", ctx);
                return;
            }

            ctx.Register(new TMonitoringShardSplitOneToOne(std::move(Ev), Self->TabletID(), pathId, tabletId));

        } else if (action == TCgi::TActions::ForceDropUnsafe) {
            const TPathId pathId(
                FromStringWithDefault<ui64>(params.Get(TCgi::OwnerPathId), InvalidOwnerId),
                FromStringWithDefault<ui64>(params.Get(TCgi::LocalPathId), InvalidLocalPathId)
            );

            const auto path = TPath::Init(pathId, Self);
            if (!path) {
                SendBadRequest(TStringBuilder() << "Cannot find path with PathId " << pathId, ctx);
                return;
            }

            ctx.Register(new TMonitoringForceDropUnsafe(std::move(Ev), Self->TabletID(), path.PathString()));

        } else if (action == TCgi::TActions::MoveToStoragePool) {
            const TTabletId tabletId = TTabletId(TryParseTabletId(params.Get(TCgi::ShardID)));
            const TShardIdx shardIdx = Self->GetShardIdx(tabletId);
            if (!shardIdx) {
                SendBadRequest("Cannot find the specified shard", ctx);
                return;
            }
            auto* info = Self->ShardInfos.FindPtr(shardIdx);
            if (!info) {
                SendBadRequest("Cannot find the specified shard info", ctx);
                return;
            }
            if (info->TabletID == InvalidTabletId) {
                SendBadRequest("Shard has no running tablet to move", ctx);
                return;
            }
            // Reject if the shard is owned by an in-flight schema operation. CurrentTxId
            // is set when an op starts but not reset on completion, so a bare
            // CurrentTxId != InvalidTxId check would wrongly block long-idle shards;
            // keying on the op being still active also lets idle system tablets be moved.
            if (info->CurrentTxId != InvalidTxId && Self->Operations.contains(info->CurrentTxId)) {
                SendBadRequest(
                    TStringBuilder() << "Shard is busy with an in-flight operation " << info->CurrentTxId,
                    ctx
                );
                return;
            }
            // A shard with no channel bindings can't be rebound: rebinding from empty
            // would just persist and ship empty bindings to Hive. On a tenant schemeshard
            // this is the expected shape of the tenant's system tablets (their bindings
            // live only on the root schemeshard); on the root schemeshard it is anomalous.
            if (info->BindedChannels.empty()) {
                SendBadRequest(
                    Self->IsDomainSchemeShard
                        ? "Shard has no channel bindings; this is unexpected on the root schemeshard. "
                          "Cannot move a tablet without bindings."
                        : "Shard has no channel bindings on this tenant schemeshard; it is a tenant system "
                          "tablet whose storage pool bindings are kept only on the root schemeshard. "
                          "Move it from the root schemeshard instead.",
                    ctx
                );
                return;
            }

            const TPathId subdomainPathId = Self->ResolvePathIdForDomain(info->PathId);
            auto itSubDomain = Self->SubDomains.find(subdomainPathId);
            if (itSubDomain == Self->SubDomains.end()) {
                SendBadRequest(TStringBuilder() << "Cannot resolve subdomain for path " << info->PathId, ctx);
                return;
            }
            const auto& pools = itSubDomain->second->EffectiveStoragePools();

            const TString targetPoolName = params.Get(TCgi::StoragePool);
            if (!targetPoolName) {
                SendBadRequest("StoragePool parameter is required", ctx);
                return;
            }
            const TStoragePool* targetPool = nullptr;
            for (const auto& pool : pools) {
                if (pool.GetName() == targetPoolName) {
                    targetPool = &pool;
                    break;
                }
            }
            if (!targetPool) {
                SendBadRequest(
                    TStringBuilder() << "Storage pool '" << targetPoolName << "' is not registered for the shard's subdomain",
                    ctx
                );
                return;
            }

            // Already on the target pool: normally a completed move (bindings are recorded only
            // after a Hive ack), so no-op. The confirmation box forces a re-notify anyway (e.g. to
            // reconcile a Hive that lost the assignment).
            const bool alreadyOnTargetPool = AllOf(info->BindedChannels, [&](const auto& bind) {
                return bind.GetStoragePoolName() == targetPool->GetName();
            });
            const bool confirmSamePool = params.Get(TCgi::ConfirmSamePool) == "1";
            if (alreadyOnTargetPool && !confirmSamePool) {
                SendOk(
                    TStringBuilder() << "Shard is already on storage pool '" << targetPoolName
                        << "', nothing to do. Tick the confirmation box to re-notify Hive anyway.",
                    ctx
                );
                return;
            }

            // No persist here: compute new bindings and pre-build the Hive event. Persist runs only
            // after Hive acks (in the actor's flow), keeping a failed move retryable.
            TChannelsBindings newBindings = info->BindedChannels;
            for (auto& bind : newBindings) {
                bind.SetStoragePoolName(targetPool->GetName());
                bind.SetStoragePoolKind(targetPool->GetKind());
            }

            TPathElement::TPtr path = Self->PathsById.at(info->PathId);
            // CreateEvCreateTablet copies the current (old-pool) bindings; override with the new ones.
            THolder<TEvHive::TEvCreateTablet> createEv = CreateEvCreateTablet(path, shardIdx, Self);
            createEv->Record.ClearBindedChannels();
            for (const auto& bind : newBindings) {
                *createEv->Record.AddBindedChannels() = bind;
            }
            const TTabletId hive = Self->ResolveHive(shardIdx);

            ctx.Register(new TMonitoringMoveShardToStoragePool(
                std::move(Ev), Self->SelfId(), hive, shardIdx, std::move(newBindings), std::move(createEv)
            ));

        } else if (action == TCgi::TActions::TablePartitionsFormatSwitch) {
            const bool switchEnabled = AppData()->FeatureFlags.GetEnableTablePartitionsFormatShardIdx();
            if (!switchEnabled) {
                SendBadRequest("Format switching is disabled", ctx);
                return;
            }

            const TPathId pathId(
                FromStringWithDefault<ui64>(params.Get(TCgi::OwnerPathId), InvalidOwnerId),
                FromStringWithDefault<ui64>(params.Get(TCgi::LocalPathId), InvalidLocalPathId)
            );

            const auto path = TPath::Init(pathId, Self);
            if (!path) {
                SendBadRequest(TStringBuilder() << "Cannot find path with PathId " << pathId, ctx);
                return;
            }
            if (!Self->Tables.FindPtr(pathId)) {
                SendBadRequest(TStringBuilder() << "PathId " << pathId << " is not a table", ctx);
                return;
            }

            const TString input = params.Get(TCgi::TablePartitionsFormat);
            bool formatShardIdx = false;
            if (ParseTablePartitionsFormat(input, &formatShardIdx)) {
                Self->Execute(Self->CreateTxTablePartitionsFormatSwitch(std::move(Ev), pathId, formatShardIdx), ctx);
            } else {
                SendBadRequest(
                    TStringBuilder() << "Invalid target '" << input << "', expected 'position' or 'shardidx'",
                    ctx
                );
            }

        } else if (action == TCgi::TActions::TablePartitionsFormatSweep) {
            ESweepAlert sweepAlert = ESweepAlert::NONE;

            const bool switchEnabled = AppData()->FeatureFlags.GetEnableTablePartitionsFormatShardIdx();
            if (switchEnabled) {
                const auto& sweep = Self->TablePartitionsFormatSweep;

                if (params.Has(TCgi::Start)) {
                    if (sweep.Status == TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Idle) {
                        const TString input = params.Get(TCgi::TablePartitionsFormat);
                        bool formatShardIdx = false;
                        if (ParseTablePartitionsFormat(input, &formatShardIdx)) {
                            Self->StartTablePartitionsFormatSweep(db, formatShardIdx);
                            sweepAlert = ESweepAlert::START_OK;
                        } else {
                            sweepAlert = ESweepAlert::START_ERROR_1;
                        }
                    } else {
                        sweepAlert = ESweepAlert::START_ERROR_2;
                    }

                } else if (params.Has(TCgi::Pause)) {
                    if (sweep.Status == TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Running) {
                        Self->PauseTablePartitionsFormatSweep(db);
                        sweepAlert = ESweepAlert::PAUSE_OK;
                    } else {
                        sweepAlert = ESweepAlert::PAUSE_ERROR;
                    }

                } else if (params.Has(TCgi::Resume)) {
                    if (sweep.Status == TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Paused) {
                        Self->ResumeTablePartitionsFormatSweep(db);
                        sweepAlert = ESweepAlert::RESUME_OK;
                    } else {
                        sweepAlert = ESweepAlert::RESUME_ERROR;
                    }

                } else if (params.Has(TCgi::Cancel)) {
                    if (sweep.Status != TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Idle) {
                        Self->CancelTablePartitionsFormatSweep(db);
                        sweepAlert = ESweepAlert::CANCEL_OK;
                    } else {
                        sweepAlert = ESweepAlert::CANCEL_ERROR;
                    }
                }
                // else: return current status

            } else {
                sweepAlert = ESweepAlert::ERROR_DISABLED;
            }

            // make redirect with location relative to the original request url (path)
            const TStringBuf appPath = TabletDevUiAppPath();
            TStringBuilder location;
            location << appPath
                << "?" << TCgi::TabletID.AsCgiParam(Self->TabletID())
                << "&" << TCgi::Page.AsCgiParam(TCgi::TPages::AdminPage)
            ;
            if (sweepAlert != ESweepAlert::NONE) {
                // output an underlying number, not an associated string value
                location << "&" << TCgi::SweepAlert.AsCgiParam(ToString(ui8(sweepAlert)));
            }
            YDB_LOG_DEBUG_CTX(ctx, "TTxMonitoring.Execute: redirect",
                {"location", location},
            );
            SendRedirect(location, ctx);

        } else {
            SendBadRequest("Action not supported", ctx);
        }
    }
};

// Persists a shard's new channel bindings once Hive has acked the move, then answers the HTTP
// request from Complete() — so success is reported only after the binding is durable.
struct TSchemeShard::TTxMoveShardToStoragePool : public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TEvPrivate::TEvMoveShardToStoragePool::TPtr Ev;
    bool Persisted = false;

    TTxMoveShardToStoragePool(TSchemeShard* self, TEvPrivate::TEvMoveShardToStoragePool::TPtr& ev)
        : TBase(self)
        , Ev(ev)
    {}

    TTxType GetTxType() const override { return TXTYPE_MONITORING; }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) override {
        const TShardIdx shardIdx = Ev->Get()->ShardIdx;
        auto* info = Self->ShardInfos.FindPtr(shardIdx);
        if (!info) {
            // Shard deleted between Hive ack and persist; nothing to record.
            YDB_LOG_WARN_CTX(ctx, "TTxMoveShardToStoragePool: shard no longer exists, skipping persist",
                {"shardIdx", shardIdx},
            );
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        info->BindedChannels = Ev->Get()->NewBindings;
        Self->PersistChannelsBinding(db, shardIdx, info->BindedChannels);
        Persisted = true;

        YDB_LOG_DEBUG_CTX(ctx, "TTxMoveShardToStoragePool: persisted new channel bindings for shard",
            {"shardIdx", shardIdx},
        );
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (!Persisted) {
            // Shard was deleted between the Hive ack and this transaction; Hive did apply the move
            // but SchemeShard can no longer record it. Report partial success so the operator knows.
            ctx.Send(Ev->Get()->HttpSender, new NMon::TEvRemoteBinaryInfoRes(
                "HTTP/1.1 409 Conflict\r\nConnection: Close\r\n\r\n"
                "Hive acknowledged the move but the shard was deleted before the bindings could be "
                "persisted; the recorded bindings were not updated\r\n"));
            return;
        }
        // Binding durable now: answer with the Hive reply the actor captured.
        ctx.Send(Ev->Get()->HttpSender, new NMon::TEvRemoteJsonInfoRes(Ev->Get()->HiveReply));
    }
};

NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxMoveShardToStoragePool(TEvPrivate::TEvMoveShardToStoragePool::TPtr& ev) {
    return new TTxMoveShardToStoragePool(this, ev);
}

void TSchemeShard::Handle(TEvPrivate::TEvMoveShardToStoragePool::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxMoveShardToStoragePool(ev), ctx);
}

bool TSchemeShard::OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext &ctx) {
    if (!Executor() || !Executor()->GetStats().IsActive)
        return false;

    if (!ev)
        return true;

    // The admin gate must see POST body parameters too: an Action (or an
    // unknown page) riding in the body of a POST is exactly the request a
    // query-only view would silently downgrade to a monitoring page.
    if (!IsTabletDevUiAccessAllowed(
            AppData(),
            ev->Get()->PathInfo(),
            ev->Get()->GetUserToken(),
            !IsSchemeShardDevUiAdminRequest(MergeCgiParams(*ev->Get()), ctx)))
    {
        Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes(NMonitoring::HTTPFORBIDDEN));
        return true;
    }

    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvRemoteHttpInfo",
        {"cgi", ev->Get()->Cgi().Print()},
    );
    Execute(new TTxMonitoring(this, ev), ctx);

    return true;
}

}}

#undef YDB_LOG_THIS_FILE_COMPONENT
