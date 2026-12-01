#include "console_impl.h"
#include "console_configs_manager.h"
#include "console_tenants_manager.h"
#include "http.h"

#include "net_classifier_updater.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/cms/console/validators/registry.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/netclassifier.pb.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <library/cpp/monlib/service/pages/templates.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS

namespace NKikimr::NConsole {

void TConsole::DefaultSignalTabletActive(const TActorContext &)
{
    // must be empty
}

void TConsole::OnActivateExecutor(const TActorContext &ctx)
{
    auto domains = AppData(ctx)->DomainsInfo;

    auto tabletsCounters = GetServiceCounters(AppData(ctx)->Counters, "tablets");
    tabletsCounters->RemoveSubgroup("type", "CONSOLE");
    Counters = tabletsCounters->GetSubgroup("type", "CONSOLE");

    TValidatorsRegistry::Instance()->LockValidators();

    ConfigsManager = new TConfigsManager(*this, Counters);
    ctx.RegisterWithSameMailbox(ConfigsManager);

    TenantsManager = new TTenantsManager(*this, domains->Domain,
                                         Counters,
                                         AppData()->FeatureFlags);
    ctx.RegisterWithSameMailbox(TenantsManager);

    if (AppData(ctx)->NetClassifierConfig.GetUpdaterConfig().GetNetDataSourceUrl()) {
        NetClassifierUpdaterId = ctx.Register(NNetClassifierUpdater::MakeNetClassifierUpdaterActor(SelfId()));
    }

    TxProcessor->ProcessTx(CreateTxInitScheme(), ctx);
}

void TConsole::OnDetach(const TActorContext &ctx)
{
    YDB_LOG_DEBUG_CTX(ctx, "TConsole::OnDetach");
    Die(ctx);
}

void TConsole::OnTabletDead(TEvTablet::TEvTabletDead::TPtr &, const TActorContext &ctx)
{
    YDB_LOG_INFO_CTX(ctx, "TConsole::OnTabletDead",
        {"tabletId", TabletID()});

    if (Counters)
        Counters->ResetCounters();

    Die(ctx);
}

void TConsole::Enqueue(TAutoPtr<IEventHandle> &ev)
{
    YDB_LOG_DEBUG_CTX(*TlsActivationContext, "TConsole::Enqueue",
        {"tabletId", TabletID()},
        {"type", ev->GetTypeRewrite()},
        {"ev", ev->ToString()});
    InitQueue.push_back(ev);
}

bool TConsole::OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext &ctx)
{
    if (!ev)
        return true;

    auto domains = AppData(ctx)->DomainsInfo;
    auto domain = domains->Domain;

    TStringStream str;
    HTML(str) {
        NHttp::OutputStyles(str);
        PRE() {
            str << "Served domain: " << domain->Name << Endl;
        }

        COLLAPSED_REF_CONTENT("tenants-div", "Tenants") {
            DIV_CLASS("tab-left") {
                TenantsManager->DumpStateHTML(str);
            }
        }
        str << "<br/>" << Endl;
        COLLAPSED_REF_CONTENT("configs-div", "Configs") {
            DIV_CLASS("tab-left") {
                ConfigsManager->DumpStateHTML(str);
            }
        }
    }
    ctx.Send(ev->Sender, new NMon::TEvRemoteHttpInfoRes(str.Str()));
    return true;
}

void TConsole::Cleanup(const TActorContext &ctx)
{
    YDB_LOG_DEBUG_CTX(ctx, "TConsole::Cleanup");

    if (ConfigsManager) {
        ConfigsManager->Detach();
        ConfigsManager = nullptr;
    }

    if (TenantsManager) {
        TenantsManager->Detach();
        TenantsManager = nullptr;
    }

    for (const auto& [_, marker] : RediscoveryMarkers) {
        if (marker.Publisher)
            ctx.Send(marker.Publisher, new TEvents::TEvPoisonPill);
    }

    if (NetClassifierUpdaterId) {
        Send(NetClassifierUpdaterId, new TEvents::TEvPoisonPill);
        NetClassifierUpdaterId = {};
    }

    TxProcessor->Clear();
}

void TConsole::Die(const TActorContext &ctx)
{
    Cleanup(ctx);
    TActorBase::Die(ctx);
}

void TConsole::LoadConfigFromProto(const NKikimrConsole::TConfig &config)
{
    Config = config;
    TenantsManager->SetConfig(config.GetTenantsConfig());
    ConfigsManager->SetConfig(config.GetConfigsConfig());
}

void TConsole::ProcessEnqueuedEvents(const TActorContext &ctx)
{
    while (!InitQueue.empty()) {
        TAutoPtr<IEventHandle> &ev = InitQueue.front();
        YDB_LOG_DEBUG_CTX(ctx, "TConsole::Dequeue",
            {"tabletId", TabletID()},
            {"type", ev->GetTypeRewrite()},
            {"ev", ev->ToString()});
        ctx.Send(ev.Release());
        InitQueue.pop_front();
    }
}

void TConsole::ClearState()
{
    RediscoveryMarkers.clear();
    Config.Clear();
    if (ConfigsManager) {
        ConfigsManager->ClearState();
    }
    if (TenantsManager) {
        TenantsManager->ClearState();
    }

    Counters->ResetCounters();
}

void TConsole::ForwardFromPipe(TAutoPtr<IEventHandle> &ev, const TActorContext &ctx) {
    ev->Rewrite(ev->GetTypeRewrite(), ConfigsManager->SelfId());
    ctx.Send(ev.Release());
}

void TConsole::ForwardToConfigsManager(TAutoPtr<IEventHandle> &ev, const TActorContext &ctx)
{
    ctx.Forward(ev, ConfigsManager->SelfId());
}

void TConsole::ForwardToTenantsManager(TAutoPtr<IEventHandle> &ev, const TActorContext &ctx)
{
    ctx.Forward(ev, TenantsManager->SelfId());
}

void TConsole::Handle(TEvConsole::TEvGetConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    ctx.Send(ev->Sender, new TEvConsole::TEvGetConfigResponse(Config));
}

void TConsole::Handle(TEvConsole::TEvSetConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxSetConfig(ev), ctx);
}

struct TConsole::TTxTriggerRediscovery : TTransactionBase<TConsole> {
    const TEvConsole::TEvTriggerRediscovery::TPtr Request;
    const TPathId Database;

    TTxTriggerRediscovery(TConsole* self, TEvConsole::TEvTriggerRediscovery::TPtr request)
        : TBase(self)
        , Request(std::move(request))
        , Database(TPathId::FromDomainKey(Request->Get()->Record))
    {}

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (Database && Database.OwnerId && Database.LocalPathId) {
            using TMarkers = Schema::RediscoveryMarkers;
            auto& marker = Self->RediscoveryMarkers[Database];
            NIceDb::TNiceDb(txc.DB).Table<TMarkers>().Key(Database.OwnerId, Database.LocalPathId)
                .Update<TMarkers::Generation>(++marker.Generation);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        auto response = MakeHolder<TEvConsole::TEvTriggerRediscoveryResponse>();
        auto* marker = Self->RediscoveryMarkers.FindPtr(Database);
        if (marker) {
            Self->PublishRediscovery(Database, *marker, ctx);
        }
        response->Record.SetCode(marker ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::BAD_REQUEST);
        ctx.Send(Request->Sender, response.Release(), 0, Request->Cookie);
        Self->TxProcessor->TxCompleted(this, ctx);
    }
};

void TConsole::Handle(TEvConsole::TEvTriggerRediscovery::TPtr& ev, const TActorContext& ctx) {
    TxProcessor->ProcessTx(new TTxTriggerRediscovery(this, ev), ctx);
}

void TConsole::PublishRediscovery(const TPathId& database, TRediscoveryMarker& marker, const TActorContext& ctx) {
    if (marker.Publisher) {
        ctx.Send(marker.Publisher, new TEvents::TEvPoisonPill);
    }
    marker.Publisher = ctx.Register(CreateBoardPublishActor(MakeRediscoveryBoardPath(database),
        ToString(marker.Generation), SelfId(), 0, true));
}

void TConsole::ForgetRediscovery(const TPathId& database) {
    if (auto it = RediscoveryMarkers.find(database); it != RediscoveryMarkers.end()) {
        Send(it->second.Publisher, new TEvents::TEvPoisonPill);
        RediscoveryMarkers.erase(it);
    }
}

bool TConsole::HasTenant(const TString& path) const
{
    if (!TenantsManager) {
        return false;
    }

    return TenantsManager->HasTenant(path);
}

TString TConsole::GetDomainName() const
{
    if (!TenantsManager) {
        return {};
    }

    return TenantsManager->GetDomainName();
}

IActor *CreateConsole(const TActorId &tablet, TTabletStorageInfo *info)
{
    return new TConsole(tablet, info);
}

} // namespace NKikimr::NConsole
