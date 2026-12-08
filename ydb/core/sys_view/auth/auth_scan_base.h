#pragma once

#include "sort_helpers.h"

#include <ydb/core/base/auth.h>
#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/sys_view/common/scan_actor_base_impl.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/library/login/protos/login.pb.h>

#include <ydb/library/actors/core/hfunc.h>

namespace NKikimr::NSysView::NAuth {

using namespace NSchemeShard;
using namespace NActors;
using namespace NSchemeCache;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;
using TPath = TVector<TString>;

template <typename TDerived>
class TAuthScanBase : public TScanActorBase<TDerived> {
    struct TTraversingChildren {
        TNavigate::TEntry Entry;
        TVector<const TNavigate::TListNodeEntry::TChild*> SortedChildren;
        size_t Index = 0;

        TTraversingChildren() = default;

        TTraversingChildren(TNavigate::TEntry&& entry)
            : Entry(std::move(entry))
            , SortedChildren(::Reserve(Entry.ListNodeEntry->Children.size()))
        {
            for (const auto& child : Entry.ListNodeEntry->Children) {
                SortedChildren.push_back(&child);
            }
            SortBatch(SortedChildren, [](const auto* left, const auto* right) {
                return left->Name < right->Name;
            });
        }
    };

public:
    using TBase = TScanActorBase<TDerived>;

    static constexpr auto ActorActivityType() {
        return NKikimrServices::TActivity::KQP_SYSTEM_VIEW_SCAN;
    }

    TAuthScanBase(const NActors::TActorId& ownerId, ui32 scanId,
        const TString& database, const NKikimrSysView::TSysViewDescription& sysViewInfo,
        const TTableRange& tableRange, const TArrayRef<NMiniKQL::TKqpComputeContextBase::TColumn>& columns,
        TIntrusiveConstPtr<NACLib::TUserToken> userToken, bool needTraverse,
        bool requireUserAdministratorAccess, bool applyPathTableRange)
        : TBase(ownerId, scanId, database, sysViewInfo, tableRange, columns)
        , UserToken(std::move(userToken))
        , RequireUserAdministratorAccess(requireUserAdministratorAccess)
        , NeedTraverse(needTraverse)
    {
        if (applyPathTableRange) {
            if (auto cellsFrom = TBase::TableRange.From.GetCells(); cellsFrom.size() > 0 && !cellsFrom[0].IsNull()) {
                PathFrom = cellsFrom[0].AsBuf();
            }
            if (auto cellsTo = TBase::TableRange.To.GetCells(); cellsTo.size() > 0 && !cellsTo[0].IsNull()) {
                PathTo = cellsTo[0].AsBuf();
            }
        }
    }

    STFUNC(StateScan) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NKqp::TEvKqpCompute::TEvScanDataAck, Handle);
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            HFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(NKqp::TEvKqp::TEvAbortExecution, TBase::HandleAbortExecution);
            cFunc(TEvents::TEvWakeup::EventType, TBase::HandleTimeout);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
            default:
                YDB_LOG_CRIT_CTX_COMP(*TlsActivationContext, NKikimrServices::SYSTEM_VIEWS, "NSysView::NAuth::TAuthScanBase: unexpected event",
                    {"eventType", ev->GetTypeRewrite()});
        }
    }

protected:
    void OnEmptyScan() override {
        ProceedToScan();
    }

    void ProceedToScan() override {
        TBase::Become(&TAuthScanBase::StateScan);
        //NOTE: here is the earliest point when Base::DatabaseOwner is already set
        bool isClusterAdmin = IsAdministrator(AppData(), UserToken.Get());
        bool isDatabaseAdmin = (AppData()->FeatureFlags.GetEnableDatabaseAdmin() && IsDatabaseAdministrator(UserToken.Get(), TBase::DatabaseOwner));
        bool isAdmin = isClusterAdmin || isDatabaseAdmin;

        YDB_LOG_DEBUG_COMP(NKikimrServices::SYSTEM_VIEWS, "TAuthScanBase::ProceedToScan: starting auth scan",
            {"tenantName", TBase::TenantName},
            {"databaseOwner", TBase::DatabaseOwner},
            {"userSid", (UserToken ? UserToken->GetUserSID() : "empty")},
            {"requireAdministratorAccess", RequireUserAdministratorAccess},
            {"isAdmin", isAdmin});

        if (RequireUserAdministratorAccess && !isAdmin) {
            TBase::ReplyErrorAndDie(Ydb::StatusIds::UNAUTHORIZED, TStringBuilder() << "Administrator access is required");
            return;
        }

        if (TBase::FinishIfEmpty()) {
            return;
        }

        auto& last = DeepFirstSearchStack.emplace_back();
        last.Index = Max<size_t>(); // tenant root

        if (TBase::AckReceived) {
            ContinueScan();
        }
    }

    void Handle(NKqp::TEvKqpCompute::TEvScanDataAck::TPtr&) {
        ContinueScan();
    }

    void ContinueScan() {
        if (IsNavigatePathInProgress) {
            return;
        }

        while (DeepFirstSearchStack) {
            auto& last = DeepFirstSearchStack.back();

            if (last.Index == Max<size_t>()) { // tenant root
                if ((PathFrom || PathTo) && ShouldSkipSubTree(TBase::TenantName)) {
                    DeepFirstSearchStack.pop_back();
                    continue;
                }
                NavigatePath(SplitPath(TBase::TenantName));
                DeepFirstSearchStack.pop_back();
                return;
            }

            auto& children = last.SortedChildren;
            if (last.Index < children.size()) {
                const auto& child = *children.at(last.Index++);

                if (child.Kind == TSchemeCacheNavigate::KindExtSubdomain || child.Kind == TSchemeCacheNavigate::KindSubdomain) {
                    continue;
                }

                last.Entry.Path.push_back(child.Name);
                if ((PathFrom || PathTo) && ShouldSkipSubTree(CanonizePath(last.Entry.Path))) {
                    last.Entry.Path.pop_back();
                    continue;
                }

                NavigatePath(last.Entry.Path);
                last.Entry.Path.pop_back();
                return;
            } else {
                DeepFirstSearchStack.pop_back();
            }
        }

        TBase::ReplyEmptyAndDie();
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext& ctx) {
        IsNavigatePathInProgress = false;
        THolder<NSchemeCache::TSchemeCacheNavigate> request(ev->Get()->Request.Release());

        Y_ABORT_UNLESS(request->ResultSet.size() == 1);
        auto& entry = request->ResultSet.back();

        if (entry.Status == TNavigate::EStatus::PathErrorUnknown && !DeepFirstSearchStack.empty()) {
            // A child may disappear after its parent was listed. Its index is already advanced.
            ContinueScan();
            return;
        }

        if (entry.Status != TNavigate::EStatus::Ok) {
            TBase::ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, TStringBuilder() <<
                "Failed to navigate " << CanonizePath(entry.Path) << ": " << entry.Status);
            return;
        }

        YDB_LOG_TRACE_CTX_COMP(ctx, NKikimrServices::SYSTEM_VIEWS, "TAuthScanBase::HandleNavigateResult: received navigate result",
            {"navigateResult", request->ToString(*AppData()->TypeRegistry)});

        auto batch = MakeHolder<NKqp::TEvKqpCompute::TEvScanData>(TBase::ScanId);

        if (RequireUserAdministratorAccess
            || !UserToken || UserToken->GetSerializedToken().empty()
            || !entry.SecurityObject
            || entry.SecurityObject->CheckAccess(NACLib::DescribeSchema, *UserToken)) {
            FillBatch(*batch, entry);
        }

        if (NeedTraverse && entry.ListNodeEntry) {
            DeepFirstSearchStack.emplace_back(std::move(entry));
        }

        batch->Finished = DeepFirstSearchStack.empty();

        TBase::SendBatch(std::move(batch));
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr&) {
        TBase::ReplyErrorAndDie(Ydb::StatusIds::UNAVAILABLE, "Failed to request path info");
    }

    void PassAway() override {
        TBase::PassAway();
    }

    void NavigatePath(TPath path) {
        IsNavigatePathInProgress = true;

        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = this->DatabaseName;

        auto& entry = request->ResultSet.emplace_back();
        entry.RequestType = TSchemeCacheNavigate::TEntry::ERequestType::ByPath;
        entry.Path = std::move(path);
        entry.Operation = TSchemeCacheNavigate::OpList;
        entry.RedirectRequired = false;

        YDB_LOG_TRACE_COMP(NKikimrServices::SYSTEM_VIEWS, "TAuthScanBase::Navigate: sending navigate request",
            {"navigateRequest", request->ToString(*AppData()->TypeRegistry)});

        TBase::Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
    }

    // this method only skip foolproof useless paths
    // ignores from/to inclusive flags for simplicity
    // ignores some boundary cases for simplicity
    // precise check will be performed later on batch rows filtering
    bool ShouldSkipSubTree(const TString& path) {
        Y_DEBUG_ABORT_UNLESS(PathFrom || PathTo);

        if (PathFrom) {
            // example:
            // PathFrom = "Dir2/SubDir2"
            // skip:
            // - "Dir1"
            // - "Dir2/SubDir1"
            // do not skip:
            // - "Dir2"
            // - "Dir3"

            if (PathFrom > path && !PathFrom->StartsWith(path)) {
                return true;
            }
        }

        if (PathTo) {
            // example:
            // PathTo = "Dir2/SubDir2"
            // skip:
            // - "Dir3"
            // - "Dir2/SubDir3"
            // do not skip:
            // - "Dir1"
            // - "Dir2"

            if (PathTo < path) {
                return true;
            }
        }

        return false;
    }

    virtual void FillBatch(NKqp::TEvKqpCompute::TEvScanData& batch, const TNavigate::TEntry& entry) = 0;

protected:
    const TIntrusiveConstPtr<NACLib::TUserToken> UserToken;

private:
    bool RequireUserAdministratorAccess;
    std::optional<TString> PathFrom, PathTo;
    TVector<TTraversingChildren> DeepFirstSearchStack;
    bool IsNavigatePathInProgress = false;
    const bool NeedTraverse;
};

}
