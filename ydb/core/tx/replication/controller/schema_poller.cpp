#include "changefeed_discovery.h"
#include "logging.h"
#include "private_events.h"
#include "schema_poller.h"
#include "target_discoverer.h"
#include "util.h"

#include <ydb/core/base/path.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/naming_conventions/scheme_object_names.h>

#include <util/generic/algorithm.h>
#include <util/generic/deque.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/cast.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TSchemaPoller: public TChangefeedDiscovery<TSchemaPoller> {
    friend class TDstSchemeTxActor<TSchemaPoller>;
    friend class TChangefeedDiscovery<TSchemaPoller>;
    using TChangefeedDiscovery<TSchemaPoller>::Handle;
    using TResult = TEvPrivate::TEvSchemaRoundResult;

    enum class EKind {
        DescribeDatabase,
        DescribeRoot,
        List,
        DescribeTable,
        CheckKnown,
    };

    struct TRequest {
        EKind Kind;
        TString SrcPath;
        TString DstPath;
        size_t TableIdx = 0;
        TBackoff Backoff = TBackoff(5);
    };

    static TString ChildOf(const TString& parent, const std::string& name) {
        return CanonizePath(TStringBuilder() << parent << '/' << name);
    }

    static TString StatusString(const NYdb::TStatus& status) {
        return TStringBuilder() << status.GetStatus() << ": " << status.GetIssues().ToOneLineString();
    }

    void SendRequest(TRequest&& req) {
        if (Inflight.size() >= Max<ui32>(Request.MaxInflight, 1)) {
            Pending.push_back(std::move(req));
            return;
        }
        const ui64 id = NextId++;
        switch (req.Kind) {
        case EKind::DescribeDatabase:
        case EKind::DescribeRoot:
        case EKind::CheckKnown:
            Send(YdbProxy, new TEvYdbProxy::TEvDescribePathRequest(req.SrcPath,
                NYdb::NScheme::TDescribePathSettings().ClientTimeout(Request.RequestTimeout)), 0, id);
            break;
        case EKind::List:
            Send(YdbProxy, new TEvYdbProxy::TEvListDirectoryRequest(req.SrcPath,
                NYdb::NScheme::TListDirectorySettings().ClientTimeout(Request.RequestTimeout)), 0, id);
            break;
        case EKind::DescribeTable:
            Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(req.SrcPath,
                NYdb::NTable::TDescribeTableSettings().ClientTimeout(Request.RequestTimeout)), 0, id);
            break;
        }
        // The SDK call ends with the same timeout, so a retry never overlaps requests of an earlier one.
        Schedule(Request.RequestTimeout, new TEvents::TEvWakeup(id << 1));
        Inflight.emplace(id, std::move(req));
    }

    std::optional<TRequest> TakeRequest(ui64 cookie) {
        auto it = Inflight.find(cookie);
        if (it == Inflight.end()) {
            YDB_LOG_WARN("Unknown response",
                {"cookie", cookie});
            return std::nullopt;
        }
        if (FailedError) {
            Inflight.erase(it);
            MaybeReportFailure();
            return std::nullopt;
        }
        auto req = std::move(it->second);
        Inflight.erase(it);
        while (!Pending.empty() && Inflight.size() < Max<ui32>(Request.MaxInflight, 1)) {
            auto next = std::move(Pending.front());
            Pending.pop_front();
            SendRequest(std::move(next));
        }
        return req;
    }

    bool MaybeRetry(TRequest& req, const NYdb::TStatus& status) {
        if (!IsRetryableError(status) || !req.Backoff.HasMore()) {
            return false;
        }
        const ui64 id = NextId++;
        Schedule(req.Backoff.Next(), new TEvents::TEvWakeup((id << 1) | 1));
        Waiting.emplace(id, std::move(req));
        return true;
    }

    // Longest matching root wins, so overlapping roots map a path deterministically.
    std::optional<TString> MapToDst(const TString& path) const {
        const std::pair<TString, TString>* best = nullptr;
        for (const auto& root : Roots) {
            const auto& src = root.first;
            if (path.StartsWith(src) && (path.size() == src.size() || path[src.size()] == '/' || src == "/")
                && (!best || src.size() > best->first.size())) {
                best = &root;
            }
        }
        if (!best) {
            return std::nullopt;
        }
        return CanonizePath(TStringBuilder() << best->second << '/' << path.substr(best->first.size()));
    }

    void ListDirectory(const TString& src) {
        if (!QueuedDirs.insert(src).second) {
            return;
        }
        SendRequest(TRequest{.Kind = EKind::List, .SrcPath = src, .DstPath = *MapToDst(src)});
    }

    void Handle(TEvYdbProxy::TEvDescribePathResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        auto req = TakeRequest(ev->Cookie);
        if (!req) {
            return;
        }

        const auto& result = ev->Get()->Result;
        if (req->Kind == EKind::DescribeDatabase) {
            if (!result.IsSuccess() && MaybeRetry(*req, result)) {
                return;
            }
            if (result.IsSuccess() && result.GetEntry().Version) {
                Result->Version = *result.GetEntry().Version;
            } else {
                YDB_LOG_INFO("Source database version unavailable, walking",
                    {"database", req->SrcPath},
                    {"status", StatusString(result)});
            }
            if (!Request.WalkDue && Result->Version && Result->Version == Request.KnownVersion) {
                // Nothing visible changed in the source database since the last walk.
                Result->Walked = false;
                Result->RegisteredCdc = Request.RegisteredCdc;
                YDB_LOG_DEBUG("Schema round skipped the walk",
                    {"roundId", RoundId},
                    {"version", *Result->Version});
                Send(Parent, Result.Release());
                return PassAway();
            }
            return StartWalk();
        }
        if (req->Kind == EKind::DescribeRoot) {
            if (!result.IsSuccess()) {
                if (MaybeRetry(*req, result)) {
                    return;
                }
                return Fail(TStringBuilder() << "Cannot describe root " << req->SrcPath << ": " << StatusString(result));
            }
            switch (result.GetEntry().Type) {
            case NYdb::NScheme::ESchemeEntryType::SubDomain:
                if (req->SrcPath != CanonizePath(Request.SourceDatabase)) {
                    // Another database has a counter of its own.
                    Result->VersionCoversScope = false;
                }
                [[fallthrough]];
            case NYdb::NScheme::ESchemeEntryType::Directory:
                ListDirectory(req->SrcPath);
                return MaybeDone();
            default:
                RootNotDirectory = true;
                return Fail(TStringBuilder() << "Root " << req->SrcPath << " is not a directory");
            }
        }

        Y_ABORT_UNLESS(req->Kind == EKind::CheckKnown);
        bool gone = false;
        if (!result.IsSuccess()) {
            if (result.GetStatus() == NYdb::EStatus::SCHEME_ERROR) {
                gone = true;
            } else if (MaybeRetry(*req, result)) {
                return;
            }
        } else if (result.GetEntry().Type != NYdb::NScheme::ESchemeEntryType::Table) {
            // Another kind of object took the path: the table is gone.
            gone = true;
        }
        YDB_LOG_DEBUG("Known table checked",
            {"path", req->SrcPath},
            {"status", result.GetStatus()},
            {"gone", gone});
        Result->Absent.push_back(TResult::TGoneCheck{.SrcPath = req->SrcPath, .Gone = gone});
        MaybeDone();
    }

    void Handle(TEvYdbProxy::TEvListDirectoryResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        auto req = TakeRequest(ev->Cookie);
        if (!req) {
            return;
        }

        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (MaybeRetry(*req, result)) {
                return;
            }
            return Fail(TStringBuilder() << "Cannot list " << req->SrcPath << ": " << StatusString(result));
        }

        for (const auto& child : result.GetChildren()) {
            if (NNaming::IsInternalName(child.Name)) {
                continue;
            }
            const auto src = ChildOf(req->SrcPath, child.Name);
            const auto dst = *MapToDst(src);
            switch (child.Type) {
            case NYdb::NScheme::ESchemeEntryType::Directory:
                ListDirectory(src);
                break;
            case NYdb::NScheme::ESchemeEntryType::Table: {
                if (!SeenTables.insert(src).second) {
                    break;
                }
                auto& table = Result->Tables.emplace_back();
                table.SrcPath = src;
                table.DstPath = dst;
                table.Identity = ToString(child.CreatedAt.TxId);
                table.Finished = child.CreatedAt.PlanStep != 0;
                if (table.Finished && !Known.contains(std::make_pair(table.SrcPath, table.Identity))) {
                    SendRequest(TRequest{.Kind = EKind::DescribeTable, .SrcPath = src, .DstPath = dst,
                        .TableIdx = Result->Tables.size() - 1});
                }
                break;
            }
            default:
                // A nested database (SubDomain) is not entered.
                Result->NotReplicated.push_back(src);
                break;
            }
        }

        Result->ListedDirs.insert(req->SrcPath);
        MaybeDone();
    }

    void Handle(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        auto req = TakeRequest(ev->Cookie);
        if (!req) {
            return;
        }

        const auto& result = ev->Get()->Result;
        Y_ABORT_UNLESS(req->TableIdx < Result->Tables.size());
        if (result.GetStatus() == NYdb::EStatus::SCHEME_ERROR) {
            // Dropped after the listing: as if listed a moment later.
            YDB_LOG_DEBUG("Table vanished before describe",
                {"path", req->SrcPath});
            VanishedTables.insert(req->TableIdx);
            SeenTables.erase(req->SrcPath);
            return MaybeDone();
        }
        if (!result.IsSuccess()) {
            if (MaybeRetry(*req, result)) {
                return;
            }
            return Fail(TStringBuilder() << "Cannot describe table " << req->SrcPath << ": " << StatusString(result));
        }

        auto& table = Result->Tables[req->TableIdx];
        table.Targets = ExpandTableTargets(req->SrcPath, req->DstPath, result.GetTableDescription());
        if (CdcOwner && !CollectChangefeeds(table.Targets.front(), result.GetTableDescription())) {
            // Leave this table pending for the next walk without holding up other tables.
            table.Targets.clear();
        }
        MaybeDone();
    }

    void HandleTimeout(TEvents::TEvWakeup::TPtr& ev) {
        const ui64 tag = ev->Get()->Tag;
        const ui64 id = tag >> 1;
        if (tag & 1) {
            auto it = Waiting.find(id);
            if (it == Waiting.end()) {
                return;
            }
            auto req = std::move(it->second);
            Waiting.erase(it);
            return SendRequest(std::move(req));
        }

        auto it = Inflight.find(id);
        if (it == Inflight.end()) {
            return;
        }
        if (FailedError) {
            // Its SDK call ends with the same timeout.
            Inflight.erase(it);
            return MaybeReportFailure();
        }
        if (it->second.Kind == EKind::DescribeDatabase) {
            // The version is an optimisation: a source that does not answer it is walked.
            YDB_LOG_INFO("Source database version timed out, walking",
                {"database", it->second.SrcPath});
            Inflight.erase(it);
            return StartWalk();
        }
        const TString path = it->second.SrcPath;
        Inflight.erase(it); // its timer fired and its SDK call ends with it: nothing to wait for
        Fail(TStringBuilder() << "Request timeout: " << path);
    }

    void StartKnownChecks() {
        Checking = true;
        THashSet<TString> checked;
        for (const auto& [path, _] : Known) {
            if (SeenTables.contains(path) || !MapToDst(path) || !checked.insert(path).second) {
                continue;
            }
            SendRequest(TRequest{.Kind = EKind::CheckKnown, .SrcPath = path});
        }
    }

    void MaybeDone() {
        if (Inflight || Waiting || Pending) {
            return;
        }
        if (!Checking) {
            StartKnownChecks();
            if (Inflight) {
                return;
            }
        }
        if (VanishedTables) {
            // A scheme cache behind the listing reads as vanished: this round must not count as a full walk.
            Result->Version.reset();
            Result->VersionCoversScope = false;
            TVector<TResult::TSeenTable> tables;
            for (size_t i = 0; i < Result->Tables.size(); ++i) {
                if (!VanishedTables.contains(i)) {
                    tables.push_back(std::move(Result->Tables[i]));
                }
            }
            Result->Tables = std::move(tables);
        }
        YDB_LOG_INFO("Schema round completed",
            {"roundId", RoundId},
            {"tables", Result->Tables.size()},
            {"listedDirs", Result->ListedDirs.size()},
            {"absent", Result->Absent.size()});
        if (CdcOwner) {
            Result->RegisteredCdc = Request.HasCdcTargets || AnyOf(Result->Tables, [](const auto& table) {
                return !table.Targets.empty() && !table.Targets.front().CdcStreams.empty();
            });
            if (Request.RegisteredCdc != Result->RegisteredCdc) {
                return RegisterChangefeeds(*Result->RegisteredCdc);
            }
        }
        Reply();
    }

    void Reply() {
        Send(Parent, Result.Release());
        PassAway();
    }

    void RegistrationFailed(const TString& reason) {
        Fail(reason);
    }

    // The round ends once no call it sent is live, so the next round never overlaps its requests.
    void Fail(const TString& error) {
        if (FailedError) {
            return;
        }
        YDB_LOG_WARN("Schema round failed",
            {"roundId", RoundId},
            {"error", error},
            {"draining", Inflight.size()});
        FailedError = error;
        Pending.clear();
        Waiting.clear();
        MaybeReportFailure();
    }

    void MaybeReportFailure() {
        if (!Inflight.empty()) {
            return;
        }
        auto result = MakeHolder<TResult>(ReplicationId, RoundId, *FailedError);
        result->RootNotDirectory = RootNotDirectory;
        Send(Parent, result.Release());
        PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_TARGET_DISCOVERER;
    }

    explicit TSchemaPoller(const TActorId& parent, ui64 rid, ui64 roundId, const TActorId& proxy,
            TSchemaRoundRequest request)
        : TChangefeedDiscovery(request.CdcOwner, request.DiscoveryRevision)
        , Parent(parent)
        , ReplicationId(rid)
        , RoundId(roundId)
        , YdbProxy(proxy)
        , Request(std::move(request))
        , LogPrefix(CreateActorLogPrefix("SchemaPoller", ReplicationId))
        , Result(new TResult(ReplicationId, RoundId))
    {
        for (const auto& [src, dst] : Request.Roots) {
            Roots.emplace_back(CanonizePath(src), CanonizePath(dst));
        }
        for (const auto& known : Request.Known) {
            Known.emplace(CanonizePath(known.SrcPath), known.Identity);
        }
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        Become(&TThis::StateWork);
        if (!Request.Paths.empty()) {
            return Fail("Path-scoped rounds are not supported yet");
        }
        if (Request.SourceDatabase) {
            // Read before the walk: a change made during the walk moves the version past this value.
            return SendRequest(TRequest{.Kind = EKind::DescribeDatabase, .SrcPath = CanonizePath(Request.SourceDatabase)});
        }
        StartWalk();
    }

    void StartWalk() {
        const auto database = CanonizePath(Request.SourceDatabase);
        Result->VersionCoversScope = !Request.SourceDatabase.empty() && AllOf(Roots, [&](const auto& root) {
            return root.first == database || root.first.StartsWith(database + "/");
        });
        if (Roots.empty()) {
            return MaybeDone();
        }
        for (const auto& [src, dst] : Roots) {
            SendRequest(TRequest{.Kind = EKind::DescribeRoot, .SrcPath = src, .DstPath = dst});
        }
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribePathResponse, Handle);
            hFunc(TEvYdbProxy::TEvListDirectoryResponse, Handle);
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, Handle);
            hFunc(TEvents::TEvWakeup, HandleTimeout);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const ui64 ReplicationId;
    const ui64 RoundId;
    const TActorId YdbProxy;
    const TSchemaRoundRequest Request;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    TVector<std::pair<TString, TString>> Roots;
    THashSet<std::pair<TString, TString>> Known;

    ui64 NextId = 1;
    THashMap<ui64, TRequest> Inflight;
    std::optional<TString> FailedError; // set: the round drains its live calls before it reports
    THashMap<ui64, TRequest> Waiting;
    THashSet<TString> QueuedDirs;
    TDeque<TRequest> Pending;
    THashSet<TString> SeenTables;
    THashSet<size_t> VanishedTables;
    bool Checking = false;
    bool RootNotDirectory = false;
    THolder<TResult> Result;

}; // TSchemaPoller

IActor* CreateSchemaPoller(const TActorId& parent, ui64 rid, ui64 roundId, const TActorId& proxy,
    TSchemaRoundRequest request)
{
    return new TSchemaPoller(parent, rid, roundId, proxy, std::move(request));
}

}
