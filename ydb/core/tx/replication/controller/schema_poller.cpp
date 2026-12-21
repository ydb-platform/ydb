#include "logging.h"
#include "private_events.h"
#include "replication.h"
#include "schema_poller.h"
#include "schema_sync.h"
#include "target_discoverer.h"
#include "target_topic.h"
#include "util.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/naming_conventions/scheme_object_names.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <util/generic/algorithm.h>
#include <util/generic/deque.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/cast.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TSchemaPoller: public TActorBootstrapped<TSchemaPoller> {
    using TResult = TEvPrivate::TEvSchemaRoundResult;

    enum class EKind {
        DescribeDatabase,
        DescribeSysDir, // the database's .sys, when its root has no plan step
        DescribeRoot,
        List,
        DescribeTable,
        DescribeTopic,
        CheckKnown,
        ConfirmListed, // lists a directory again for the topics whose describe failed with SCHEME_ERROR
        CheckScan, // best effort: a failure leaves the scan unconfirmed for a later round
        ListAncestor, // a directory between the database and a scope root, to tie the root to the database
    };

    static constexpr TStringBuf SysDirPrefix = ".sys:"; // a database identity read from <db>/.sys

    struct TRequest {
        EKind Kind;
        TString SrcPath;
        TString DstPath;
        size_t ObjectIdx = 0;
        TReplication::ETargetKind ObjectKind = TReplication::ETargetKind::Table;
        TBackoff Backoff = TBackoff(5);
        TString Error; // a describe that failed with SCHEME_ERROR, waiting for its confirmation
        ui64 TargetId = 0;
        TString StreamName;
        bool Recheck = false; // the identity check after the walk
        ui64 ListedStep = 0; // the plan step the listing gave the object a describe checks
        bool Disputed = false; // a describe disagreed with the listed creation; kept across retries
        TString ExpectedStream; // first-time adoption: the stream the controller made on a followed object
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
        case EKind::DescribeSysDir:
        case EKind::DescribeRoot:
        case EKind::CheckKnown:
            Send(YdbProxy, new TEvYdbProxy::TEvDescribePathRequest(req.SrcPath,
                NYdb::NScheme::TDescribePathSettings().ClientTimeout(Request.RequestTimeout)), 0, id);
            break;
        case EKind::ConfirmListed:
        case EKind::ListAncestor:
            Send(YdbProxy, new TEvYdbProxy::TEvListDirectoryRequest(req.SrcPath,
                NYdb::NScheme::TListDirectorySettings().ClientTimeout(Request.RequestTimeout)), 0, id);
            break;
        case EKind::List:
            Send(YdbProxy, new TEvYdbProxy::TEvListDirectoryRequest(req.SrcPath,
                NYdb::NScheme::TListDirectorySettings().ClientTimeout(Request.RequestTimeout)), 0, id);
            break;
        case EKind::DescribeTable:
        case EKind::CheckScan:
            Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(req.SrcPath,
                NYdb::NTable::TDescribeTableSettings().ClientTimeout(Request.RequestTimeout)), 0, id);
            break;
        case EKind::DescribeTopic:
            Send(YdbProxy, new TEvYdbProxy::TEvDescribeTopicRequest(req.SrcPath,
                NYdb::NTopic::TDescribeTopicSettings().ClientTimeout(Request.RequestTimeout)), 0, id);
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
        SendPending();
        return req;
    }

    void SendPending() {
        while (!Pending.empty() && Inflight.size() < Max<ui32>(Request.MaxInflight, 1)) {
            auto next = std::move(Pending.front());
            Pending.pop_front();
            SendRequest(std::move(next));
        }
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
        if (req->Kind == EKind::DescribeDatabase || req->Kind == EKind::DescribeSysDir) {
            if (!result.IsSuccess() && MaybeRetry(*req, result)) {
                return;
            }
            const auto& expected = req->Recheck ? Result->SourceDatabaseIdentity : Request.SourceDatabaseIdentity;
            if (req->Kind == EKind::DescribeSysDir) {
                if (result.IsSuccess()) {
                    const auto identity = CreatedAtIdentity(result.GetEntry());
                    return DatabaseIdentified(identity ? TString(SysDirPrefix) + identity : TString(), *req);
                }
                // A missing .sys is an answer; anything else leaves the database unidentified.
                IdentityUnanswered |= result.GetStatus() != NYdb::EStatus::SCHEME_ERROR;
                return DatabaseIdentified({}, *req);
            }
            if (!result.IsSuccess() && (expected || req->Recheck)) {
                return Fail(TStringBuilder() << "Cannot describe source database " << req->SrcPath << ": " << StatusString(result));
            }
            if (!req->Recheck) {
                if (result.IsSuccess() && result.GetEntry().Version) {
                    Result->Version = *result.GetEntry().Version;
                } else {
                    YDB_LOG_INFO("Source database version unavailable, walking",
                        {"database", req->SrcPath},
                        {"status", StatusString(result)});
                }
            }
            if (!result.IsSuccess()) {
                IdentityUnanswered = true;
                return DatabaseIdentified({}, *req);
            }
            const auto identity = CreatedAtIdentity(result.GetEntry());
            // A tenant root has no plan step: its .sys, made by the tenant, stays the identity even once the root gets one.
            if (expected ? expected.StartsWith(SysDirPrefix) : !identity) {
                return SendRequest(TRequest{.Kind = EKind::DescribeSysDir, .SrcPath = ChildOf(req->SrcPath, ".sys"),
                    .Recheck = req->Recheck});
            }
            return DatabaseIdentified(identity, *req);
        }
        if (req->Kind == EKind::DescribeRoot) {
            if (!result.IsSuccess()) {
                if (MaybeRetry(*req, result)) {
                    return;
                }
                return Fail(TStringBuilder() << "Cannot describe root " << req->SrcPath << ": " << StatusString(result));
            }
            const auto identity = CreatedAtIdentity(result.GetEntry());
            if (req->Recheck) {
                const auto known = Result->SourceRootIdentities.Value(req->SrcPath, TString());
                if (identity != known) {
                    return FailMismatch(TStringBuilder() << "Source root identity changed" << RecheckSuffix() << ": "
                        << req->SrcPath << " was created at " << known << ", now at " << (identity ? identity : "unknown"));
                }
                return MaybeDone();
            }
            // The scope root also vouches for the listings below it.
            if (const auto* known = Request.SourceRootIdentities.FindPtr(req->SrcPath); known && *known != identity) {
                return FailMismatch(TStringBuilder() << "Source root identity changed: " << req->SrcPath
                    << " was created at " << *known << ", now at " << (identity ? identity : "unknown"));
            }
            const auto database = CanonizePath(Request.SourceDatabase);
            const auto& databaseIdentity = Result->SourceDatabaseIdentity;
            // An empty root identity is a mismatch too: it would leave the database listing unchecked.
            if (req->SrcPath == database && databaseIdentity && !databaseIdentity.StartsWith(SysDirPrefix)
                && identity != databaseIdentity)
            {
                return FailMismatch(TStringBuilder() << "Source root " << req->SrcPath << " is not the described database: "
                    << IdentityChange(databaseIdentity, identity));
            }
            if (!PinDir(req->SrcPath, identity)) {
                return;
            }
            if (identity) {
                Result->SourceRootIdentities[req->SrcPath] = identity;
            }
            switch (result.GetEntry().Type) {
            case NYdb::NScheme::ESchemeEntryType::SubDomain:
                if (req->SrcPath != CanonizePath(Request.SourceDatabase)) {
                    // Another database has a counter of its own.
                    Result->VersionCoversScope = false;
                }
                [[fallthrough]];
            case NYdb::NScheme::ESchemeEntryType::Directory:
                if (NeedsAnchor(req->SrcPath, identity)) {
                    // A root identity is stored only once listings tie it to the database's.
                    if (!databaseIdentity.StartsWith(SysDirPrefix) && !PinDir(database, databaseIdentity)) {
                        return;
                    }
                    ListAncestor(database, req->SrcPath);
                    if (FailedError) {
                        return;
                    }
                } else {
                    ListDirectory(req->SrcPath);
                }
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
            } else if (!FailsReplicationOnObjectError()) {
                return Unchecked(*req, result);
            }
            // Strict keeps the old handling: not known to be gone, the round goes on.
        } else if (!IsKind(result.GetEntry().Type, req->ObjectKind)) {
            // Another kind of object took the path: the known one is gone.
            gone = true;
        }
        YDB_LOG_DEBUG("Known object checked",
            {"path", req->SrcPath},
            {"kind", req->ObjectKind},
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
        if (req->Kind == EKind::ConfirmListed) {
            return ConfirmListed(*req, result);
        }
        if (req->Kind == EKind::ListAncestor) {
            return AncestorListed(*req, result);
        }
        if (!result.IsSuccess()) {
            if (MaybeRetry(*req, result)) {
                return;
            }
            return Fail(TStringBuilder() << "Cannot list " << req->SrcPath << ": " << StatusString(result));
        }
        if (!CheckListing(req->SrcPath, result)) {
            return;
        }

        for (const auto& child : result.GetChildren()) {
            if (NNaming::IsInternalName(child.Name)) {
                continue;
            }
            const auto src = ChildOf(req->SrcPath, child.Name);
            const auto dst = *MapToDst(src);
            switch (child.Type) {
            case NYdb::NScheme::ESchemeEntryType::Directory:
                if (!PinDir(src, CreatedAtIdentity(child))) {
                    return;
                }
                ListDirectory(src);
                break;
            case NYdb::NScheme::ESchemeEntryType::Table: {
                if (!SeenObjects.insert(src).second) {
                    break;
                }
                const auto& table = AddSeen(TReplication::ETargetKind::Table, src, dst, child);
                const bool known = Known.contains(std::make_pair(table.SrcPath, table.Identity));
                const auto stream = known || IsUnidentified(src) ? ExpectedStreams.Value(src, TString()) : TString();
                if (table.Finished && (!known || stream)) {
                    SendRequest(TRequest{.Kind = EKind::DescribeTable, .SrcPath = src, .DstPath = dst,
                        .ObjectIdx = Result->Objects.size() - 1, .ListedStep = child.CreatedAt.PlanStep,
                        .ExpectedStream = stream});
                } else if (stream && !Result->UndescribedFollowed) {
                    Result->UndescribedFollowed = src;
                }
                break;
            }
            case NYdb::NScheme::ESchemeEntryType::Topic:
            case NYdb::NScheme::ESchemeEntryType::PqGroup: {
                if (!Request.FollowTopics) {
                    Result->NotReplicatedObjects.push_back({src, "Topics are not followed", true});
                    break;
                }
                // A legacy mirror is still described: the round may adopt it, but joins nothing new.
                if (!Request.JoinNewTopics && !Known.contains(std::make_pair(src, ToString(child.CreatedAt.TxId)))
                    && !Request.LegacyTopics.contains(src) && !(IsUnidentified(src) && ExpectedStreams.contains(src)))
                {
                    if (KnownKinds.contains(src)) {
                        // The listing shows a new creation at a followed path: retire the old target, join nothing.
                        ReplacedPaths.insert(src);
                    }
                    Result->NotReplicatedObjects.push_back({src, "Topic replication is not enabled", true});
                    break;
                }
                if (MirrorError) {
                    YDB_LOG_INFO("Topic not replicated",
                        {"path", src},
                        {"reason", MirrorError});
                    Result->NotReplicatedObjects.push_back({src, MirrorError, true});
                    break;
                }
                if (!SeenObjects.insert(src).second) {
                    break;
                }
                const auto& topic = AddSeen(TReplication::ETargetKind::Topic, src, dst, child);
                if (topic.Finished) {
                    const bool known = Known.contains(std::make_pair(src, topic.Identity));
                    SendRequest(TRequest{.Kind = EKind::DescribeTopic, .SrcPath = src, .DstPath = dst,
                        .ObjectIdx = Result->Objects.size() - 1, .ObjectKind = TReplication::ETargetKind::Topic,
                        .ListedStep = child.CreatedAt.PlanStep,
                        .ExpectedStream = known || IsUnidentified(src)
                            ? ExpectedStreams.Value(src, TString()) : TString()});
                } else if (Known.contains(std::make_pair(src, topic.Identity)) && !Result->UndescribedFollowed) {
                    Result->UndescribedFollowed = src;
                }
                break;
            }
            default:
                // A nested database (SubDomain) is not entered.
                Result->NotReplicatedObjects.push_back({src, child.Type == NYdb::NScheme::ESchemeEntryType::SubDomain
                    ? "Nested database is not entered" : "Path type is not replicated"});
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
        if (req->Kind == EKind::CheckScan) {
            if (result.IsSuccess() && AnyOf(result.GetTableDescription().GetChangefeedDescriptions(), [&](const auto& cf) {
                return cf.GetName() == req->StreamName && cf.GetState() == NYdb::NTable::EChangefeedState::Enabled;
            })) {
                Result->ScanDone.push_back(req->TargetId);
            }
            return MaybeDone();
        }
        Y_ABORT_UNLESS(req->ObjectIdx < Result->Objects.size());
        if (req->ExpectedStream) {
            return TableStreamChecked(*req, result);
        }
        if (result.GetStatus() == NYdb::EStatus::SCHEME_ERROR) {
            return Vanished(*req);
        }
        if (!result.IsSuccess()) {
            if (MaybeRetry(*req, result)) {
                return;
            }
            if (IsRetryableError(result) && !FailsReplicationOnObjectError()) {
                return Undescribed(*req, result);
            }
            return Fail(TStringBuilder() << "Cannot describe table " << req->SrcPath << ": " << StatusString(result));
        }

        const auto& description = result.GetTableDescription();
        if (const auto index = FindBuildingIndex(description)) {
            // Joined now, the destination index would be ready before its data: the join waits for a later round.
            YDB_LOG_INFO("Table join deferred, source index is building",
                {"path", req->SrcPath},
                {"index", index});
            Result->Objects[req->ObjectIdx].Issue = TStringBuilder() << "Waiting for source index build: " << index;
            return MaybeDone();
        }
        auto& table = Result->Objects[req->ObjectIdx];
        table.Targets = ExpandTableTargets(req->SrcPath, req->DstPath, description);
        for (const auto& changefeed : description.GetChangefeedDescriptions()) {
            table.Streams.emplace_back(changefeed.GetName());
        }
        for (const auto& index : description.GetIndexDescriptions()) {
            table.Indexes.emplace_back(index.GetIndexName());
        }
        MaybeDone();
    }

    // A followed table proves the source only with the changefeed the controller made on it.
    void TableStreamChecked(TRequest& req, const NYdb::NTable::TDescribeTableResult& result) {
        if (!result.IsSuccess() && result.GetStatus() != NYdb::EStatus::SCHEME_ERROR && MaybeRetry(req, result)) {
            return;
        }
        if (!result.IsSuccess()) {
            return StreamUnverified(req);
        }
        // TxIds repeat across databases: the changefeed counts only on the listed creation.
        const auto& created = NYdb::TProtoAccessor::GetProto(result.GetTableDescription()).self().created_at();
        if (created.tx_id()
            && (ToString(created.tx_id()) != Result->Objects[req.ObjectIdx].Identity || created.plan_step() != req.ListedStep))
        {
            YDB_LOG_INFO("Table identity differs between listing and describe",
                {"path", req.SrcPath},
                {"listed", TStringBuilder() << req.ListedStep << ':' << Result->Objects[req.ObjectIdx].Identity},
                {"described", TStringBuilder() << created.plan_step() << ':' << created.tx_id()});
            req.Disputed = true;
            if (req.Backoff.HasMore()) {
                const ui64 id = NextId++;
                Schedule(req.Backoff.Next(), new TEvents::TEvWakeup((id << 1) | 1));
                Waiting.emplace(id, std::move(req));
                return;
            }
            KeepUndescribed(req);
        } else if (!AnyOf(result.GetTableDescription().GetChangefeedDescriptions(), [&](const auto& changefeed) {
            return changefeed.GetName() == req.ExpectedStream;
        })) {
            NoteMissingStream(req, "changefeed");
        } else {
            Result->Objects[req.ObjectIdx].StreamVerified = true;
        }
        MaybeDone();
    }

    void StreamUnverified(const TRequest& req) {
        if (req.Disputed && !Result->DisputedCreation) {
            Result->DisputedCreation = req.SrcPath;
        }
        if (!Result->UndescribedFollowed) {
            Result->UndescribedFollowed = req.SrcPath;
        }
        MaybeDone();
    }

    // A followed object adopted without an identity: only its stream can tie it to the listed one.
    bool IsUnidentified(const TString& src) const {
        return Known.contains(std::make_pair(src, TString()));
    }

    void NoteMissingStream(const TRequest& req, TStringBuf noun) {
        Result->Objects[req.ObjectIdx].MissingStream = TStringBuilder() << req.SrcPath << " lacks " << noun << ' ' << req.ExpectedStream;
    }

    void Handle(TEvYdbProxy::TEvDescribeTopicResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        auto req = TakeRequest(ev->Cookie);
        if (!req) {
            return;
        }

        const auto& result = ev->Get()->Result;
        Y_ABORT_UNLESS(req->ObjectIdx < Result->Objects.size());
        if (result.GetStatus() == NYdb::EStatus::SCHEME_ERROR) {
            // Gone, or not describable by this account: one fresh listing per directory tells the two apart.
            req->Error = StatusString(result);
            const TString parent(ExtractParent(req->SrcPath));
            ConfirmQueue[parent].push_back(std::move(*req));
            return MaybeDone();
        }
        if (!result.IsSuccess()) {
            if (MaybeRetry(*req, result)) {
                return;
            }
            if (IsRetryableError(result) && !FailsReplicationOnObjectError()) {
                return Undescribed(*req, result);
            }
            return Fail(TStringBuilder() << "Cannot describe topic " << req->SrcPath << ": " << StatusString(result));
        }

        const auto& description = result.GetTopicDescription();
        // Listing and describe disagree on the topic (a stale side, or another database: TxIds repeat there, steps differ).
        if (const auto& created = description.GetCreationTimestamp(); created.TxId
            && (ToString(created.TxId) != Result->Objects[req->ObjectIdx].Identity || created.PlanStep != req->ListedStep))
        {
            YDB_LOG_INFO("Topic identity differs between listing and describe",
                {"path", req->SrcPath},
                {"listed", TStringBuilder() << req->ListedStep << ':' << Result->Objects[req->ObjectIdx].Identity},
                {"described", TStringBuilder() << created.PlanStep << ':' << created.TxId});
            req->Disputed = true;
            if (req->Backoff.HasMore()) {
                const ui64 id = NextId++;
                Schedule(req->Backoff.Next(), new TEvents::TEvWakeup((id << 1) | 1));
                Waiting.emplace(id, std::move(*req));
                return;
            }
            if (const auto& topic = Result->Objects[req->ObjectIdx];
                Known.contains(std::make_pair(topic.SrcPath, topic.Identity)) || req->ExpectedStream)
            {
                KeepUndescribed(*req);
                return MaybeDone();
            }
            // Left out of this round; the round is not a full walk, so the next poll walks again.
            return Vanished(*req);
        }
        auto& topic = Result->Objects[req->ObjectIdx];
        const bool known = Known.contains(std::make_pair(topic.SrcPath, topic.Identity));
        const bool newTopic = !known && !Request.LegacyTopics.contains(topic.SrcPath);
        if (req->ExpectedStream) {
            TVector<TString> consumers;
            for (const auto& consumer : description.GetConsumers()) {
                consumers.emplace_back(consumer.GetConsumerName());
            }
            const auto marked = description.GetAttributes().find("_ydb_replication_consumer");
            if (!IsTopicConsumerListed(consumers, marked != description.GetAttributes().end() ? TString(marked->second) : TString(),
                req->ExpectedStream))
            {
                NoteMissingStream(*req, "consumer");
                if (!Request.JoinNewTopics && IsUnidentified(req->SrcPath)) {
                    // Not the mirror: retired like a replacement the listing skipped.
                    ReplacedPaths.insert(req->SrcPath);
                    Ineligible.insert(req->ObjectIdx);
                    SeenObjects.erase(req->SrcPath);
                    Result->NotReplicated.push_back(req->SrcPath);
                    return MaybeDone();
                }
            } else {
                Result->Objects[req->ObjectIdx].StreamVerified = true;
            }
        }
        auto error = CheckTopic(Request.RowConsistency, description);
        const auto& partitions = description.GetPartitions();
        // Only roots are provisioned by the controller. The mirror recreates children by replaying splits.
        ui32 rootPartitions = 0;
        for (const auto& partition : partitions) {
            if (error) {
                break;
            }
            const auto parents = partition.GetParentPartitionIds().size();
            if (partition.GetPartitionId() >= partitions.size()) {
                error = "Topic replication requires contiguous partition IDs";
            } else if (parents == 0) {
                ++rootPartitions;
            } else if (parents > 1) {
                error = "Topic replication does not follow partition merges";
            } else if (!AppData()->FeatureFlags.GetEnableMirroredTopicSplitMerge()) {
                error = "Topic split replay is disabled";
            }
        }
        if (error) {
            YDB_LOG_INFO("Topic not replicated",
                {"path", req->SrcPath},
                {"reason", error});
            if (newTopic) {
                if (KnownKinds.contains(topic.SrcPath)) {
                    // A replacement of a known object: the known one is gone, whatever now stands at its path.
                    ReplacedPaths.insert(topic.SrcPath);
                }
                // A known path is still checked: a topic where a table was is the table gone.
                Ineligible.insert(req->ObjectIdx);
                SeenObjects.erase(req->SrcPath);
                Result->NotReplicatedObjects.push_back({req->SrcPath, error, true});
                return MaybeDone();
            }
            topic.Issue = error;
            if (known) {
                return MaybeDone();
            }
            // A legacy mirror: described in full so that adoption can classify it.
        }

        topic.PartitionCount = rootPartitions;
        // Active and legacy targets may already own the consumer. Only a new topic waits for a free name.
        if (newTopic) {
            topic.Issue = CheckTopicConsumer(description, Request.ConsumerName);
            if (topic.Issue) {
                return MaybeDone();
            }
        }

        topic.Streams.clear();
        for (const auto& consumer : description.GetConsumers()) {
            topic.Streams.emplace_back(consumer.GetConsumerName());
        }
        const auto& attrs = description.GetAttributes();
        const auto marked = attrs.find("_ydb_replication_consumer");
        topic.ReplicationConsumer = marked != attrs.end() ? TString(marked->second) : TString();
        topic.Targets.clear();
        topic.Targets.emplace_back(TReplication::ETargetKind::Topic,
            std::make_shared<TTargetTopic::TTopicConfig>(req->SrcPath, req->DstPath));
        MaybeDone();
    }

    // "<db>[/.sys] was created at X, now at Y"
    TString IdentityChange(const TString& was, const TString& now) const {
        const auto database = CanonizePath(Request.SourceDatabase);
        auto value = [](const TString& identity) {
            if (!identity) {
                return TString("unknown");
            }
            return identity.StartsWith(SysDirPrefix) ? identity.substr(SysDirPrefix.size()) : identity;
        };
        return TStringBuilder() << (was.StartsWith(SysDirPrefix) ? ChildOf(database, ".sys") : database)
            << " was created at " << value(was) << ", now at " << value(now);
    }

    TStringBuf RecheckSuffix() const {
        return Request.VerifyOnly ? "" : " during the walk";
    }

    void FailMismatch(const TString& error) {
        SourceMismatch = true;
        Fail(error);
    }

    void DatabaseIdentified(const TString& identity, const TRequest& req) {
        if (req.Recheck) {
            if (identity != Result->SourceDatabaseIdentity) {
                return FailMismatch(TStringBuilder() << "Source database identity changed" << RecheckSuffix() << ": "
                    << IdentityChange(Result->SourceDatabaseIdentity, identity));
            }
            return MaybeDone();
        }
        Result->SourceDatabaseIdentity = identity;
        if (Request.SourceDatabaseIdentity && identity != Request.SourceDatabaseIdentity) {
            // Another database answers at the same endpoint and path: its objects are not ours.
            return FailMismatch(TStringBuilder() << "Source database identity changed: "
                << IdentityChange(Request.SourceDatabaseIdentity, identity));
        }
        // A new identity is stored only after a walk that checked the stored roots.
        const bool newIdentity = identity && !Request.SourceDatabaseIdentity;
        const bool throttled = !Request.VersionWalkAllowed && Request.KnownVersion;
        if (!Request.WalkDue && !newIdentity && Result->Version && (Result->Version == Request.KnownVersion || throttled)) {
            // Nothing visible changed since the last walk, or a change waits for the throttle; it is not stored.
            Result->Walked = false;
            YDB_LOG_DEBUG("Schema round skipped the walk",
                {"roundId", RoundId},
                {"version", *Result->Version},
                {"knownVersion", *Request.KnownVersion});
            Result->Version = Request.KnownVersion;
            Checking = WalkSkipped = true;
            return MaybeDone();
        }
        StartWalk();
    }

    // The walk counts only if the identity it started with still answers: a switch during it discards the round.
    bool StartRecheck() {
        if (Result->SourceDatabaseIdentity) {
            SendRequest(TRequest{.Kind = EKind::DescribeDatabase, .SrcPath = CanonizePath(Request.SourceDatabase),
                .Recheck = true});
        }
        for (const auto& [src, dst] : Roots) {
            // A walk checked its roots and listings already; a check-only round has only these.
            if ((!Result->SourceDatabaseIdentity || Request.VerifyOnly) && Result->SourceRootIdentities.contains(src)) {
                SendRequest(TRequest{.Kind = EKind::DescribeRoot, .SrcPath = src, .DstPath = dst, .Recheck = true});
            }
        }
        return !Inflight.empty() || !Pending.empty();
    }

    // Each listing must come from the directory the walk reached: one served by another database authorizes nothing.
    bool CheckListing(const TString& path, const NYdb::NScheme::TListDirectoryResult& result) {
        if (const auto expected = DirIdentities.Value(path, TString())) {
            const auto listed = CreatedAtIdentity(result.GetEntry());
            if (listed != expected) {
                FailMismatch(TStringBuilder() << "Source listing of " << path << " is from another database: created at "
                    << expected << ", listed at " << (listed ? listed : "unknown"));
                return false;
            }
        }
        // The database's .sys child carries its identity when that came from .sys.
        const auto& identity = Result->SourceDatabaseIdentity;
        if (path != CanonizePath(Request.SourceDatabase) || !identity.StartsWith(SysDirPrefix)) {
            return true;
        }
        TString listed;
        for (const auto& child : result.GetChildren()) {
            if (child.Name == ".sys") {
                listed = TString(SysDirPrefix) + CreatedAtIdentity(child);
            }
        }
        if (listed != identity) {
            FailMismatch(TStringBuilder() << "Source listing of " << path << " is from another database: "
                << IdentityChange(identity, listed));
            return false;
        }
        return true;
    }

    // A scope root below the database, with no stored pair of identities, is tied to the database by listings.
    bool NeedsAnchor(const TString& root, const TString& identity) const {
        const auto database = CanonizePath(Request.SourceDatabase);
        return identity && Result->SourceDatabaseIdentity && root.StartsWith(database + "/")
            && (!Request.SourceDatabaseIdentity || !Request.SourceRootIdentities.contains(root));
    }

    // Every answer about a directory must agree: the first one recorded does not win.
    bool PinDir(const TString& path, const TString& identity) {
        if (!identity) {
            return true;
        }
        auto [it, inserted] = DirIdentities.emplace(path, identity);
        if (!inserted && it->second && it->second != identity) {
            FailMismatch(TStringBuilder() << "Source directory " << path << " answered as created at " << it->second
                << " and at " << identity);
            return false;
        }
        it->second = identity;
        return true;
    }

    // Lists from the database down to the scope root; each directory is listed once a round for all roots below it.
    void ListAncestor(const TString& path, const TString& root) {
        if (const auto* children = AncestorListings.FindPtr(path)) {
            return AncestorStep(path, root, *children);
        }
        auto& waiting = AncestorWaiters[path];
        waiting.push_back(root);
        if (waiting.size() == 1) {
            SendRequest(TRequest{.Kind = EKind::ListAncestor, .SrcPath = path});
        }
    }

    void AncestorListed(TRequest& req, const NYdb::NScheme::TListDirectoryResult& result) {
        if (!result.IsSuccess()) {
            if (MaybeRetry(req, result)) {
                return;
            }
            TStringBuilder error;
            error << "Cannot list " << req.SrcPath << " to check source root " << AncestorWaiters[req.SrcPath].front()
                << ": " << StatusString(result);
            // No other answer ties the root to the database without opening the check to another one.
            if (result.GetStatus() == NYdb::EStatus::UNAUTHORIZED || result.GetStatus() == NYdb::EStatus::SCHEME_ERROR) {
                error << ". Source root check needs DescribeSchema on " << req.SrcPath;
            }
            return Fail(error);
        }
        if (!CheckListing(req.SrcPath, result)) {
            return;
        }
        auto& children = AncestorListings[req.SrcPath];
        for (const auto& child : result.GetChildren()) {
            children[TString(child.Name)] = CreatedAtIdentity(child);
        }
        const auto roots = std::move(AncestorWaiters[req.SrcPath]);
        AncestorWaiters.erase(req.SrcPath);
        for (const auto& root : roots) {
            AncestorStep(req.SrcPath, root, children);
            if (FailedError) {
                return;
            }
        }
        MaybeDone();
    }

    // Each listing is checked by the one above it; the root's entry must be the root the walk described.
    void AncestorStep(const TString& path, const TString& root, const THashMap<TString, TString>& children) {
        const TString name(TStringBuf(root).substr(path.size() + 1).Before('/'));
        const auto next = ChildOf(path, name);
        const auto listed = children.Value(name, TString());
        if (next != root) {
            if (!listed) {
                return Fail(TStringBuilder() << "Cannot tie source root " << root << " to database "
                    << CanonizePath(Request.SourceDatabase) << ": " << next << " is not listed with a creation step");
            }
            if (!PinDir(next, listed)) {
                return;
            }
            return ListAncestor(next, root);
        }
        const auto described = Result->SourceRootIdentities.Value(root, TString());
        if (listed != described) {
            return FailMismatch(TStringBuilder() << "Source root " << root << " is not in the described database: "
                << "described at " << described << ", listed at " << (listed ? listed : "unknown"));
        }
        ListDirectory(root);
    }

    // A database root has TxId 1 everywhere, so the plan step tells clusters apart; a tenant root has none.
    static TString CreatedAtIdentity(const NYdb::NScheme::TSchemeEntry& entry) {
        if (!entry.CreatedAt.PlanStep) {
            return {};
        }
        return TStringBuilder() << entry.CreatedAt.PlanStep << ':' << entry.CreatedAt.TxId;
    }

    const TResult::TSeenObject& AddSeen(TReplication::ETargetKind kind, const TString& src, const TString& dst,
            const NYdb::NScheme::TSchemeEntry& entry)
    {
        auto& seen = Result->Objects.emplace_back();
        seen.Kind = kind;
        seen.SrcPath = src;
        seen.DstPath = dst;
        seen.Identity = ToString(entry.CreatedAt.TxId);
        seen.Finished = entry.CreatedAt.PlanStep != 0;
        return seen;
    }

    void StartConfirmations() {
        for (auto& [parent, batch] : ConfirmQueue) {
            ConfirmBatches[parent] = std::move(batch);
            SendRequest(TRequest{.Kind = EKind::ConfirmListed, .SrcPath = parent});
        }
        ConfirmQueue.clear();
    }

    void ConfirmListed(TRequest& req, const NYdb::NScheme::TListDirectoryResult& result) {
        if (!result.IsSuccess()) {
            if (MaybeRetry(req, result)) {
                return;
            }
            return Fail(TStringBuilder() << "Cannot list " << req.SrcPath << ": " << StatusString(result));
        }
        if (!CheckListing(req.SrcPath, result)) {
            return;
        }
        THashMap<TString, const NYdb::NScheme::TSchemeEntry*> entries;
        for (const auto& child : result.GetChildren()) {
            entries.emplace(ChildOf(req.SrcPath, child.Name), &child);
        }
        for (const auto& failed : ConfirmBatches[req.SrcPath]) {
            ConfirmOne(failed, entries.Value(failed.SrcPath, nullptr));
        }
        ConfirmBatches.erase(req.SrcPath);
        MaybeDone();
    }

    // The fresh listing decides whether the topic the walk listed is still the one at its path.
    void ConfirmOne(const TRequest& failed, const NYdb::NScheme::TSchemeEntry* entry) {
        auto& topic = Result->Objects[failed.ObjectIdx];
        const bool same = entry && IsKind(entry->Type, TReplication::ETargetKind::Topic)
            && ToString(entry->CreatedAt.TxId) == topic.Identity;
        if (!same) {
            YDB_LOG_DEBUG("Topic vanished before describe",
                {"path", failed.SrcPath});
            if (entry && Known.contains(std::make_pair(topic.SrcPath, topic.Identity))) {
                // The followed topic is gone and something else stands at its path.
                ReplacedPaths.insert(topic.SrcPath);
            }
            VanishedObjects.insert(failed.ObjectIdx);
            SeenObjects.erase(failed.SrcPath);
            return;
        }
        // Still listed as the same topic: this account cannot describe it.
        YDB_LOG_WARN("Topic cannot be described",
            {"path", failed.SrcPath},
            {"error", failed.Error});
        if (Known.contains(std::make_pair(topic.SrcPath, topic.Identity)) || failed.ExpectedStream) {
            // An error has no creation step to tie it to the listed topic: never fail a followed topic on it.
            if (failed.Backoff.HasMore()) {
                auto retry = failed;
                retry.Error.clear();
                const ui64 id = NextId++;
                Schedule(retry.Backoff.Next(), new TEvents::TEvWakeup((id << 1) | 1));
                Waiting.emplace(id, std::move(retry));
                return;
            }
            return KeepUndescribed(failed);
        }
        if (KnownKinds.contains(topic.SrcPath)) {
            // Both listings agree on a replacement of a known object: the known one is gone.
            ReplacedPaths.insert(topic.SrcPath);
        }
        Ineligible.insert(failed.ObjectIdx);
        SeenObjects.erase(failed.SrcPath);
        Result->NotReplicatedObjects.push_back({failed.SrcPath, TStringBuilder() << "Cannot describe topic: " << failed.Error, true});
    }

    // Still listed by the verified source, so not gone; its partitions stay undecided and the next poll walks again.
    void KeepUndescribed(const TRequest& req) {
        Result->Objects[req.ObjectIdx].Targets.clear();
        Result->Objects[req.ObjectIdx].Undescribed = true;
        Partial = true;
        if (req.Disputed && !Result->DisputedCreation) {
            Result->DisputedCreation = req.SrcPath;
        }
        if (!Result->UndescribedFollowed) {
            Result->UndescribedFollowed = req.SrcPath;
        }
    }

    void Vanished(const TRequest& req) {
        // Dropped after the listing: as if listed a moment later.
        YDB_LOG_DEBUG("Object vanished before describe",
            {"path", req.SrcPath});
        VanishedObjects.insert(req.ObjectIdx);
        SeenObjects.erase(req.SrcPath);
        MaybeDone();
    }

    // Kept without targets, so its row stays; the round is not a full walk, so the next poll walks again.
    void Undescribed(const TRequest& req, const NYdb::TStatus& status) {
        YDB_LOG_WARN("Object not described this round",
            {"path", req.SrcPath},
            {"status", StatusString(status)});
        Partial = true;
        if (!Result->Error) {
            Result->Error = TStringBuilder() << "Cannot describe " << req.SrcPath << ": " << StatusString(status);
        }
        Result->Objects[req.ObjectIdx].Undescribed = true;
        if (const auto& seen = Result->Objects[req.ObjectIdx];
            Known.contains(std::make_pair(seen.SrcPath, seen.Identity)) || req.ExpectedStream)
        {
            KeepUndescribed(req); // no source identity is adopted on it; an unchecked stream defers the adoption too
        } else if (KnownKinds.contains(seen.SrcPath)) {
            // Only the listing says the known object was replaced: it may be stale, so decide nothing this round.
            VanishedObjects.insert(req.ObjectIdx);
            SeenObjects.erase(req.SrcPath);
        }
        MaybeDone();
    }

    // Not known to be gone: the known object stays, the round is not a full walk and the next walk decides.
    void Unchecked(const TRequest& req, const NYdb::TStatus& status) {
        YDB_LOG_WARN("Known object not checked this round",
            {"path", req.SrcPath},
            {"status", StatusString(status)});
        Partial = true;
        if (!Result->Error) {
            Result->Error = TStringBuilder() << "Cannot check " << req.SrcPath << ": " << StatusString(status);
        }
        Result->Absent.push_back(TResult::TGoneCheck{.SrcPath = req.SrcPath, .Gone = false});
        MaybeDone();
    }

    static bool IsKind(NYdb::NScheme::ESchemeEntryType type, TReplication::ETargetKind kind) {
        switch (kind) {
        case TReplication::ETargetKind::Topic:
            return type == NYdb::NScheme::ESchemeEntryType::Topic || type == NYdb::NScheme::ESchemeEntryType::PqGroup;
        default:
            return type == NYdb::NScheme::ESchemeEntryType::Table;
        }
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        const ui64 tag = ev->Get()->Tag;
        if (tag == DestinationsTimeoutTag) {
            if (std::exchange(DescribingDestinations, false)) {
                YDB_LOG_INFO("Legacy destination describe timed out", {"roundId", RoundId});
                MaybeDone();
            }
            return;
        }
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
        if (it->second.Kind == EKind::CheckScan) {
            Inflight.erase(it);
            SendPending();
            return MaybeDone();
        }
        if ((it->second.Kind == EKind::DescribeDatabase || it->second.Kind == EKind::DescribeSysDir)
            && !it->second.Recheck && !Request.SourceDatabaseIdentity)
        {
            // The version is an optimisation: a source that does not answer it is walked.
            YDB_LOG_INFO("Source database describe timed out, walking",
                {"path", it->second.SrcPath});
            IdentityUnanswered = true;
            const auto req = std::move(it->second);
            Inflight.erase(it);
            return DatabaseIdentified({}, req);
        }
        if ((it->second.Kind == EKind::DescribeTable || it->second.Kind == EKind::DescribeTopic
                || it->second.Kind == EKind::CheckKnown)
            && !FailsReplicationOnObjectError())
        {
            // Handled like the SDK's own deadline reply, whichever comes first; the late one finds no request.
            auto req = TakeRequest(id);
            NYdb::NIssue::TIssues issues;
            issues.AddIssue("Request timeout");
            const NYdb::TStatus status(NYdb::EStatus::CLIENT_DEADLINE_EXCEEDED, std::move(issues));
            if (MaybeRetry(*req, status)) {
                return;
            }
            if (req->Kind == EKind::CheckKnown) {
                return Unchecked(*req, status);
            }
            if (req->Kind == EKind::DescribeTable && req->ExpectedStream) {
                return StreamUnverified(*req);
            }
            return Undescribed(*req, status);
        }
        const TString path = it->second.SrcPath;
        Inflight.erase(it); // its timer fired and its SDK call ends with it: nothing to wait for
        Fail(TStringBuilder() << "Request timeout: " << path);
    }

    void StartKnownChecks() {
        Checking = true;
        THashSet<TString> checked;
        for (const auto& [path, kind] : KnownKinds) {
            if (SeenObjects.contains(path) || !MapToDst(path) || !checked.insert(path).second) {
                continue;
            }
            if (ReplacedPaths.contains(path)) {
                Result->Absent.push_back(TResult::TGoneCheck{.SrcPath = path, .Gone = true});
                continue;
            }
            SendRequest(TRequest{.Kind = EKind::CheckKnown, .SrcPath = path, .ObjectKind = kind});
        }
    }

    void DescribeLegacyDestinations() {
        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = Request.Database;
        for (const auto& path : Request.LegacyDstPaths) {
            auto& entry = request->ResultSet.emplace_back();
            entry.Path = SplitPath(path);
            entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByPath;
            entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpTable;
        }
        DescribingDestinations = DestinationsDescribed = true;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
        Schedule(Request.RequestTimeout, new TEvents::TEvWakeup(DestinationsTimeoutTag));
    }

    // An entry that cannot be described stays unknown: its adoption waits for a round that can.
    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        if (!std::exchange(DescribingDestinations, false)) {
            return;
        }
        for (const auto& entry : ev->Get()->Request->ResultSet) {
            if (entry.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok
                || entry.Kind != NSchemeCache::TSchemeCacheNavigate::KindTable)
            {
                continue;
            }
            auto& indexes = DstIndexes[CanonizePath(entry.Path)];
            for (const auto& index : entry.Indexes) {
                indexes.push_back(index.GetName());
            }
        }
        MaybeDone();
    }

    void MaybeDone() {
        if (Inflight || Waiting || Pending || DescribingDestinations) {
            return;
        }
        if (ConfirmQueue) {
            StartConfirmations();
            if (Inflight) {
                return;
            }
        }
        if (!Checking) {
            StartKnownChecks();
            if (Inflight) {
                return;
            }
        }
        if (!WalkSkipped && IdentityUnanswered && !Result->SourceDatabaseIdentity && Result->SourceRootIdentities.empty()) {
            // Nothing tells this source from another database: its objects must not be applied.
            return Fail(TStringBuilder() << "Cannot identify source database " << CanonizePath(Request.SourceDatabase)
                << ": neither it, its .sys nor a scope root answered with a creation step");
        }
        if (!WalkSkipped && !Rechecked) {
            Rechecked = true;
            if (StartRecheck()) {
                return;
            }
        }
        if (Result->Walked && Request.LegacyDstPaths && !DestinationsDescribed) {
            // After the source walk: a stream Ready by now was Ready before its describe.
            return DescribeLegacyDestinations();
        }
        if (VanishedObjects || Partial) {
            // A scheme cache behind the listing reads as vanished: this round must not count as a full walk.
            Result->Version.reset();
            Result->VersionCoversScope = false;
            for (const auto idx : VanishedObjects) {
                Result->Indeterminate.insert(Result->Objects[idx].SrcPath);
            }
        }
        if (VanishedObjects || Ineligible) {
            TVector<TResult::TSeenObject> objects;
            for (size_t i = 0; i < Result->Objects.size(); ++i) {
                if (!VanishedObjects.contains(i) && !Ineligible.contains(i)) {
                    objects.push_back(std::move(Result->Objects[i]));
                }
            }
            Result->Objects = std::move(objects);
        }
        for (auto& object : Result->Objects) {
            if (const auto* indexes = DstIndexes.FindPtr(object.DstPath)) {
                object.DstIndexes = *indexes;
            }
        }
        Result->LegacyReadyStreams = Request.LegacyReadyStreams;
        YDB_LOG_INFO("Schema round completed",
            {"roundId", RoundId},
            {"objects", Result->Objects.size()},
            {"listedDirs", Result->ListedDirs.size()},
            {"absent", Result->Absent.size()});
        Send(Parent, Result.Release());
        PassAway();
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
        result->SourceMismatch = SourceMismatch;
        Send(Parent, result.Release());
        PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_TARGET_DISCOVERER;
    }

    explicit TSchemaPoller(const TActorId& parent, ui64 rid, ui64 roundId, const TActorId& proxy,
            TSchemaRoundRequest request)
        : Parent(parent)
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
            KnownKinds.emplace(CanonizePath(known.SrcPath), known.Kind);
            if (known.StreamName) {
                ExpectedStreams.emplace(CanonizePath(known.SrcPath), known.StreamName);
            }
        }
        if (Request.FollowTopics) {
            MirrorError = Request.TopicMirrorError;
        }
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        Become(&TThis::StateWork);
        if (!Request.Paths.empty()) {
            return Fail("Path-scoped rounds are not supported yet");
        }
        auto checks = Request.ScanChecks;
        SortBy(checks, [](const auto& check) { return check.TargetId; });
        std::rotate(checks.begin(), FindIf(checks, [&](const auto& check) {
            return check.TargetId > Request.ScanCheckAfter;
        }), checks.end());
        checks.resize(Min<size_t>(checks.size(), Max<ui32>(Request.MaxScanChecks, 1)));
        for (const auto& check : checks) {
            SendRequest(TRequest{.Kind = EKind::CheckScan, .SrcPath = check.SrcPath, .TargetId = check.TargetId,
                .StreamName = check.StreamName});
            Result->LastScanCheck = check.TargetId;
        }
        if (Request.VerifyOnly) {
            if (!Request.SourceDatabaseIdentity && Request.SourceRootIdentities.empty()) {
                // Nothing to check the source against: only a walk can establish its identity.
                return Fail("No stored source identity to verify: a walk must check the source first");
            }
            // The checks a walk ends with, against the stored identities.
            Result->Walked = false;
            Result->SourceDatabaseIdentity = Request.SourceDatabaseIdentity;
            Result->SourceRootIdentities = Request.SourceRootIdentities;
            Checking = true;
            return MaybeDone();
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
            hFunc(TEvYdbProxy::TEvDescribeTopicResponse, Handle);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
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
    THashMap<TString, TReplication::ETargetKind> KnownKinds;
    THashMap<TString, TString> ExpectedStreams; // by source path
    TString MirrorError;

    ui64 NextId = 1;
    THashMap<ui64, TRequest> Inflight;
    std::optional<TString> FailedError; // set: the round drains its live calls before it reports
    THashMap<ui64, TRequest> Waiting;
    THashSet<TString> QueuedDirs;
    TDeque<TRequest> Pending;
    THashSet<TString> SeenObjects;
    THashSet<size_t> VanishedObjects;
    THashSet<size_t> Ineligible;
    THashSet<TString> ReplacedPaths; // known objects replaced by an object this round skips
    THashMap<TString, TVector<TRequest>> ConfirmQueue; // failed topic describes by directory, not yet listed again
    THashMap<TString, TVector<TRequest>> ConfirmBatches; // the same, while their directory is listed again
    bool Checking = false;
    bool Partial = false; // an object was left undescribed
    bool Rechecked = false;
    bool WalkSkipped = false; // the version answered: nothing is listed or rechecked
    bool RootNotDirectory = false;
    static constexpr ui64 DestinationsTimeoutTag = 0; // request ids start at 1
    bool DescribingDestinations = false;
    bool DestinationsDescribed = false;
    THashMap<TString, TVector<TString>> DstIndexes; // legacy destinations by canonical path
    bool SourceMismatch = false;
    bool IdentityUnanswered = false; // a database or .sys describe gave no answer
    THashMap<TString, TString> DirIdentities; // the creation of each directory to list, as its parent showed it
    THashMap<TString, TVector<TString>> AncestorWaiters; // a directory being listed, and the roots below it
    THashMap<TString, THashMap<TString, TString>> AncestorListings; // a listed ancestor's children: name -> identity
    THolder<TResult> Result;

}; // TSchemaPoller

IActor* CreateSchemaPoller(const TActorId& parent, ui64 rid, ui64 roundId, const TActorId& proxy,
    TSchemaRoundRequest request)
{
    return new TSchemaPoller(parent, rid, roundId, proxy, std::move(request));
}

}
