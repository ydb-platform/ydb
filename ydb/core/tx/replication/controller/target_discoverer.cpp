#include "logging.h"
#include "private_events.h"
#include "target_discoverer.h"
#include "target_table.h"
#include "target_topic.h"
#include "target_transfer.h"
#include "topic_mirror.h"
#include "util.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/metrics_config.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
<<<<<<< HEAD
=======
#include <ydb/library/naming_conventions/scheme_object_names.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/src/library/persqueue/topic_parser_public/topic_parser.h>
>>>>>>> 6de15717e68 (add consumer name option to async replication)

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

<<<<<<< HEAD
=======
TVector<TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry> ExpandTableTargets(const TString& srcPath,
    const TString& dstPath, const NYdb::NTable::TTableDescription& desc)
{
    TVector<TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry> result;

    const auto& target = result.emplace_back(TReplication::ETargetKind::Table,
        std::make_shared<TTargetTable::TTableConfig>(srcPath, dstPath));
    YDB_LOG_INFO("Add target",
        {"srcPath", target.Config->GetSrcPath()},
        {"dstPath", target.Config->GetDstPath()},
        {"kind", target.Kind});

    for (const auto& index : desc.GetIndexDescriptions()) {
        const auto indexSrcPath = CanonizePath(ChildPath(SplitPath(srcPath),
            TString{index.GetIndexName()}));
        const auto indexDstPath = CanonizePath(ChildPath(SplitPath(dstPath),
            TString{index.GetIndexName()}));

        if (index.GetIndexType() != NYdb::NTable::EIndexType::GlobalAsync) {
            // Async indexes are maintained by the destination's own change exchange.
            // Other index types (fulltext, vector, json) are replicated as their impl
            // tables: their names are defined by the index type and its keys.
            const auto indexType = NTableIndex::TryConvertIndexType(index.GetIndexType(),
                AppData()->FeatureFlags.GetEnableCompactFulltextIndex());
            if (!indexType || !NTableIndex::HasReplicatedImplTables(*indexType)) {
                YDB_LOG_DEBUG("Skip target for local index",
                    {"path", indexSrcPath},
                    {"type", index.GetIndexType()});
                continue;
            }

            TVector<TString> indexColumns;
            for (const auto& column : index.GetIndexColumns()) {
                indexColumns.emplace_back(column.data(), column.size());
            }

            if (*indexType == NKikimrSchemeOp::EIndexTypeGlobal
                || *indexType == NKikimrSchemeOp::EIndexTypeGlobalUnique)
            {
                // Secondary indexes use the legacy scheme: src is the index, dst is its impl table.
                const auto& target = result.emplace_back(
                    TReplication::ETargetKind::IndexTable,
                    std::make_shared<TTargetIndexTable::TIndexTableConfig>(
                        indexSrcPath,
                        CanonizePath(TStringBuilder() << indexDstPath << '/' << NTableIndex::ImplTable),
                        false));
                YDB_LOG_INFO("Add target",
                    {"srcPath", target.Config->GetSrcPath()},
                    {"dstPath", target.Config->GetDstPath()},
                    {"kind", target.Kind});
                continue;
            }

            for (const auto implTable : NTableIndex::GetImplTables(*indexType, indexColumns)) {
                const auto& target = result.emplace_back(
                    TReplication::ETargetKind::IndexTable,
                    std::make_shared<TTargetIndexTable::TIndexTableConfig>(
                        CanonizePath(TStringBuilder() << indexSrcPath << '/' << implTable),
                        CanonizePath(TStringBuilder() << indexDstPath << '/' << implTable),
                        true));
                YDB_LOG_INFO("Add target",
                    {"srcPath", target.Config->GetSrcPath()},
                    {"dstPath", target.Config->GetDstPath()},
                    {"kind", target.Kind});
            }
        }
    }

    return result;
}

TString FindBuildingIndex(const NYdb::NTable::TTableDescription& desc) {
    THashSet<TString> building;
    for (const auto& index : NYdb::TProtoAccessor::GetProto(desc).indexes()) {
        if (index.status() == Ydb::Table::TableIndexDescription::STATUS_BUILDING) {
            building.insert(TString{index.name()});
        }
    }
    for (const auto& index : desc.GetIndexDescriptions()) {
        const TString name{index.GetIndexName()};
        if (!building.contains(name) || index.GetIndexType() == NYdb::NTable::EIndexType::GlobalAsync) {
            continue;
        }
        const auto indexType = NTableIndex::TryConvertIndexType(index.GetIndexType(),
            AppData()->FeatureFlags.GetEnableCompactFulltextIndex());
        if (indexType && NTableIndex::HasReplicatedImplTables(*indexType)) {
            return name;
        }
    }
    return {};
}

TString CheckTopic(bool rowConsistency, const NYdb::NTopic::TTopicDescription& description) {
    if (!rowConsistency) {
        return "Topic replication supports row consistency only";
    }
    if (description.GetPartitions().empty()) {
        return "Source topic has no partitions";
    }
    return {};
}

TString CheckTopicConsumer(const NYdb::NTopic::TTopicDescription& description, const TString& consumerName) {
    if (consumerName.empty()) {
        return {};
    }
    // Use the same canonical name as when assigning the stream name.
    const auto name = NPersQueue::ConvertNewConsumerName(consumerName);
    for (const auto& consumer : description.GetConsumers()) {
        if (NPersQueue::ConvertNewConsumerName(consumer.GetConsumerName()) == name) {
            return TStringBuilder() << "CONSUMER '" << consumerName
                << "' already exists in the source topic; replication must create its own consumer";
        }
    }
    return {};
}

>>>>>>> d841671bf08 (fix existing consumer case)
class TTargetDiscoverer: public TActorBootstrapped<TTargetDiscoverer> {
    void DescribePath(ui32 idx) {
        Y_ABORT_UNLESS(idx < Paths.size());
        Send(YdbProxy, new TEvYdbProxy::TEvDescribePathRequest(Paths.at(idx).first, {}), 0, idx);
        Pending.insert(idx);
    }

    TString CanonicalSourcePath(const TString& path) const {
        return CanonizePath(IsStartWithSlash(path) ? path
            : Config.GetSrcConnectionParams().GetDatabase() + "/" + path);
    }

    void DescribeTopicParent(ui32 idx) {
        const auto absolutePath = CanonicalSourcePath(Paths.at(idx).first);
        Send(YdbProxy, new TEvYdbProxy::TEvDescribePathRequest(TString(ExtractParent(absolutePath)), {}), 0, idx);
        TopicParents.insert(idx);
    }

    void Handle(TEvYdbProxy::TEvDescribePathResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        auto it = Pending.find(ev->Cookie);
        if (it == Pending.end()) {
            YDB_LOG_WARN("Unknown describe path response",
                {"cookie", ev->Cookie});
            return;
        }

        Y_ABORT_UNLESS(*it < Paths.size());
        const auto& path = Paths.at(*it);

        const bool isTopicParent = TopicParents.erase(*it);
        const auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            YDB_LOG_DEBUG("Describe path succeeded",
                {"path", path.first});

            const auto& entry = result.GetEntry();
            if (isTopicParent) {
                // DescribePath exposes a CDC stream as its hidden topic. Its parent is
                // a table; the hidden topic's parent is the stream, also exposed as Topic.
                if (!EqualToOneOf(entry.Type, NYdb::NScheme::ESchemeEntryType::Table,
                    NYdb::NScheme::ESchemeEntryType::Topic, NYdb::NScheme::ESchemeEntryType::PqGroup))
                {
                    return DescribeTopic(ev->Cookie);
                }
                return RejectTarget(ev->Cookie, "CDC topics cannot be replication sources");
            }
            switch (entry.Type) {
            case NYdb::NScheme::ESchemeEntryType::SubDomain:
            case NYdb::NScheme::ESchemeEntryType::Directory:
                if (IsReplication()) {
                    Pending.erase(it);
                    return ListDirectory(path);
                }
                break;
            case NYdb::NScheme::ESchemeEntryType::Table:
                if (IsReplication()) {
                    return DescribeTable(ev->Cookie);
                }
                break;
            case NYdb::NScheme::ESchemeEntryType::PqGroup:
            case NYdb::NScheme::ESchemeEntryType::Topic:
                if (IsReplication()) {
                    if (!TopicReplicationEnabled) {
                        return RejectTarget(ev->Cookie, "Topic replication is disabled by EnableTopicReplication");
                    }
                    return DescribeTopicParent(ev->Cookie);
                }
                if (IsTransfer()) {
                    return DescribeTopic(ev->Cookie);
                }
                break;
            default:
                break;
            }

            YDB_LOG_WARN("Unsupported entry type",
                {"path", path.first},
                {"type", entry.Type});

            return RejectTarget(ev->Cookie, TStringBuilder() << "Unsupported entry type: " << entry.Type);
        } else {
            YDB_LOG_ERROR("Describe path failed",
                {"path", path.first},
                {"status", result.GetStatus()},
                {"issues", result.GetIssues().ToOneLineString()},
                {"iteration", Backoff.GetIteration()});

            if (IsRetryableError(result, Backoff)) {
                return RetryDescribe(*it);
            } else {
                Failed.emplace_back(path.first, result);
            }
        }

        Pending.erase(it);
        MaybeReply();
    }

    void DescribeTable(ui32 idx) {
        Y_ABORT_UNLESS(idx < Paths.size());
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(Paths.at(idx).first, {}), 0, idx);
        Pending.insert(idx);
    }

    void Handle(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        auto it = Pending.find(ev->Cookie);
        if (it == Pending.end()) {
            YDB_LOG_WARN("Unknown describe table response",
                {"cookie", ev->Cookie});
            return;
        }

        Y_ABORT_UNLESS(*it < Paths.size());
        const auto& path = Paths.at(*it);

        const auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            YDB_LOG_DEBUG("Describe table succeeded",
                {"path", path.first});

            const auto& target = ToAdd.emplace_back(TReplication::ETargetKind::Table,
                std::make_shared<TTargetTable::TTableConfig>(path.first, path.second));
            YDB_LOG_INFO("Add target",
                {"srcPath", target.Config->GetSrcPath()},
                {"dstPath", target.Config->GetDstPath()},
                {"kind", target.Kind});

            for (const auto& index : result.GetTableDescription().GetIndexDescriptions()) {
                const auto indexSrcPath = CanonizePath(ChildPath(SplitPath(path.first),
                    TString{index.GetIndexName()}));
                const auto indexDstPath = CanonizePath(ChildPath(SplitPath(path.second),
                    TString{index.GetIndexName()}));

                if (index.GetIndexType() != NYdb::NTable::EIndexType::GlobalAsync) {
                    // Async indexes are maintained by the destination's own change exchange.
                    // Other index types (fulltext, vector, json) are replicated as their impl
                    // tables: their names are defined by the index type and its keys.
                    const auto indexType = NTableIndex::TryConvertIndexType(index.GetIndexType(),
                        AppData()->FeatureFlags.GetEnableCompactFulltextIndex());
                    if (!indexType || !NTableIndex::HasReplicatedImplTables(*indexType)) {
                        YDB_LOG_DEBUG("Skip target for local index",
                            {"path", indexSrcPath},
                            {"type", index.GetIndexType()});
                        continue;
                    }

                    TVector<TString> indexColumns;
                    for (const auto& column : index.GetIndexColumns()) {
                        indexColumns.emplace_back(column.data(), column.size());
                    }

                    if (*indexType == NKikimrSchemeOp::EIndexTypeGlobal
                        || *indexType == NKikimrSchemeOp::EIndexTypeGlobalUnique)
                    {
                        // Secondary indexes use the legacy scheme: src is the index, dst is its impl table.
                        const auto& target = ToAdd.emplace_back(
                            TReplication::ETargetKind::IndexTable,
                            std::make_shared<TTargetIndexTable::TIndexTableConfig>(
                                indexSrcPath,
                                CanonizePath(TStringBuilder() << indexDstPath << '/' << NTableIndex::ImplTable),
                                false));
                        YDB_LOG_INFO("Add target",
                            {"srcPath", target.Config->GetSrcPath()},
                            {"dstPath", target.Config->GetDstPath()},
                            {"kind", target.Kind});
                        continue;
                    }

                    for (const auto implTable : NTableIndex::GetImplTables(*indexType, indexColumns)) {
                        const auto& target = ToAdd.emplace_back(
                            TReplication::ETargetKind::IndexTable,
                            std::make_shared<TTargetIndexTable::TIndexTableConfig>(
                                CanonizePath(TStringBuilder() << indexSrcPath << '/' << implTable),
                                CanonizePath(TStringBuilder() << indexDstPath << '/' << implTable),
                                true));
                        YDB_LOG_INFO("Add target",
                            {"srcPath", target.Config->GetSrcPath()},
                            {"dstPath", target.Config->GetDstPath()},
                            {"kind", target.Kind});
                    }
                }
            }
        } else {
            YDB_LOG_ERROR("Describe table failed",
                {"path", path.first},
                {"status", result.GetStatus()},
                {"issues", result.GetIssues().ToOneLineString()});

            if (IsRetryableError(result, Backoff)) {
                return RetryDescribe(*it);
            } else {
                Failed.emplace_back(path.first, result);
            }
        }

        Pending.erase(it);
        MaybeReply();
    }

    void DescribeTopic(ui32 idx) {
        Y_ABORT_UNLESS(idx < Paths.size());
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTopicRequest(Paths.at(idx).first, {}), 0, idx);
        Pending.insert(idx);
    }

    void Handle(TEvYdbProxy::TEvDescribeTopicResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        auto it = Pending.find(ev->Cookie);
        if (it == Pending.end()) {
            YDB_LOG_WARN("Unknown describe topic response",
                {"cookie", ev->Cookie});
            return;
        }

        Y_ABORT_UNLESS(*it < Paths.size());
        const auto& path = Paths.at(*it);

        const auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            YDB_LOG_DEBUG("Describe topic succeeded",
                {"path", path.first});

            if (IsReplication()) {
                TString error;
                if (!CheckTopic(result.GetTopicDescription(), error)) {
                    return RejectTarget(ev->Cookie, error);
                }
                if (TopicMirrorError) {
                    return RejectTarget(ev->Cookie, TopicMirrorError);
                }
                if (auto error = CheckTopicConsumer(result.GetTopicDescription(), Config.GetConsumerName())) {
                    return RejectTarget(ev->Cookie, error);
                }

                ToAdd.emplace_back(TReplication::ETargetKind::Topic,
                    std::make_shared<TTargetTopic::TTopicConfig>(path.first, path.second));
            } else {
                ToAdd.emplace_back(TReplication::ETargetKind::Transfer,
                    std::make_shared<TTargetTransfer::TTransferConfig>(path.first, path.second, Config));
            }
        } else {
            YDB_LOG_ERROR("Describe topic failed",
                {"path", path.first},
                {"status", result.GetStatus()},
                {"issues", result.GetIssues().ToOneLineString()});

            if (IsRetryableError(result, Backoff)) {
                return RetryDescribe(*it);
            } else {
                Failed.emplace_back(path.first, result);
            }
        }

        Pending.erase(it);
        MaybeReply();
    }

    bool CheckTopic(const NYdb::NTopic::TTopicDescription& description, TString& error) const {
        if (Config.GetConsistencySettings().GetLevelCase() != NKikimrReplication::TConsistencySettings::kRow) {
            error = "Topic replication supports row consistency only";
            return false;
        }

        if (description.GetPartitions().empty()) {
            error = "Source topic has no partitions";
            return false;
        }
        return true;
    }

    void AddFailure(const TString& src, const TString& error) {
        NYdb::NIssue::TIssues issues;
        issues.AddIssue(error);
        Failed.emplace_back(src, NYdb::TStatus(NYdb::EStatus::UNSUPPORTED, std::move(issues)));
    }

    void RejectTarget(ui32 idx, const TString& error) {
        AddFailure(Paths.at(idx).first, error);
        Pending.erase(idx);
        MaybeReply();
    }

    void ValidateAndDeduplicateTargets() {
        THashMap<TString, std::pair<TReplication::ETargetKind, TString>> owners;
        THashSet<TString> topicSources;

        EraseIf(ToAdd, [&](const auto& target) {
            const auto src = CanonicalSourcePath(target.Config->GetSrcPath());
            const auto dst = CanonizePath(target.Config->GetDstPath());
            const auto owner = std::make_pair(target.Kind, src);
            const auto [it, inserted] = owners.emplace(dst, owner);
            if (!inserted) {
                if (it->second != owner) {
                    AddFailure(src, TStringBuilder() << "Conflicting replication targets for destination " << dst);
                }
                return true;
            }

            if (target.Kind == TReplication::ETargetKind::Topic && !topicSources.insert(src).second) {
                AddFailure(src, "A source topic cannot be replicated to multiple destinations");
            }
            return false;
        });

        if (Failed) {
            return;
        }

        for (const auto& [dst, owner] : owners) {
            // Index implementation tables are generated below their base table.
            if (owner.first == TReplication::ETargetKind::IndexTable) {
                continue;
            }

            for (auto parent = ExtractParent(dst); parent; parent = parent.RBefore('/')) {
                if (owners.contains(parent)) {
                    AddFailure(owner.second, TStringBuilder() << "Conflicting replication targets for destination "
                        << dst << ": " << parent << " is also a target and cannot be a directory");
                    return;
                }
            }
        }
    }

    void MaybeReply() {
        if (Pending || Listings) {
            return;
        }

        if (!Failed) {
            ValidateAndDeduplicateTargets();
        }

        if (Failed) {
            Send(Parent, new TEvPrivate::TEvDiscoveryTargetsResult(ReplicationId, std::move(Failed)));
        } else {
            Send(Parent, new TEvPrivate::TEvDiscoveryTargetsResult(ReplicationId, std::move(ToAdd), {}));
        }

        PassAway();
    }

    void ListDirectory(const std::pair<TString, TString>& path) {
        auto res = Listings.emplace(NextListingId++, path);
        Y_ABORT_UNLESS(res.second);
        ListDirectory(res.first->first);
    }

    void ListDirectory(ui64 listingId) {
        auto it = Listings.find(listingId);
        Y_ABORT_UNLESS(it != Listings.end());
        Send(YdbProxy, new TEvYdbProxy::TEvListDirectoryRequest(it->second.first, {}), 0, it->first);
    }

    static bool IsSystemObject(const NYdb::NScheme::TSchemeEntry& entry) {
        if (entry.Type != NYdb::NScheme::ESchemeEntryType::Directory) {
            return false;
        }

        return entry.Name.starts_with("~")
            || entry.Name.starts_with(".sys")
            || entry.Name.starts_with(".tmp")
            || entry.Name.starts_with(".metadata")
            || entry.Name.starts_with("export-");
    }

    void Handle(TEvYdbProxy::TEvListDirectoryResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        auto it = Listings.find(ev->Cookie);
        if (it == Listings.end()) {
            YDB_LOG_WARN("Unknown listing response",
                {"cookie", ev->Cookie});
            return;
        }

        const auto& path = it->second;
        const auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            YDB_LOG_DEBUG("Listing succeeded",
                {"path", path.first});

            const auto addPath = [&](const auto& name) {
                Paths.emplace_back(path.first + '/' + name, path.second + '/' + name);
                return Paths.size() - 1;
            };

            for (const auto& child : result.GetChildren()) {
                switch (child.Type) {
                case NYdb::NScheme::ESchemeEntryType::SubDomain:
                case NYdb::NScheme::ESchemeEntryType::Directory:
                    if (!IsSystemObject(child)) {
                        ListDirectory(std::make_pair(
                            path.first  + '/' + child.Name,
                            path.second + '/' + child.Name));
                    }
                    break;
                case NYdb::NScheme::ESchemeEntryType::Table:
                    DescribeTable(addPath(child.Name));
                    break;
                case NYdb::NScheme::ESchemeEntryType::PqGroup:
                case NYdb::NScheme::ESchemeEntryType::Topic:
                    if (TopicReplicationEnabled) {
                        DescribeTopic(addPath(child.Name));
                    }
                    break;
                default:
                    break;
                }
            }
        } else {
            YDB_LOG_ERROR("Listing failed",
                {"path", path.first},
                {"status", result.GetStatus()},
                {"issues", result.GetIssues().ToOneLineString()});

            if (IsRetryableError(result, Backoff)) {
                return RetryListing(it->first);
            } else {
                Failed.emplace_back(path.first, result);
            }
        }

        Listings.erase(it);
        MaybeReply();
    }

    void ScheduleRetry() {
        if (DescribeRetries.empty() && ListingRetries.empty()) {
            Schedule(Backoff.Next(), new TEvents::TEvWakeup);
        }
    }

    void RetryDescribe(ui32 idx) {
        ScheduleRetry();
        DescribeRetries.insert(idx);
    }

    void RetryListing(ui64 id) {
        ScheduleRetry();
        ListingRetries.insert(id);
    }

    void Retry() {
        for (const ui32 idx : DescribeRetries) {
            DescribePath(idx);
        }

        for (const ui64 id : ListingRetries) {
            ListDirectory(id);
        }

        DescribeRetries.clear();
        ListingRetries.clear();
    }

    bool IsReplication() const {
        return Config.HasSpecific();
    }

    bool IsTransfer() const {
        return Config.HasTransferSpecific();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_TARGET_DISCOVERER;
    }

    explicit TTargetDiscoverer(const TActorId& parent, ui64 rid, const TActorId& proxy,
        const NKikimrReplication::TReplicationConfig& config)
        : Parent(parent)
        , ReplicationId(rid)
        , YdbProxy(proxy)
        , Config(config)
        , LogPrefix(CreateActorLogPrefix("TargetDiscoverer", ReplicationId))
        , Backoff(5)
    {
        if (Config.HasSpecific()) {
            for (const auto& target : Config.GetSpecific().GetTargets()) {
                Paths.emplace_back(target.GetSrcPath(), target.GetDstPath());
            }
        } else if (Config.HasTransferSpecific()) {
            const auto& target = Config.GetTransferSpecific().GetTarget();
            Paths.emplace_back(target.GetSrcPath(), target.GetDstPath());
        } else {
            Y_ABORT("Unsupported");
        }
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        TopicReplicationEnabled = AppData()->FeatureFlags.GetEnableTopicReplication();
        if (TopicReplicationEnabled && IsReplication()) {
            TopicMirrorError = TTopicMirrorSettings(Config.GetSrcConnectionParams(), "/", "replication").Error;
        }

        for (ui32 i = 0; i < Paths.size(); ++i) {
            DescribePath(i);
        }

        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribePathResponse, Handle);
            hFunc(TEvYdbProxy::TEvListDirectoryResponse, Handle);
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, Handle);
            hFunc(TEvYdbProxy::TEvDescribeTopicResponse, Handle);
            sFunc(TEvents::TEvWakeup, Retry);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const ui64 ReplicationId;
    const TActorId YdbProxy;
    const NKikimrReplication::TReplicationConfig Config;
    TVector<std::pair<TString, TString>> Paths;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    ui64 NextListingId = 1;
    THashMap<ui64, std::pair<TString, TString>> Listings;

    bool TopicReplicationEnabled = false;
    TString TopicMirrorError;

    THashSet<ui32> Pending;
    THashSet<ui32> TopicParents;
    THashSet<ui32> DescribeRetries;
    THashSet<ui64> ListingRetries;
    TVector<TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry> ToAdd;
    TVector<TEvPrivate::TEvDiscoveryTargetsResult::TFailedEntry> Failed;

    TBackoff Backoff;

}; // TTargetDiscoverer

IActor* CreateTargetDiscoverer(const TActorId& parent, ui64 rid, const TActorId& proxy,
    const NKikimrReplication::TReplicationConfig& config)
{
    return new TTargetDiscoverer(parent, rid, proxy, config);
}

}
