#include "lag_provider.h"
#include "private_events.h"
#include "replication.h"
#include "schema_sync.h"
#include "schema_sync_reporter.h"
#include "schema_poller.h"
#include "resource_id_resolver.h"
#include "secret_resolver.h"
#include "source_stream_probe.h"
#include "target_discoverer.h"
#include "target_table.h"
#include "target_topic.h"
#include "target_cdc.h"
#include "target_transfer.h"
#include "topic_mirror.h"
#include "util.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/protos/metrics_config.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/yverify_stream/yverify_stream.h>

#include <google/protobuf/util/message_differencer.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/ptr.h>

namespace NKikimr::NReplication::NController {

// A resolved password has no durable revision. Reload it from the named secret on boot.
static void ClearResolvedPassword(NKikimrReplication::TConnectionParams& source) {
    if (!source.GetStaticCredentials().GetPasswordSecretName().empty()) {
        source.MutableStaticCredentials()->ClearPassword();
        source.ClearCredentialInstanceId();
    }
}

class TReplication::TImpl: public TLagProvider {
    friend class TReplication;

    static TString BaseTablePath(const ITarget& indexTarget) {
        return CanonizePath(TString(ExtractParent(indexTarget.GetSrcIndexPath())));
    }

    struct TTarget: public TItemWithLag {
        THolder<ITarget> Ptr;
        ui64 IndexStreamCreationStep = 0;

        explicit TTarget(ITarget* iface)
            : Ptr(iface)
        {
        }

        inline ITarget* operator->() const {
            Y_ABORT_UNLESS(Ptr);
            return Ptr.Get();
        }
    };

    void ResolveSecret(const TString& secretName, const TActorContext& ctx) {
        const bool forRemove = State == EState::Removing;
        if (SecretResolver) {
            if (SecretResolverRevision == CredentialsRevision && SecretResolverForRemove == forRemove) {
                return;
            }
            ctx.Send(std::exchange(SecretResolver, {}), new TEvents::TEvPoison());
        }

        SecretResolverRevision = CredentialsRevision;
        SecretResolverForRemove = forRemove;
        SecretResolver = ctx.Register(
            CreateSecretResolver(ctx.SelfID, ReplicationId, PathId, secretName, ++SecretResolverCookie, Database, forRemove)
        );
    }

    bool HasSourceStreams() const {
        for (const auto& [_, target] : Targets) {
            if (target->GetStreamState() != EStreamState::Removed) {
                return true;
            }
        }
        return false;
    }

    TVector<TSecretProbeTopic> GetSecretProbeTopics() const {
        // A pending feed can finish setup after recovery. A per-object error or removal
        // belongs to the schema-sync round and must not keep the other workers stopped.
        // A departure can still have a Ready stream while its destination is being created.
        THashSet<ui64> leaving, linked;
        for (const auto& [_, object] : SchemaSync.Objects) {
            linked.insert(object.TargetId);
            if (object.TargetId && (object.State == ESchemaObjectState::Dropping || object.State == ESchemaObjectState::Blocked)) {
                leaving.insert(object.TargetId);
                for (const auto* index : GetIndexTargets(object.SrcPath)) {
                    leaving.insert(index->GetId());
                }
            }
        }
        auto shouldProbe = [this, &leaving](const ITarget& target) {
            return !leaving.contains(target.GetId()) && target.RunsWorkers() && target.GetStreamState() == EStreamState::Ready
                && target.GetDstState() != EDstState::Removing
                && (target.GetDstState() != EDstState::Error || target.GetId() == AuthenticationErrorTargetId);
        };

        THashSet<TString> basesWithSchemaChanges;
        THashMap<ui64, TString> legacyStreams;
        for (const auto& [tid, target] : Targets) {
            if (target->GetKind() != ETargetKind::Table || !shouldProbe(*target.Ptr)) {
                continue;
            }
            if (target->GetStreamSchemaChanges().value_or(false)) {
                basesWithSchemaChanges.insert(CanonizePath(target->GetSrcPath()));
            }
            if (IsSchemaSync(Config) && !linked.contains(tid) && !SchemaSync.Unadoptable.contains(tid)) {
                const auto stream = target->GetStreamPath();
                legacyStreams.emplace(tid, stream);
                for (const auto* index : GetIndexTargets(target->GetSrcPath())) {
                    legacyStreams.emplace(index->GetId(), stream);
                }
            }
        }

        TVector<TSecretProbeTopic> topics(::Reserve(Targets.size()));
        for (const auto& [_, target] : Targets) {
            if (!shouldProbe(*target.Ptr)) {
                continue;
            }

            auto& topic = topics.emplace_back();
            topic.Path = target->GetStreamPath();
            if (const auto* stream = legacyStreams.FindPtr(target->GetId())) {
                topic.LegacyStreamPath = *stream;
            }
            if (target->GetKind() == ETargetKind::IndexTable) {
                auto base = BaseTablePath(*target.Ptr);
                if (basesWithSchemaChanges.contains(base)) {
                    topic.SchemaManagedIndex = TSecretProbeTopic::TIndex{
                        target->GetId(), std::move(base), TString(ExtractBase(target->GetSrcIndexPath()))};
                    if (!Config.GetConsistencySettings().HasGlobal()) {
                        topic.SchemaManagedIndex->RowFeedCreationStep = target.IndexStreamCreationStep;
                    }
                }
            }
        }
        return topics;
    }

    // A stream create in flight may belong to a removal that waits for its result.
    bool HasSchemaSyncStreamWork() const {
        return IsSchemaSync(Config) && AnyOf(Targets, [](const auto& item) {
            const auto state = item.second->GetStreamState();
            return state == EStreamState::Removing || state == EStreamState::Creating;
        });
    }

    THolder<IActor> MakeYdbProxyWithoutResolving() const {
        const auto& params = Config.GetSrcConnectionParams();
        const auto& endpoint = params.GetEndpoint();
        const auto& database = params.GetDatabase();
        const bool ssl = params.GetEnableSsl();
        const auto& caCert = params.GetCaCert();
        if (endpoint.empty()) {
            return THolder<IActor>(CreateLocalYdbProxy(Database));
        }
        if (database.empty()) {
            return nullptr;
        }
        switch (params.GetCredentialsCase()) {
        case NKikimrReplication::TConnectionParams::kStaticCredentials:
            if (params.GetStaticCredentials().HasPassword()) {
                return THolder<IActor>(CreateYdbProxy(endpoint, database, ssl, caCert, params.GetStaticCredentials()));
            }
            return nullptr;
        case NKikimrReplication::TConnectionParams::kOAuthToken:
            if (params.GetOAuthToken().HasToken()) {
                return THolder<IActor>(CreateYdbProxy(endpoint, database, ssl, caCert, params.GetOAuthToken().GetToken()));
            }
            return nullptr;
        case NKikimrReplication::TConnectionParams::kIamCredentials:
            if (params.GetIamCredentials().HasResourceId()) {
                return THolder<IActor>(CreateYdbProxy(endpoint, database, ssl, caCert, params.GetIamCredentials()));
            }
            return nullptr;
        default:
            return nullptr;
        }
    }

    bool CanApplyResolvedCredentials() const {
        // DROP still needs source credentials to remove retained streams after DONE.
        return State != EState::Done && (DesiredState != EState::Done || State == EState::Removing)
            && (State != EState::Removing || HasSourceStreams());
    }

    template <typename... Args>
    void ResolveResourceId(const TActorContext& ctx, Args&&... args) {
        if (ResourceIdResolver) {
            if (ResourceIdResolverRevision == CredentialsRevision) {
                return;
            }
            ctx.Send(std::exchange(ResourceIdResolver, {}), new TEvents::TEvPoison());
        }

        ResourceIdResolverRevision = CredentialsRevision;
        ResourceIdResolver = ctx.Register(CreateResourceIdResolver(ctx.SelfID, ReplicationId, std::forward<Args>(args)...));
    }

    template <typename... Args>
    ITarget* CreateTarget(TReplication* self, ui64 id, ETargetKind kind, Args&&... args) const {
        switch (kind) {
        case ETargetKind::Table:
            return new TTargetTable(self, id, std::forward<Args>(args)...);
        case ETargetKind::IndexTable:
            return new TTargetIndexTable(self, id, std::forward<Args>(args)...);
        case ETargetKind::Transfer:
            return new TTargetTransfer(self, id, std::forward<Args>(args)...);
        case ETargetKind::CdcTopic:
            return new TTargetCdcTopic(self, id, std::forward<Args>(args)...);
        case ETargetKind::Topic:
            return new TTargetTopic(self, id, std::forward<Args>(args)...);
        }
    }

    void DiscoverTargets(const TActorContext& ctx) {
        if (TargetDiscoverer || TargetDiscoveryComplete) {
            return;
        }

        switch (Config.GetTargetCase()) {
            case NKikimrReplication::TReplicationConfig::kEverything:
                return ErrorState("Not implemented");

            case NKikimrReplication::TReplicationConfig::kSpecific:
            case NKikimrReplication::TReplicationConfig::kTransferSpecific:
                TargetDiscovererRevision = CredentialsRevision;
                TargetDiscoverer = ctx.Register(CreateTargetDiscoverer(ctx.SelfID, ReplicationId, YdbProxy, Config));
                break;

            default:
                return ErrorState(TStringBuilder() << "Unexpected targets: " << Config.GetTargetCase());
        }
    }

    TDuration SchemaPollInterval() const {
        return TDuration::Seconds(Max<ui32>(1, AppData()->ReplicationConfig.GetSchemaSyncPollIntervalSeconds()));
    }

    const ITarget* FindBaseTableTarget(const ITarget& indexTarget) const {
        if (indexTarget.GetKind() != ETargetKind::IndexTable) {
            return nullptr;
        }

        const auto path = CanonizePath(TString(ExtractParent(indexTarget.GetSrcIndexPath())));
        for (const auto& [_, target] : Targets) {
            if (target->GetKind() == ETargetKind::Table && CanonizePath(target->GetSrcPath()) == path) {
                return target.Ptr.Get();
            }
        }

        return nullptr;
    }

    THashSet<ui64> CollectFailedRemovalTables() const {
        THashSet<ui64> tables;
        TVector<const ITarget*> failedIndexes;
        for (const auto& [id, target] : Targets) {
            if (!IsFailedTargetRemoval(*target.Ptr)) {
                continue;
            }
            if (target->GetKind() != ETargetKind::IndexTable) {
                tables.insert(id);
            } else {
                failedIndexes.push_back(target.Ptr.Get());
            }
        }
        if (failedIndexes.empty()) {
            return tables;
        }
        THashMap<TString, ui64> tableByPath;
        for (const auto& [id, target] : Targets) {
            if (target->GetKind() == ETargetKind::Table) {
                tableByPath.emplace(CanonizePath(target->GetSrcPath()), id);
            }
        }
        for (const auto* index : failedIndexes) {
            if (const auto* id = tableByPath.FindPtr(CanonizePath(TString(ExtractParent(index->GetSrcIndexPath()))))) {
                tables.insert(*id);
            }
        }
        return tables;
    }

    // The version alone may skip the walk only when nothing waits for a round's decision.
    bool IsWalkDue(TInstant now) const {
        if (!SchemaSync.InitialRoundDone || !SchemaSync.Version || SchemaRoundRequested || !HeldTargets.empty()
            || VersionCoversScope != true || SchemaWalkAgain || SourceVerifiedRevision != CredentialsRevision)
        {
            return true;
        }
        const auto walkInterval = TDuration::Seconds(AppData()->ReplicationConfig.GetSchemaSyncWalkIntervalSeconds());
        if (IsIntervalDue(SchemaSync.LastWalkTime, now, walkInterval)) {
            return true;
        }
        const auto failedRemovals = CollectFailedRemovalTables();
        for (const auto& [_, object] : SchemaSync.Objects) {
            if (object.State == ESchemaObjectState::Blocked && !object.TargetId && !object.MissingCount
                && !IsBlockedRetryDue(object, now))
            {
                continue; // a blocked join waits out its backoff; its cleanup is done
            }
            if ((object.State == ESchemaObjectState::Dropping || object.State == ESchemaObjectState::Blocked)
                && IsRemovalBackingOff(object, now, failedRemovals))
            {
                continue; // a failed removal waits out its backoff
            }
            if (object.State != ESchemaObjectState::Active || object.MissingCount) {
                return true;
            }
        }
        return false;
    }

    TSchemaRoundRequest MakeSchemaWalk() const {
        TSchemaRoundRequest request;
        for (const auto& target : Config.GetSpecific().GetTargets()) {
            request.Roots.emplace_back(target.GetSrcPath(), target.GetDstPath());
        }
        for (const auto& [_, object] : SchemaSync.Objects) {
            if (object.State == ESchemaObjectState::Active) {
                request.Known.push_back({object.SrcPath, object.SrcIdentity, object.Kind});
            }
        }
        request.SourceDatabase = Config.GetSrcConnectionParams().GetDatabase();
        request.SourceDatabaseIdentity = SchemaSync.SourceDatabaseIdentity;
        request.SourceRootIdentities = SchemaSync.SourceRootIdentities;
        return request;
    }

    void ProgressSchemaSync(const TActorContext& ctx) {
        if (SchemaPoller || !YdbProxy) {
            return;
        }
        bool verifyOnly = false;
        const bool done = DesiredState == EState::Done;
        if (done || (SchemaSync.InitialRoundDone && (State == EState::Paused || DesiredState == EState::Paused))) {
            // PAUSED and DONE run no walks, but a stream create or drop still needs its source checked.
            const bool streamWaits = AnyOf(Targets, [](const auto& target) {
                const auto state = target.second->GetStreamState();
                return state == EStreamState::Creating || state == EStreamState::Removing;
            });
            if (SourceVerifiedRevision == CredentialsRevision || !streamWaits
                || (done && SourceCheckFailedRevision == CredentialsRevision))
            {
                return;
            }
            verifyOnly = true;
        }

        const auto monotonic = ctx.Monotonic();
        if (!SchemaRoundRequested && monotonic < NextSchemaRound) {
            if (!SchemaRoundScheduled) {
                SchemaRoundScheduled = true;
                ctx.Schedule(NextSchemaRound - monotonic, NActors::NewEvent<TEvPrivate::TEvRunSchemaSyncRound>(ReplicationId));
            }
            return;
        }

        const auto now = ctx.Now();

        auto request = MakeSchemaWalk();
        THashSet<ui64> linked;
        for (const auto& [_, object] : SchemaSync.Objects) {
            linked.insert(object.TargetId);
        }
        for (const auto& [tid, target] : Targets) {
            if (linked.contains(tid) || target->GetKind() == ETargetKind::IndexTable) {
                continue;
            }
            if (target->GetKind() == ETargetKind::Table) {
                request.LegacyDstPaths.push_back(CanonizePath(target->GetDstPath()));
                request.LegacyTables.insert(CanonizePath(target->GetSrcPath()));
            } else if (target->GetKind() == ETargetKind::Topic) {
                request.LegacyTopics.insert(CanonizePath(target->GetSrcPath()));
            }
            if (target->GetStreamState() == EStreamState::Ready) {
                request.LegacyReadyStreams.insert(tid);
            }
        }
        for (const auto tid : MissingIndexStreams) {
            const auto& index = Targets.at(tid);
            if (index->GetStreamState() == EStreamState::Ready) {
                const TString implPath(ExtractParent(index->GetStreamPath()));
                request.RecheckIndexes[BaseTablePath(*index.Ptr)].push_back({
                    tid, TString(ExtractBase(index->GetSrcIndexPath())), TString(ExtractBase(implPath))});
            }
        }
        request.Database = Database;
        request.KnownVersion = SchemaSync.Version;
        request.WalkDue = IsWalkDue(now);
        request.VersionWalkAllowed = IsIntervalDue(SchemaSync.LastWalkTime, now,
            TDuration::Seconds(AppData()->ReplicationConfig.GetSchemaSyncMinVersionWalkIntervalSeconds()));
        request.VerifyOnly = verifyOnly;
        request.FollowTopics = Config.GetSchemaSync().GetFollowTopics();
        request.JoinNewTopics = AppData()->FeatureFlags.GetEnableTopicReplication();
        for (const auto& [tid, target] : Targets) {
            const auto feedStep = !verifyOnly && MissingIndexStreams.contains(tid) ? target.IndexStreamCreationStep : 0;
            if (EqualToOneOf(target->GetKind(), ETargetKind::Table, ETargetKind::IndexTable)
                && target->GetStreamState() == EStreamState::Ready && (feedStep || !SyncDoneTargets.contains(tid)))
            {
                // Compare implementation and base identities in the same walk, even after the initial scan.
                if (feedStep) {
                    request.WalkDue = true;
                }
                request.ScanChecks.push_back({tid, TString(ExtractParent(target->GetStreamPath())),
                    target->GetStreamName(), feedStep});
            }
        }
        request.ScanCheckAfter = ScanCheckCursor;
        request.RowConsistency = Config.GetConsistencySettings().GetLevelCase()
            == NKikimrReplication::TConsistencySettings::kRow;
        if (request.FollowTopics) {
            request.ConsumerName = Config.GetConsumerName();
            // The consumer name does not affect the check.
            request.TopicMirrorError = TTopicMirrorSettings(Config.GetSrcConnectionParams(), "/", "replication").Error;
        }

        SchemaRoundRequested = false;
        SchemaPollerRevision = CredentialsRevision;
        SchemaPoller = ctx.Register(CreateSchemaPoller(ctx.SelfID, ReplicationId, ++SchemaRoundId, YdbProxy, std::move(request)));
    }

    void ProgressTargets(const TActorContext& ctx) {
        for (auto& [_, target] : Targets) {
            target->Progress(ctx);
        }
    }

    void SetLocation(const NKikimrReplication::TReplicationLocationConfig& location) {
        Config.MutableLocation()->CopyFrom(location);
    }

public:
    explicit TImpl(ui64 id, const TPathId& pathId, NKikimrReplication::TReplicationConfig&& config, TString&& database)
        : ReplicationId(id)
        , PathId(pathId)
        , Config(std::move(config))
        , Database(std::move(database))
    {
    }

    template <typename... Args>
    ui64 AddTarget(TReplication* self, ui64 id, ETargetKind kind, Args&&... args) {
        const auto previousLag = GetLag();
        const auto res = Targets.emplace(id, CreateTarget(self, id, kind, std::forward<Args>(args)...));
        Y_VERIFY_S(res.second, "Duplicate target: " << id);
        if (kind == ETargetKind::IndexTable) {
            IndexTargetsByTable[BaseTablePath(*res.first->second.Ptr)].insert(id);
        }
        if (auto* child = TTargetCdcTopic::Cast(res.first->second.Ptr.Get())) {
            CdcChildren[child->GetCdc().GetParentTargetId()].push_back(child);
        }

        if (!IsTopicTarget(kind)) {
            TLagProvider::AddPendingLag(id);
        }
        NotifyLagChanged(previousLag);
        return id;
    }

    template <typename... Args>
    ui64 AddTarget(TReplication* self, ETargetKind kind, Args&&... args) {
        return AddTarget(self, NextTargetId++, kind, std::forward<Args>(args)...);
    }

    ITarget* FindTarget(ui64 id) {
        auto it = Targets.find(id);
        return it != Targets.end()
            ? it->second.Ptr.Get()
            : nullptr;
    }

    void RemoveTarget(ui64 id) {
        const auto it = Targets.find(id);
        if (it == Targets.end()) {
            return;
        }

        if (it->second->GetKind() == ETargetKind::IndexTable) {
            const auto table = IndexTargetsByTable.find(BaseTablePath(*it->second.Ptr));
            if (table != IndexTargetsByTable.end() && table->second.erase(id) && table->second.empty()) {
                IndexTargetsByTable.erase(table);
            }
        }

        const auto previousLag = GetLag();
        if (auto* cdc = TTargetCdcTopic::Cast(it->second.Ptr.Get())) {
            const auto parent = CdcChildren.find(cdc->GetCdc().GetParentTargetId());
            Y_ABORT_UNLESS(parent != CdcChildren.end());
            Erase(parent->second, cdc);
            if (parent->second.empty()) {
                CdcChildren.erase(parent);
            }
        }

        TLagProvider::RemoveLag(it->second, id);
        MissingIndexStreams.erase(id);
        LateTargets.erase(id);
        HeldTargets.erase(id);
        SyncDoneTargets.erase(id);
        Targets.erase(it);
        NotifyLagChanged(previousLag);
    }

    TVector<ITarget*> GetTargets() const {
        TVector<ITarget*> result;
        result.reserve(Targets.size());
        for (const auto& [_, target] : Targets) {
            result.push_back(target.Ptr.Get());
        }
        return result;
    }

    TVector<ITarget*> GetIndexTargets(const TString& tableSrcPath) const {
        TVector<ITarget*> result;
        if (const auto* ids = IndexTargetsByTable.FindPtr(CanonizePath(tableSrcPath))) {
            result.reserve(ids->size());
            for (const auto id : *ids) {
                result.push_back(Targets.at(id).Ptr.Get());
            }
        }
        return result;
    }

    TVector<TString> GetTargetTablePaths() const {
        TVector<TString> paths;
        paths.reserve(Targets.size());
        for (const auto& [_, target] : Targets) {
            // State changes must take effect in retries of an in-flight commit.
            if (target->GetDstState() != EDstState::Removing) {
                paths.push_back(target->GetDstPath());
            }
        }
        return paths;
    }

    void Progress(const TActorContext& ctx) {
        if (State == EState::Done) {
            return;
        }

        if (DesiredState == EState::Done && (State == EState::Ready || State == EState::Paused)) {
            // Forced DONE only needs local destination cleanup. In particular,
            // unresolved source credentials must not prevent it after restart.
            if (!YdbProxy && HasSchemaSyncStreamWork()) {
                // A schema-sync removal still reaches the source when no secret must be resolved.
                if (auto ydbProxy = MakeYdbProxyWithoutResolving()) {
                    YdbProxy = ctx.Register(ydbProxy.Release());
                }
            }
            if (IsSchemaSync(Config)) {
                ProgressSchemaSync(ctx); // a check-only round for a pending stream create or drop
            }
            return ProgressTargets(ctx);
        }

        const auto& params = Config.GetSrcConnectionParams();
        if (State == EState::Error && DesiredState == EState::Ready
            && AuthenticationErrorRevision == MissingIndexStreamRecoveryMarker
            && (!params.HasStaticCredentials() || params.GetStaticCredentials().GetPasswordSecretName().empty()))
        {
            // PAUSE allows replacing the password secret with another credential
            // type. Resume its normal provider while the missing index stays fenced.
            State = EState::Ready;
        }

        // A persisted authentication error owns its secret lookups across restarts.
        // The bootstrap resolver would turn a transient lookup failure into a generic error.
        if (State == EState::Error && DesiredState == EState::Ready && !AuthenticationErrorRevision.empty()) {
            if (!SecretRefresh) {
                auto topics = GetSecretProbeTopics();
                if (!topics.empty() || IsSchemaSync(Config)) {
                    SecretRefresh = ctx.Register(CreateSecretRefresh(ctx.SelfID, ReplicationId, PathId,
                        Database, params, AuthenticationErrorRevision, std::move(topics),
                        IsSchemaSync(Config) ? std::optional(MakeSchemaWalk()) : std::nullopt));
                }
            }
            return;
        }

        if (!YdbProxy && !(State == EState::Removing && !HasSourceStreams())) {
            THolder<IActor> ydbProxy;
            const auto& endpoint = params.GetEndpoint();
            const auto& database = params.GetDatabase();
            const bool ssl = params.GetEnableSsl();
            const auto& caCert = params.GetCaCert();

            if (endpoint.empty()) {
                ydbProxy.Reset(CreateLocalYdbProxy(Database));
            } else if (database.empty()) {
                ErrorState("Database is not specified.");
            } else {
                switch (params.GetCredentialsCase()) {
                case NKikimrReplication::TConnectionParams::kStaticCredentials:
                    if (!params.GetStaticCredentials().HasPassword()) {
                        return ResolveSecret(params.GetStaticCredentials().GetPasswordSecretName(), ctx);
                    }
                    ydbProxy.Reset(CreateYdbProxy(endpoint, database, ssl, caCert, params.GetStaticCredentials()));
                    break;
                case NKikimrReplication::TConnectionParams::kOAuthToken:
                    if (!params.GetOAuthToken().HasToken()) {
                        return ResolveSecret(params.GetOAuthToken().GetTokenSecretName(), ctx);
                    }
                    ydbProxy.Reset(CreateYdbProxy(endpoint, database, ssl, caCert, params.GetOAuthToken().GetToken()));
                    break;
                case NKikimrReplication::TConnectionParams::kIamCredentials:
                    if (const auto& iam = params.GetIamCredentials(); !iam.HasResourceId()) {
                        if (!iam.GetInitialToken().HasToken()) {
                            return ResolveSecret(iam.GetInitialToken().GetTokenSecretName(), ctx);
                        } else {
                            return ResolveResourceId(ctx, endpoint, database, ssl, caCert, iam.GetInitialToken().GetToken());
                        }
                    }
                    ydbProxy.Reset(CreateYdbProxy(endpoint, database, ssl, caCert, params.GetIamCredentials()));
                    break;
                default:
                    ErrorState(TStringBuilder() << "Unexpected credentials: " << params.GetCredentialsCase());
                    break;
                }
            }

            if (ydbProxy) {
                YdbProxy = ctx.Register(ydbProxy.Release());
            }
        }

        switch (State) {
        case EState::Ready:
        case EState::Paused:
            if (IsSchemaSync(Config)) {
                // The catalog is the only source of targets: the discoverer never runs.
                ProgressSchemaSync(ctx);
                return ProgressTargets(ctx);
            }
            if (!Targets) {
                return DiscoverTargets(ctx);
            } else {
                return ProgressTargets(ctx);
            }
        case EState::Removing:
            if (!Targets) {
                return (void)ctx.Send(ctx.SelfID, new TEvPrivate::TEvDropReplication(ReplicationId));
            } else {
                return ProgressTargets(ctx);
            }
        case EState::Done:
        case EState::Error:
            return;
        }
    }

    void Shutdown(const TActorContext& ctx) {
        CancelSecretRefresh();
        StopTargetDescribers(ctx);
        for (auto& [_, target] : Targets) {
            target->Shutdown(ctx);
        }

        for (auto* x : TVector<TActorId*>{&SecretResolver, &ResourceIdResolver, &TargetDiscoverer, &SchemaPoller, &SchemaSyncReporter, &YdbProxy}) {
            if (auto actorId = std::exchange(*x, {})) {
                ctx.Send(actorId, new TEvents::TEvPoison());
            }
        }
    }

    void CancelSecretRefresh() {
        if (SecretRefresh) {
            TActivationContext::AsActorContext().Send(std::exchange(SecretRefresh, {}), new TEvents::TEvPoison());
        }
    }

    void ClearAuthenticationError() {
        AuthenticationErrorRevision.clear();
        AuthenticationErrorTargetId = 0;
    }

    void SetState(EState state, TString issue = {}) {
        ClearAuthenticationError();
        CancelSecretRefresh();
        State = state;
        if (state == EState::Ready && DesiredState == EState::Ready && !MissingIndexStreams.empty()) {
            AuthenticationErrorRevision = MissingIndexStreamRecoveryMarker;
            issue = TStringBuilder() << "Source changefeed is missing for index target #" << *MissingIndexStreams.begin()
                << ". Waiting for the base table to report DROP INDEX.";
        }
        Issue = TruncatedIssue(issue);
    }

    static void KeepResourceId(
            const NKikimrReplication::TReplicationConfig& oldConfig,
            NKikimrReplication::TReplicationConfig& newConfig)
    {
        const auto& oldParams = oldConfig.GetSrcConnectionParams();
        if (!oldParams.HasIamCredentials() || !newConfig.GetSrcConnectionParams().HasIamCredentials()) {
            return;
        }

        const auto& oldIam = oldParams.GetIamCredentials();
        auto& newParams = *newConfig.MutableSrcConnectionParams();
        auto& newIam = *newParams.MutableIamCredentials();
        const auto& oldToken = oldIam.GetInitialToken();
        const auto& newToken = newIam.GetInitialToken();

        // The initial credential authorizes discovery of the source database's cloud_id.
        // UpdateSecret adds a runtime value alongside a secret reference. Compare the
        // reference in that case so a state-only ALTER does not require the token again.
        // While discovery is pending, SchemeShard can still send the previous source's ID.
        if (!oldIam.HasResourceId()
            || oldParams.GetEndpoint() != newParams.GetEndpoint()
            || oldParams.GetDatabase() != newParams.GetDatabase()
            || oldParams.GetEnableSsl() != newParams.GetEnableSsl()
            || oldParams.GetCaCert() != newParams.GetCaCert()
            || oldIam.GetServiceAccountId() != newIam.GetServiceAccountId()
            || oldToken.GetTokenSecretName() != newToken.GetTokenSecretName()
            || (!oldToken.HasTokenSecretName() && oldToken.GetToken() != newToken.GetToken()))
        {
            newIam.ClearResourceId();
        } else {
            newIam.SetResourceId(oldIam.GetResourceId());
        }
    }

    bool PreservesAuthenticationError(const NKikimrReplication::TReplicationConfig& config) const {
        if (!AuthenticationErrorTargetId || State != EState::Error || DesiredState != EState::Ready) {
            return false;
        }

        // A delayed schema fallback or reapplying the current transfer settings can race recovery.
        const bool fallback = Config.HasSchemaSync() && !IsSchemaSync(Config)
            && config.HasSchemaSync() && !IsSchemaSync(config);
        const bool sameTransfer = Config.HasTransferSpecific() && config.HasTransferSpecific()
            && google::protobuf::util::MessageDifferencer::Equivalent(
                Config.GetTransferSpecific(), config.GetTransferSpecific());
        if (!fallback && !sameTransfer) {
            return false;
        }

        // SchemeShard sends the secret reference without the runtime resolution.
        auto source = Config.GetSrcConnectionParams();
        ClearResolvedPassword(source);
        return source.SerializeAsString() == config.GetSrcConnectionParams().SerializeAsString();
    }

    void SetConfig(NKikimrReplication::TReplicationConfig&& config) {
        if (AuthenticationErrorRevision != MissingIndexStreamRecoveryMarker && !PreservesAuthenticationError(config)) {
            ClearAuthenticationError();
        }
        CancelSecretRefresh();
        KeepResourceId(Config, config);
        config.SetInitialScan(Config.GetInitialScan());
        if (Config.HasSchemaSync()) {
            config.MutableSchemaSync()->CopyFrom(Config.GetSchemaSync());
        } else {
            config.ClearSchemaSync();
        }
        if (Config.HasConsumerName()) {
            config.SetConsumerName(Config.GetConsumerName());
        } else {
            config.ClearConsumerName();
        }
        if (Config.GetSrcConnectionParams().SerializeAsString() != config.GetSrcConnectionParams().SerializeAsString()) {
            // A deferred ALTER installs the config before ResetCredentials.
            // Invalidate the old callbacks immediately, including A -> B -> A.
            ++CredentialsRevision;
        }
        Config = config;
    }

    void StopTargetDescribers(const TActorContext& ctx) {
        // Describers use this proxy's source connection. Finish them with the
        // statistics already collected before destroying that connection.
        for (const auto& actorId : TargetDescribers) {
            ctx.Send(actorId, new TEvents::TEvPoison());
        }
        TargetDescribers.clear();
    }

    void ResetCredentials(const TActorContext& ctx) {
        CancelSecretRefresh();
        ++CredentialsRevision;
        TargetDiscoveryComplete = false;
        StopTargetDescribers(ctx);
        for (auto* x : TVector<TActorId*>{&SecretResolver, &ResourceIdResolver, &TargetDiscoverer, &SchemaPoller, &YdbProxy}) {
            if (auto actorId = std::exchange(*x, {})) {
                ctx.Send(actorId, new TEvents::TEvPoison());
            }
        }
    }

    void ErrorState(TString issue) {
        SetState(EState::Error, issue);
    }

    void MarkLateTarget(ui64 targetId) {
        auto it = Targets.find(targetId);
        if (it == Targets.end()) {
            return;
        }

        const auto previousLag = GetLag();
        TLagProvider::RemoveLag(it->second, targetId);
        LateTargets.insert(targetId);
        NotifyLagChanged(previousLag);
    }

    void UpdateLag(ui64 targetId, std::optional<TDuration> lag) {
        auto it = Targets.find(targetId);
        if (it == Targets.end()) {
            return;
        }

        if (!lag && LateTargets.contains(targetId)) {
            return;
        }
        LateTargets.erase(targetId);

        const auto previousLag = GetLag();
        if (lag) {
            TLagProvider::UpdateLag(it->second, targetId, *lag);
        } else {
            TLagProvider::InvalidateLag(it->second, targetId);
        }

        NotifyLagChanged(previousLag);
    }

    void NotifyLagChanged(std::optional<TDuration> previousLag) {
        if (LagChangedCallback && previousLag != GetLag()) {
            LagChangedCallback();
        }
    }

private:
    std::function<void()> LagChangedCallback;
    std::function<void()> ProgressCallback;
    const ui64 ReplicationId;
    const TPathId PathId;

    NKikimrReplication::TReplicationConfig Config;
    const TString Database;
    EState State = EState::Ready;
    TString Issue;
    EState DesiredState = EState::Ready;
    ui64 NextTargetId = 1;
    THashMap<ui64, TTarget> Targets;
    THashMap<ui64, TVector<TTargetCdcTopic*>> CdcChildren;
    THashMap<TString, THashSet<ui64>> IndexTargetsByTable; // canonical base table src path
    THashSet<ui64> PendingAlterTargets;
    THashSet<ui64> MissingIndexStreams;
    TActorId SecretRefresh;
    TString SecretRevision;
    TString AuthenticationErrorRevision;
    ui64 AuthenticationErrorTargetId = 0;
    THashSet<ui64> LateTargets;
    THashSet<ui64> SyncDoneTargets;
    ui64 ScanCheckCursor = 0;
    std::optional<bool> VersionCoversScope; // known after a walk
    bool SchemaWalkAgain = false;

    struct THold {
        TString Error;
        ui64 RoundId = 0;
    };
    THashMap<ui64, THold> HeldTargets;
    bool HeldRecheckScheduled = false;
    TActorId SecretResolver;
    ui64 SecretResolverCookie = 0;
    ui64 CredentialsRevision = 0;
    ui64 SecretResolverRevision = 0;
    bool SecretResolverForRemove = false;
    TActorId ResourceIdResolver;
    ui64 ResourceIdResolverRevision = 0;
    TActorId YdbProxy;
    THashSet<TActorId> TargetDescribers;
    ui64 TopicLagCursor = 0;
    ui64 DetailedStatsCursor = 0;
    TActorId TargetDiscoverer;
    ui64 TargetDiscovererRevision = 0;
    bool TargetDiscoveryComplete = false;
    TSchemaSyncState SchemaSync;
    TActorId SchemaPoller;
    ui64 SchemaPollerRevision = 0;
    std::optional<ui64> SourceVerifiedRevision;
    std::optional<ui64> SourceCheckFailedRevision;
    ui64 SchemaRoundId = 0;
    TMonotonic NextSchemaRound;
    bool SchemaRoundScheduled = false;
    bool SchemaRoundRequested = false;
    TActorId SchemaSyncReporter;

}; // TImpl

TReplication::TReplication(ui64 id, const TPathId& pathId, const NKikimrReplication::TReplicationConfig& config, const TString& database)
    : TReplication(id, pathId, NKikimrReplication::TReplicationConfig(config), TString(database))
{
}

TReplication::TReplication(ui64 id, const TPathId& pathId, NKikimrReplication::TReplicationConfig&& config, TString&& database)
    : Impl(std::make_shared<TImpl>(id, pathId, std::move(config), std::move(database)))
{
}

static auto ParseConfig(const TString& config) {
    NKikimrReplication::TReplicationConfig cfg;
    Y_ABORT_UNLESS(cfg.ParseFromString(config));
    if (cfg.HasSrcConnectionParams()) {
        ClearResolvedPassword(*cfg.MutableSrcConnectionParams());
    }
    return cfg;
}

TReplication::TReplication(ui64 id, const TPathId& pathId, const TString& config, const TString& database)
    : TReplication(id, pathId, ParseConfig(config), TString(database))
{
}

ui64 TReplication::AddTarget(ETargetKind kind, const ITarget::IConfig::TPtr& config) {
    return Impl->AddTarget(this, kind, config);
}

TReplication::ITarget* TReplication::AddTarget(ui64 id, ETargetKind kind, const ITarget::IConfig::TPtr& config) {
    Impl->AddTarget(this, id, kind, config);
    return Impl->FindTarget(id);
}

const TReplication::ITarget* TReplication::FindTarget(ui64 id) const {
    return Impl->FindTarget(id);
}

TReplication::ITarget* TReplication::FindTarget(ui64 id) {
    return Impl->FindTarget(id);
}

void TReplication::SetIndexStreamCreationStep(ui64 targetId, ui64 step) {
    Impl->Targets.at(targetId).IndexStreamCreationStep = step;
}

void TReplication::MarkMissingIndexStream(ui64 targetId) {
    Impl->MissingIndexStreams.insert(targetId);
}

bool TReplication::AwaitsIndexDrop(const ITarget& target) const {
    if (Impl->MissingIndexStreams.empty()
        || (target.GetKind() != ETargetKind::Table && target.GetKind() != ETargetKind::IndexTable))
    {
        return false;
    }
    const auto path = target.GetKind() == ETargetKind::IndexTable
        ? TImpl::BaseTablePath(target) : CanonizePath(target.GetSrcPath());
    const auto* indexes = Impl->IndexTargetsByTable.FindPtr(path);
    return indexes && AnyOf(*indexes, [&](ui64 id) {
        return Impl->MissingIndexStreams.contains(id) && Impl->Targets.at(id)->GetStreamState() == EStreamState::Ready;
    });
}

void TReplication::ForgetMissingIndexStream(ui64 targetId) {
    Impl->MissingIndexStreams.erase(targetId);
}

const THashSet<ui64>& TReplication::GetMissingIndexStreams() const {
    return Impl->MissingIndexStreams;
}

void TReplication::RemoveTarget(ui64 id) {
    return Impl->RemoveTarget(id);
}

const TReplication::ITarget* TReplication::FindBaseTableTarget(const ITarget& indexTarget) const {
    return Impl->FindBaseTableTarget(indexTarget);
}

TVector<TReplication::ITarget*> TReplication::GetTargets() const {
    return Impl->GetTargets();
}

TConstArrayRef<TTargetCdcTopic*> TReplication::GetCdcChildren(ui64 parentId) const {
    if (const auto* children = Impl->CdcChildren.FindPtr(parentId)) {
        return *children;
    }
    return {};
}

bool TReplication::HasIndexTableTargets() const {
    return !Impl->IndexTargetsByTable.empty();
}

TVector<TReplication::ITarget*> TReplication::GetIndexTargets(const TString& tableSrcPath) const {
    return Impl->GetIndexTargets(tableSrcPath);
}

TVector<TString> TReplication::GetTargetTablePaths() const {
    return Impl->GetTargetTablePaths();
}

bool IsTopicTarget(TReplication::ETargetKind kind) {
    return kind == TReplication::ETargetKind::Topic || kind == TReplication::ETargetKind::CdcTopic;
}

void TReplication::Progress(const TActorContext& ctx) {
    Impl->Progress(ctx);
    if (Impl->ProgressCallback) {
        Impl->ProgressCallback();
    }
}

bool TReplication::IsExpectedTargetDiscoverer(const TActorId& actorId) const {
    if (!actorId || actorId != Impl->TargetDiscoverer) {
        return false;
    }

    if (Impl->TargetDiscovererRevision != Impl->CredentialsRevision) {
        return false;
    }

    return Impl->Targets.empty() && Impl->DesiredState != EState::Done;
}

void TReplication::FinishTargetDiscovery() {
    Impl->TargetDiscoverer = {};
    // An empty successful discovery must also be consumed: Progress must not
    // immediately launch another discoverer after retiring the replying actor.
    Impl->TargetDiscoveryComplete = true;
}

void TReplication::Shutdown(const TActorContext& ctx) {
    Impl->Shutdown(ctx);
}

ui64 TReplication::GetId() const {
    return Impl->ReplicationId;
}

const TPathId& TReplication::GetPathId() const {
    return Impl->PathId;
}

const TActorId& TReplication::GetYdbProxy() const {
    return Impl->YdbProxy;
}

void TReplication::AddTargetDescriber(const TActorId& actorId) {
    Impl->TargetDescribers.insert(actorId);
}

void TReplication::RemoveTargetDescriber(const TActorId& actorId) {
    Impl->TargetDescribers.erase(actorId);
}

const THashSet<TActorId>& TReplication::GetTargetDescribers() const {
    return Impl->TargetDescribers;
}

ui64 TReplication::GetTargetDescriberCursor(bool includeStats) const {
    return includeStats ? Impl->DetailedStatsCursor : Impl->TopicLagCursor;
}

void TReplication::SetTargetDescriberCursor(bool includeStats, ui64 value) {
    if (includeStats) {
        Impl->DetailedStatsCursor = value;
    } else {
        Impl->TopicLagCursor = value;
    }
}

ui64 TReplication::GetCredentialsRevision() const {
    return Impl->CredentialsRevision;
}

ui64 TReplication::GetSchemeShardId() const {
    return GetPathId().OwnerId;
}

void TReplication::SetConfig(NKikimrReplication::TReplicationConfig&& config) {
    Impl->SetConfig(std::move(config));
}

void TReplication::ResetCredentials(const TActorContext& ctx) {
    Impl->ResetCredentials(ctx);
}

const NKikimrReplication::TReplicationConfig& TReplication::GetConfig() const {
    return Impl->Config;
}

TString TReplication::SerializeConfig() const {
    auto config = GetConfig();
    ClearResolvedPassword(*config.MutableSrcConnectionParams());
    return config.SerializeAsString();
}

const TString& TReplication::GetDatabase() const {
    return Impl->Database;
}

void TReplication::SetState(EState state, TString issue) {
    Impl->SetState(state, issue);
}

TReplication::EState TReplication::GetState() const {
    // Error is also the on-disk state: on restart the credentials are checked
    // again, and older controllers cannot run workers for an unknown marker.
    return IsReconcilingIndexStreams() ? EState::Error : Impl->State;
}

TReplication::EState TReplication::GetOperationalState() const {
    return Impl->State;
}

bool TReplication::IsReconcilingIndexStreams() const {
    return Impl->State == EState::Ready && Impl->AuthenticationErrorRevision == MissingIndexStreamRecoveryMarker;
}

const TString& TReplication::GetIssue() const {
    return Impl->Issue;
}

TReplication::EState TReplication::GetDesiredState() const {
    return Impl->DesiredState;
}

void TReplication::SetDesiredState(EState state) {
    if (state != EState::Ready) {
        Impl->ClearAuthenticationError();
        Impl->CancelSecretRefresh();
    }
    if (state == EState::Done && Impl->DesiredState != state) {
        // Even a deferred DONE retires source lookups immediately. A subsequent
        // DROP may need fresh lookups before the deferred reset has run.
        ++Impl->CredentialsRevision;
    }
    Impl->DesiredState = state;
}

void TReplication::SetNextTargetId(ui64 value) {
    Impl->NextTargetId = value;
}

ui64 TReplication::GetNextTargetId() const {
    return Impl->NextTargetId;
}

TSchemaSyncState& TReplication::GetSchemaSync() {
    return Impl->SchemaSync;
}

const TSchemaSyncState& TReplication::GetSchemaSync() const {
    return Impl->SchemaSync;
}

bool TReplication::IsCredentialsReady() const {
    const auto& params = Impl->Config.GetSrcConnectionParams();
    if (params.GetEndpoint().empty()) {
        return true;
    }

    switch (params.GetCredentialsCase()) {
    case NKikimrReplication::TConnectionParams::kStaticCredentials:
        return params.GetStaticCredentials().HasPassword();
    case NKikimrReplication::TConnectionParams::kOAuthToken:
        return params.GetOAuthToken().HasToken();
    case NKikimrReplication::TConnectionParams::kIamCredentials:
        return params.GetIamCredentials().HasResourceId();
    default:
        return false;
    }
}

bool TReplication::AreCredentialsSame(const TString& credentialInstanceId) const {
    return GetConfig().GetSrcConnectionParams().GetCredentialInstanceId() == credentialInstanceId;
}

void TReplication::UpdateSecret(const TString& secretValue, const TString& revision, const TString& credentialInstanceId) {
    Impl->SecretRevision = revision;
    auto& params = *Impl->Config.MutableSrcConnectionParams();
    params.SetCredentialInstanceId(credentialInstanceId);
    switch (params.GetCredentialsCase()) {
    case NKikimrReplication::TConnectionParams::kStaticCredentials:
        params.MutableStaticCredentials()->SetPassword(secretValue);
        break;
    case NKikimrReplication::TConnectionParams::kOAuthToken:
        params.MutableOAuthToken()->SetToken(secretValue);
        break;
    case NKikimrReplication::TConnectionParams::kIamCredentials:
        params.MutableIamCredentials()->MutableInitialToken()->SetToken(secretValue);
        break;
    default:
        Y_ABORT("unreachable");
    }
}

const TString& TReplication::GetSecretRevision() const { return Impl->SecretRevision; }
const TString& TReplication::GetAuthenticationErrorRevision() const { return Impl->AuthenticationErrorRevision; }
ui64 TReplication::GetAuthenticationErrorTargetId() const { return Impl->AuthenticationErrorTargetId; }

void TReplication::SetAuthenticationError(const TString& revision, ui64 targetId) {
    Impl->AuthenticationErrorRevision = revision;
    Impl->AuthenticationErrorTargetId = targetId;
}

bool TReplication::CanRecoverAuthenticationError() const {
    const auto& params = Impl->Config.GetSrcConnectionParams();
    return Impl->DesiredState == EState::Ready
        && params.HasStaticCredentials() && !params.GetStaticCredentials().GetPasswordSecretName().empty()
        && !Impl->SecretRevision.empty() && Impl->State == EState::Ready;
}

void TReplication::CancelSecretRefresh() {
    Impl->CancelSecretRefresh();
}

bool TReplication::IsExpectedSecretRefresh(const TActorId& actorId) const {
    return actorId && actorId == Impl->SecretRefresh && Impl->State == EState::Error
        && Impl->DesiredState == EState::Ready && !Impl->AuthenticationErrorRevision.empty();
}

bool TReplication::IsExpectedSecretResolver(const TActorId& actorId, ui64 cookie) const {
    if (!actorId || actorId != Impl->SecretResolver) {
        return false;
    }

    if (cookie != Impl->SecretResolverCookie) {
        return false;
    }

    if (Impl->SecretResolverRevision != Impl->CredentialsRevision) {
        return false;
    }

    // Ignore a normal resolver's reply after DROP has switched the replication to Removing.
    if (Impl->SecretResolverForRemove != (Impl->State == EState::Removing)) {
        return false;
    }

    if (!Impl->CanApplyResolvedCredentials()) {
        return false;
    }

    const auto& params = Impl->Config.GetSrcConnectionParams();
    switch (params.GetCredentialsCase()) {
    case NKikimrReplication::TConnectionParams::kStaticCredentials:
        return !params.GetStaticCredentials().HasPassword();
    case NKikimrReplication::TConnectionParams::kOAuthToken:
        return !params.GetOAuthToken().HasToken();
    case NKikimrReplication::TConnectionParams::kIamCredentials:
        return !params.GetIamCredentials().HasResourceId() && !params.GetIamCredentials().GetInitialToken().HasToken();
    default:
        return false;
    }
}

bool TReplication::IsExpectedResourceIdResolver(const TActorId& actorId) const {
    if (!actorId || actorId != Impl->ResourceIdResolver) {
        return false;
    }

    if (Impl->ResourceIdResolverRevision != Impl->CredentialsRevision) {
        return false;
    }

    if (!Impl->CanApplyResolvedCredentials()) {
        return false;
    }

    const auto& params = Impl->Config.GetSrcConnectionParams();
    return params.HasIamCredentials() && !params.GetIamCredentials().HasResourceId();
}

void TReplication::UpdateResourceId(const TString& value) {
    auto& params = *Impl->Config.MutableSrcConnectionParams();
    switch (params.GetCredentialsCase()) {
    case NKikimrReplication::TConnectionParams::kIamCredentials:
        params.MutableIamCredentials()->SetResourceId(value);
        break;
    default:
        Y_ABORT("unreachable");
    }
}

bool TReplication::IsExpectedSchemaPoller(const TActorId& actorId, ui64 roundId) const {
    return actorId && actorId == Impl->SchemaPoller && roundId == Impl->SchemaRoundId
        && Impl->SchemaPollerRevision == Impl->CredentialsRevision;
}

bool TReplication::DropStaleSchemaPoller(const TActorId& actorId, ui64 roundId) {
    if (!actorId || actorId != Impl->SchemaPoller || roundId != Impl->SchemaRoundId
        || Impl->SchemaPollerRevision == Impl->CredentialsRevision)
    {
        return false;
    }
    Impl->SchemaPoller = {};
    Impl->SchemaRoundRequested = true;
    return true;
}

void TReplication::FinishSchemaRound(TMonotonic now, bool success) {
    Impl->SchemaPoller = {};
    const auto interval = Impl->SchemaPollInterval();
    Impl->NextSchemaRound = now + (success ? interval : Min(interval, TDuration::Seconds(10)));
}

void TReplication::SetSourceVerified() {
    Impl->SourceVerifiedRevision = Impl->SchemaPollerRevision;
}

void TReplication::RevokeSourceVerified() {
    Impl->SourceVerifiedRevision.reset();
}

bool TReplication::IsSourceVerified() const {
    return Impl->SourceVerifiedRevision == Impl->CredentialsRevision;
}

void TReplication::SetSourceCheckFailed() {
    Impl->SourceCheckFailedRevision = Impl->SchemaPollerRevision;
}

bool TReplication::IsSourceCheckFailed() const {
    return Impl->SourceCheckFailedRevision == Impl->CredentialsRevision;
}

void TReplication::RequestSchemaRound() {
    Impl->SchemaRoundRequested = true;
}

void TReplication::OnSchemaRoundTimer() {
    Impl->SchemaRoundScheduled = false;
}

void TReplication::SetVersionCoversScope(bool value) {
    Impl->VersionCoversScope = value;
}

void TReplication::SetSchemaWalkAgain(bool value) {
    Impl->SchemaWalkAgain = value;
}

THashSet<ui64> TReplication::CollectFailedRemovalTables() const {
    return Impl->CollectFailedRemovalTables();
}

void TReplication::MarkLateTarget(ui64 id) {
    Impl->MarkLateTarget(id);
}

void TReplication::HoldTarget(ui64 id, const TString& error) {
    Impl->HeldTargets.emplace(id, TImpl::THold{error, Impl->SchemaRoundId});
}

bool TReplication::CanConfirmHold(ui64 id, ui64 roundId) const {
    const auto* hold = Impl->HeldTargets.FindPtr(id);
    return hold && roundId > hold->RoundId;
}

void TReplication::MarkInitialSyncDone(ui64 id) {
    Impl->SyncDoneTargets.insert(id);
}

bool TReplication::IsInitialSyncDone(ui64 id) const {
    return Impl->SyncDoneTargets.contains(id);
}

void TReplication::SetScanCheckCursor(ui64 id) {
    Impl->ScanCheckCursor = id;
}

bool TReplication::IsTargetHeld(ui64 id) const {
    return Impl->HeldTargets.contains(id);
}

const TString* TReplication::GetHeldError(ui64 id) const {
    const auto* hold = Impl->HeldTargets.FindPtr(id);
    return hold ? &hold->Error : nullptr;
}

bool TReplication::HasHeldTargets() const {
    return !Impl->HeldTargets.empty();
}

bool TReplication::ScheduleHeldRecheck() {
    return !std::exchange(Impl->HeldRecheckScheduled, true);
}

void TReplication::OnHeldRecheck() {
    Impl->HeldRecheckScheduled = false;
}

std::optional<TString> TReplication::ReleaseHeldTarget(ui64 id) {
    auto it = Impl->HeldTargets.find(id);
    if (it == Impl->HeldTargets.end()) {
        return std::nullopt;
    }
    auto error = std::move(it->second.Error);
    Impl->HeldTargets.erase(it);
    return error;
}

void TReplication::DisableSchemaSync() {
    Impl->Config.MutableSchemaSync()->SetEnabled(false);
    Impl->Config.MutableSchemaSync()->ClearFollowTopics();
}

void TReplication::ReportSchemaSyncFallback(const TActorContext& ctx) {
    if (auto actorId = std::exchange(Impl->SchemaSyncReporter, {})) {
        ctx.Send(actorId, new TEvents::TEvPoison());
    }
    Impl->SchemaSyncReporter = ctx.Register(CreateSchemaSyncFallbackReporter(GetId(), GetSchemeShardId(), GetPathId()));
}

void TReplication::SetDropOp(const TActorId& sender, const std::pair<ui64, ui32>& opId) {
    DropOp = {sender, opId};
}

const std::optional<TReplication::TDropOp>& TReplication::GetDropOp() const {
    return DropOp;
}

void TReplication::AddPendingAlterTarget(ui64 id) {
    Impl->PendingAlterTargets.insert(id);
}

void TReplication::RemovePendingAlterTarget(ui64 id) {
    Impl->PendingAlterTargets.erase(id);
}

bool TReplication::CheckAlterDone() const {
    return (Impl->State == EState::Ready || Impl->State == EState::Paused) && Impl->PendingAlterTargets.empty();
}

void TReplication::UpdateLag(ui64 targetId, std::optional<TDuration> lag) {
    Impl->UpdateLag(targetId, lag);
}

const std::optional<TDuration> TReplication::GetLag() const {
    return Impl->GetLag();
}

void TReplication::SetLagChangedCallback(std::function<void()> callback) {
    Impl->LagChangedCallback = std::move(callback);
}

void TReplication::SetProgressCallback(std::function<void()> callback) {
    Impl->ProgressCallback = std::move(callback);
}

void TReplication::SetLocation(const NKikimrReplication::TReplicationLocationConfig& location) {
    Impl->SetLocation(location);
}

const NKikimrReplication::TReplicationLocationConfig& TReplication::GetLocation() const {
    return Impl->Config.GetLocation();
}

bool IsSwitchover(const NKikimrReplication::TReplicationConfig& config) {
    return config.GetBootstrap() == NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER;
}

bool IsSchemaSync(const NKikimrReplication::TReplicationConfig& config) {
    return config.GetSchemaSync().GetEnabled();
}

bool FailsReplicationOnObjectError() {
    return AppData()->ReplicationConfig.GetSchemaSyncErrorPolicy()
        == NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_REPLICATION;
}

TReplication::EState InitialReplicationState(const NKikimrReplication::TReplicationConfig& config) {
    return config.GetInitialScan() || IsSwitchover(config)
        ? TReplication::EState::Ready
        : TReplication::EState::Paused;
}

}

Y_DECLARE_OUT_SPEC(, NKikimrReplication::TReplicationConfig::TargetCase, stream, value) {
    stream << static_cast<int>(value);
}

Y_DECLARE_OUT_SPEC(, NKikimrReplication::TConnectionParams::CredentialsCase, stream, value) {
    stream << static_cast<int>(value);
}
