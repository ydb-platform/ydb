#include "lag_provider.h"
#include "private_events.h"
#include "replication.h"
#include "schema_sync.h"
#include "schema_sync_reporter.h"
#include "schema_poller.h"
#include "resource_id_resolver.h"
#include "secret_resolver.h"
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

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/ptr.h>

namespace NKikimr::NReplication::NController {

class TReplication::TImpl: public TLagProvider {
    friend class TReplication;

    static TString BaseTablePath(const ITarget& indexTarget) {
        return CanonizePath(TString(ExtractParent(indexTarget.GetSrcIndexPath())));
    }

    struct TTarget: public TItemWithLag {
        THolder<ITarget> Ptr;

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

    // A stream create in flight may belong to a removal that waits for its result.
    bool HasSchemaSyncStreamWork() const {
        return IsSchemaSync(Config) && AnyOf(Targets, [this](const auto& item) {
            const auto state = item.second->GetStreamState();
            // DROP can remove streams directly, but a pending creator still needs a verified source.
            return state == EStreamState::Creating || (State != EState::Removing && state == EStreamState::Removing);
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
                TargetDiscoverer = ctx.Register(CreateTargetDiscoverer(ctx.SelfID, ReplicationId, YdbProxy, Config,
                    Config.GetReplicateChangefeeds() ? PathId : TPathId{}, ++DiscoveryRevision));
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
            if (const auto* cdc = TTargetCdcTopic::Cast(target.Ptr.Get())) {
                tables.insert(cdc->GetCdc().GetParentTargetId());
            } else if (target->GetKind() == ETargetKind::IndexTable) {
                failedIndexes.push_back(target.Ptr.Get());
            } else {
                tables.insert(id);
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

    void StartSchemaPoller(const TActorContext& ctx, TSchemaRoundRequest request) {
        SchemaRoundRequested = false;
        SchemaPollerRevision = CredentialsRevision;
        SchemaPoller = ctx.Register(CreateSchemaPoller(ctx.SelfID, ReplicationId, ++SchemaRoundId, YdbProxy, std::move(request)));
    }

    void ProgressSchemaSync(const TActorContext& ctx) {
        if (SchemaPoller) {
            return;
        }

        TSchemaRoundRequest request;
        request.RowConsistency = Config.GetConsistencySettings().GetLevelCase()
            == NKikimrReplication::TConsistencySettings::kRow;
        const bool remoteSource = !Config.GetSrcConnectionParams().GetEndpoint().empty();
        if (Config.GetReplicateChangefeeds() && request.RowConsistency && remoteSource) {
            request.CdcOwner = PathId;
        }

        const bool paused = SchemaSync.InitialRoundDone && (State == EState::Paused || DesiredState == EState::Paused);
        const bool removing = State == EState::Removing;
        const bool done = !removing && DesiredState == EState::Done;
        if (paused || State == EState::Error) {
            SchemaSync.CdcJoinPending = false;
        }

        const bool needsCdc = !CdcChildren.empty() || SchemaSync.CdcJoinPending;
        const bool registerCdc = !removing
            && !done
            && request.CdcOwner
            && SchemaSync.RegisteredCdc != needsCdc;
        if (!registerCdc && (!YdbProxy || State == EState::Error)) {
            return;
        }

        bool verifyOnly = false;
        if (!registerCdc && (done || paused || removing)) {
            if (SourceVerifiedRevision == CredentialsRevision || !HasSchemaSyncStreamWork()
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

        if (registerCdc) {
            // Releasing the last feed only needs the destination SchemeShard, even while paused.
            request.DiscoveryRevision = ++DiscoveryRevision;
            request.RegisterCdc = needsCdc;
            SchemaSync.RegisteredCdc.reset();
            return StartSchemaPoller(ctx, std::move(request));
        }

        const auto now = ctx.Now();
        for (const auto& target : Config.GetSpecific().GetTargets()) {
            request.Roots.emplace_back(target.GetSrcPath(), target.GetDstPath());
        }
        THashSet<ui64> linked;
        for (const auto& [_, object] : SchemaSync.Objects) {
            linked.insert(object.TargetId);
            if (object.State == ESchemaObjectState::Active) {
                request.Known.push_back({object.SrcPath, object.SrcIdentity, object.Kind});
                const auto* children = CdcChildren.FindPtr(object.TargetId);
                if (children && AnyOf(*children, [](const auto* child) { return child->ActivateOnDetach(); })) {
                    request.CdcTables.insert(CanonizePath(object.SrcPath));
                }
            }
        }
        for (const auto& [tid, target] : Targets) {
            if (linked.contains(tid) || EqualToOneOf(target->GetKind(), ETargetKind::IndexTable, ETargetKind::CdcTopic)) {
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
        request.Database = Database;
        request.SourceDatabase = Config.GetSrcConnectionParams().GetDatabase();
        request.SourceDatabaseIdentity = SchemaSync.SourceDatabaseIdentity;
        request.SourceRootIdentities = SchemaSync.SourceRootIdentities;
        request.KnownVersion = SchemaSync.Version;
        request.WalkDue = IsWalkDue(now);
        request.VersionWalkAllowed = IsIntervalDue(SchemaSync.LastWalkTime, now,
            TDuration::Seconds(AppData()->ReplicationConfig.GetSchemaSyncMinVersionWalkIntervalSeconds()));
        request.VerifyOnly = verifyOnly;
        request.FollowTopics = Config.GetSchemaSync().GetFollowTopics();
        request.JoinNewTopics = AppData()->FeatureFlags.GetEnableTopicReplication();
        for (const auto& [tid, target] : Targets) {
            if (EqualToOneOf(target->GetKind(), ETargetKind::Table, ETargetKind::IndexTable)
                && target->GetStreamState() == EStreamState::Ready && !SyncDoneTargets.contains(tid))
            {
                // The stream's parent is the table that carries it, the impl table for an index.
                request.ScanChecks.push_back({tid, TString(ExtractParent(target->GetStreamPath())), target->GetStreamName()});
            }
        }
        request.ScanCheckAfter = ScanCheckCursor;
        if (request.FollowTopics || request.CdcOwner) {
            request.ConsumerName = Config.GetConsumerName();
            // The consumer name does not affect the check.
            request.TopicMirrorError = TTopicMirrorSettings(Config.GetSrcConnectionParams(), "/", "replication").Error;
        }

        StartSchemaPoller(ctx, std::move(request));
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
    explicit TImpl(ui64 id, const TPathId& pathId, NKikimrReplication::TReplicationConfig&& config,
            TString&& database, ui32 controllerGeneration)
        : ReplicationId(id)
        , PathId(pathId)
        , Config(std::move(config))
        , Database(std::move(database))
        , DiscoveryRevision(static_cast<ui64>(controllerGeneration) << 32)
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
                CheckChangefeedRegistration = CdcChildren.empty();
                if (CheckChangefeedRegistration && IsSchemaSync(Config)) {
                    SchemaRoundRequested = true;
                }
            }
        }

        TLagProvider::RemoveLag(it->second, id);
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

        if (State == EState::Error && IsSchemaSync(Config)) {
            return ProgressSchemaSync(ctx);
        }

        // An outstanding registration must be cleared even if source credentials cannot be resolved.
        if (!YdbProxy && IsSchemaSync(Config) && EqualToOneOf(State, EState::Ready, EState::Paused)) {
            ProgressSchemaSync(ctx);
        }

        if (!YdbProxy && !(State == EState::Removing && !HasSourceStreams())) {
            THolder<IActor> ydbProxy;
            const auto& params = Config.GetSrcConnectionParams();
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
            }

            // Reconcile after the last skipped feed is removed, also on recovery after that commit.
            if (CheckChangefeedRegistration && Config.GetReplicateChangefeeds() && CdcChildren.empty()) {
                CheckChangefeedRegistration = false;
                ChangefeedReporter = ctx.Register(CreateChangefeedCleanupReporter(ReplicationId, PathId, ++DiscoveryRevision));
            }
            return ProgressTargets(ctx);
        case EState::Removing:
            if (!Targets) {
                return (void)ctx.Send(ctx.SelfID, new TEvPrivate::TEvDropReplication(ReplicationId));
            }
            if (IsSchemaSync(Config)) {
                ProgressSchemaSync(ctx);
            }
            return ProgressTargets(ctx);
        case EState::Done:
        case EState::Error:
            return;
        }
    }

    void Shutdown(const TActorContext& ctx) {
        StopTargetDescribers(ctx);
        for (auto& [_, target] : Targets) {
            target->Shutdown(ctx);
        }

        for (auto* x : TVector<TActorId*>{&SecretResolver, &ResourceIdResolver, &TargetDiscoverer, &SchemaPoller, &SchemaSyncReporter, &ChangefeedReporter, &YdbProxy}) {
            if (auto actorId = std::exchange(*x, {})) {
                ctx.Send(actorId, new TEvents::TEvPoison());
            }
        }
    }

    void SetState(EState state, TString issue = {}) {
        State = state;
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

    void SetConfig(NKikimrReplication::TReplicationConfig&& config) {
        KeepResourceId(Config, config);
        config.SetInitialScan(Config.GetInitialScan());
        config.SetReplicateChangefeeds(Config.GetReplicateChangefeeds());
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
    ui64 DiscoveryRevision;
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
    TActorId ChangefeedReporter;
    bool CheckChangefeedRegistration = true;

}; // TImpl

TReplication::TReplication(ui64 id, const TPathId& pathId, const NKikimrReplication::TReplicationConfig& config,
        const TString& database, ui32 controllerGeneration)
    : TReplication(id, pathId, NKikimrReplication::TReplicationConfig(config), TString(database), controllerGeneration)
{
}

TReplication::TReplication(ui64 id, const TPathId& pathId, NKikimrReplication::TReplicationConfig&& config,
        TString&& database, ui32 controllerGeneration)
    : Impl(std::make_shared<TImpl>(id, pathId, std::move(config), std::move(database), controllerGeneration))
{
}

static auto ParseConfig(const TString& config) {
    NKikimrReplication::TReplicationConfig cfg;
    Y_ABORT_UNLESS(cfg.ParseFromString(config));
    return cfg;
}

TReplication::TReplication(ui64 id, const TPathId& pathId, const TString& config,
        const TString& database, ui32 controllerGeneration)
    : TReplication(id, pathId, ParseConfig(config), TString(database), controllerGeneration)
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
    Impl->CheckChangefeedRegistration = false;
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

const TString& TReplication::GetDatabase() const {
    return Impl->Database;
}

void TReplication::SetState(EState state, TString issue) {
    Impl->SetState(state, issue);
}

TReplication::EState TReplication::GetState() const {
    return Impl->State;
}

const TString& TReplication::GetIssue() const {
    return Impl->Issue;
}

TReplication::EState TReplication::GetDesiredState() const {
    return Impl->DesiredState;
}

void TReplication::SetDesiredState(EState state) {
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

void TReplication::UpdateSecret(const TString& secretValue) {
    auto& params = *Impl->Config.MutableSrcConnectionParams();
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
