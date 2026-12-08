#include "logging.h"
#include "private_events.h"
#include "stream_creator.h"
#include "target_with_stream.h"
#include "util.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/backup/common/omit_backup.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/util/proto_duration.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/sdk/cpp/src/library/persqueue/topic_parser_public/topic_parser.h>

#include <library/cpp/json/json_writer.h>

#include <util/generic/size_literals.h>
#include <util/string/cast.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TStreamCreator: public TActorBootstrapped<TStreamCreator> {
    static constexpr TDuration RetryDelay = TDuration::Seconds(10);

    static NYdb::NTable::TChangefeedDescription MakeChangefeed(
            const TString& name,
            const TDuration& retentionPeriod,
            const std::optional<TDuration>& resolvedTimestamps,
            NJson::TJsonMap attrs,
            bool schemaChanges,
            bool initialScan,
            bool enableOmitBackupAttribute,
            bool supportsKeyRangeAutopartitioning)
    {
        using namespace NYdb::NTable;

        if (supportsKeyRangeAutopartitioning) {
            attrs["supports_key_range_autopartitioning"] = true;
        }

        auto desc = TChangefeedDescription(name, EChangefeedMode::Updates, EChangefeedFormat::Json)
            .WithRetentionPeriod(retentionPeriod)
            .AddAttribute("__async_replication", NJson::WriteJson(attrs, false));

        if (enableOmitBackupAttribute) {
            desc.AddAttribute(std::string(NBackup::OMIT_BACKUP_ATTRIBUTE), std::string(NBackup::OMIT_BACKUP_VALUE));
        }

        if (initialScan) {
            desc.WithInitialScan();
        }

        if (schemaChanges) {
            desc.WithSchemaChanges();
        }

        if (resolvedTimestamps) {
            desc
                .WithVirtualTimestamps()
                .WithResolvedTimestamps(*resolvedTimestamps);
        }

        return desc;
    }

    void RequestPermission() {
        Send(Parent, new TEvPrivate::TEvRequestCreateStream());
        Become(&TThis::StateRequestPermission);
    }

    STATEFN(StateRequestPermission) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateRequestPermission"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvAllowCreateStream, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvPrivate::TEvAllowCreateStream::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        CreateStream();
    }

    void CreateStream() {
        switch (Kind) {
        case TReplication::ETargetKind::Table:
        case TReplication::ETargetKind::IndexTable:
            Send(YdbProxy, new TEvYdbProxy::TEvAlterTableRequest(SrcPath, NYdb::NTable::TAlterTableSettings()
                .AppendAddChangefeeds(Changefeed)),
                0,
                ++RequestCookie);
            break;
        case TReplication::ETargetKind::Transfer:
        case TReplication::ETargetKind::Topic:
            return CreateConsumer();
        }

        Become(&TThis::StateCreateStream);
    }

    STATEFN(StateCreateStream) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateCreateStream"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvAlterTableResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvYdbProxy::TEvAlterTableResponse::TPtr& ev) {
        if (ev->Cookie != RequestCookie) {
            return;
        }
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        auto& result = ev->Get()->Result;

        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                YDB_LOG_DEBUG("Retry CreateStream");
                return Retry();
            }

            YDB_LOG_ERROR("Error",
                {"status", result.GetStatus()},
                {"issues", result.GetIssues().ToOneLineString()});
            return Reply(std::move(result));
        } else {
            YDB_LOG_INFO("Success",
                {"issues", result.GetIssues().ToOneLineString()});
            return CreateConsumer();
        }
    }

    bool IsOwnedChangefeed() const {
        return Kind == TReplication::ETargetKind::Table
            || Kind == TReplication::ETargetKind::IndexTable;
    }

    enum class ETopicOperation {
        CreateConsumer,
        ConfigureConsumer,
        SetRetention,
    };

    void AlterTopic(ETopicOperation operation) {
        TopicOperation = operation;
        NYdb::NTopic::TAlterTopicSettings settings;
        switch (operation) {
        case ETopicOperation::CreateConsumer: {
            auto& consumer = settings.BeginAddConsumer(SrcConsumerName);
            if (Kind == TReplication::ETargetKind::Topic) {
                if (!ConsumerReplicationId.empty()) {
                    consumer.AddAttribute("_replication_id", ConsumerReplicationId);
                }
                consumer.Important(true);
                settings.BeginAlterAttributes().Add("_ydb_replication_consumer", SrcConsumerName);
            }
            if (IsOwnedChangefeed()) {
                consumer.Important(ConsumerImportant).AvailabilityPeriod(ConsumerAvailabilityPeriod);
            }
            break;
        }
        case ETopicOperation::ConfigureConsumer:
            settings.BeginAlterConsumer(SrcConsumerName)
                .SetImportant(ConsumerImportant)
                .SetAvailabilityPeriod(ConsumerAvailabilityPeriod);
            break;
        case ETopicOperation::SetRetention:
            settings.SetRetentionPeriod(StreamRetentionPeriod)
                .SetPartitionWriteSpeedBytesPerSecond(10_MB);
            break;
        }

        Send(YdbProxy, new TEvYdbProxy::TEvAlterTopicRequest(SrcStreamPath, settings), 0, ++RequestCookie);
        Become(&TThis::StateAlterTopic);
    }

    void CreateConsumer() {
        AlterTopic(ETopicOperation::CreateConsumer);
    }

    STATEFN(StateAlterTopic) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateAlterTopic"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvAlterTopicResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvYdbProxy::TEvAlterTopicResponse::TPtr& ev) {
        if (ev->Cookie != RequestCookie) {
            return;
        }
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        auto& result = ev->Get()->Result;

        if (TopicOperation == ETopicOperation::CreateConsumer && result.GetStatus() == NYdb::EStatus::ALREADY_EXISTS) {
            if (!ConsumerReplicationId.empty()) {
                return CheckConsumerExists();
            }
            if (IsOwnedChangefeed()) {
                // A previous attempt may have installed an ordinary or important
                // consumer. Reconcile its protection before shortening retention.
                return AlterTopic(ETopicOperation::ConfigureConsumer);
            }
            return Reply(NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues()));
        }

        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                YDB_LOG_DEBUG("Retry AlterTopic");
                return Retry();
            }

            YDB_LOG_ERROR("Error",
                {"status", result.GetStatus()},
                {"issues", result.GetIssues().ToOneLineString()});
            return Reply(std::move(result));
        }

        if (IsOwnedChangefeed() && TopicOperation != ETopicOperation::SetRetention) {
            // Keep the bootstrap retention until the consumer's protection
            // has been installed and confirmed by the source.
            return CheckConsumerExists(true);
        }

        Reply(std::move(result));
    }

    void CheckConsumerExists(bool verifySettings = false) {
        VerifyConsumerSettings = verifySettings;
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTopicRequest(SrcStreamPath, {}), 0, ++RequestCookie);
        Become(&TThis::StateCheckConsumerExists);
    }

    STATEFN(StateCheckConsumerExists) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateCheckConsumerExists"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTopicResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvYdbProxy::TEvDescribeTopicResponse::TPtr& ev) {
        if (ev->Cookie != RequestCookie) {
            return;
        }
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                YDB_LOG_WARN("Error of resolving topic",
                    {"streamPath", SrcStreamPath},
                    {"ev", ev->Get()->ToString()},
                    {"outcome", "retry"});
                return Retry();
            }

            YDB_LOG_ERROR("Error of resolving topic",
                {"streamPath", SrcStreamPath},
                {"ev", ev->Get()->ToString()},
                {"outcome", "stop"});
            NYdb::NIssue::TIssues issues = result.GetIssues();
            return Reply(NYdb::TStatus(result.GetStatus(), std::move(issues)));
        }

        const auto& consumers = result.GetTopicDescription().GetConsumers();
        const auto consumer = FindIf(consumers, [&](const auto& consumer) {
            return NPersQueue::ConvertNewConsumerName(consumer.GetConsumerName()) == SrcConsumerName;
        });

        if (consumer != consumers.end() && !ConsumerReplicationId.empty()) {
            const auto& attributes = consumer->GetAttributes();
            const auto id = attributes.find("_replication_id");
            if (id == attributes.end() || id->second != ConsumerReplicationId) {
                NYdb::NIssue::TIssues issues;
                issues.AddIssue("Consumer is owned by another replication or has no replication id");
                return Reply(NYdb::TStatus(NYdb::EStatus::PRECONDITION_FAILED, std::move(issues)));
            }
        }

        if (consumer != consumers.end() && VerifyConsumerSettings) {
            if (consumer->GetImportant() != ConsumerImportant || consumer->GetAvailabilityPeriod() != ConsumerAvailabilityPeriod) {
                NYdb::NIssue::TIssues issues;
                issues.AddIssue("Source did not apply the replication consumer's availability policy");
                return Reply(NYdb::TStatus(NYdb::EStatus::PRECONDITION_FAILED, std::move(issues)));
            }
            return AlterTopic(ETopicOperation::SetRetention);
        }

        if (consumer != consumers.end()) {
            Reply(NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues()));
        } else {
            NYdb::NIssue::TIssues issues;
            issues.AddIssue(TStringBuilder() << "consumer '" << SrcConsumerName << "' does not exist");
            Reply(NYdb::TStatus(NYdb::EStatus::SCHEME_ERROR, std::move(issues)));
        }
    }

    void Reply(NYdb::TStatus&& status) {
        if (status.IsSuccess() && Kind == TReplication::ETargetKind::Table) {
            return DescribeStreamTable();
        }

        Finish(std::move(status));
    }

    void DescribeStreamTable() {
        // Creation can replay an existing stream after the feature flag has
        // changed. Record its actual capability, not the requested setting.
        Send(
            YdbProxy,
            new TEvYdbProxy::TEvDescribeTableRequest(SrcPath, NYdb::NTable::TDescribeTableSettings()),
            0,
            ++RequestCookie);
        Become(&TThis::StateDescribeStreamTable);
    }

    STATEFN(StateDescribeStreamTable) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        if (ev->Cookie != RequestCookie) {
            return;
        }
        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                return Retry();
            }

            auto issues = result.GetIssues();
            return Finish(NYdb::TStatus(result.GetStatus(), std::move(issues)));
        }

        for (const auto& stream : result.GetTableDescription().GetChangefeedDescriptions()) {
            if (stream.GetName() == Changefeed.GetName()) {
                return Finish(NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues()), stream.GetSchemaChanges());
            }
        }
        NYdb::NIssue::TIssues issues;
        issues.AddIssue(TStringBuilder() << "changefeed '" << Changefeed.GetName() << "' does not exist");
        Finish(NYdb::TStatus(NYdb::EStatus::SCHEME_ERROR, std::move(issues)));
    }

    void Retry() {
        Schedule(RetryDelay, new TEvents::TEvWakeup(RequestCookie));
    }

    void RetryCurrentOperation() {
        const auto state = CurrentStateFunc();
        if (state == &TThis::StateCreateStream) {
            CreateStream();
        } else if (state == &TThis::StateAlterTopic) {
            AlterTopic(TopicOperation);
        } else if (state == &TThis::StateCheckConsumerExists) {
            CheckConsumerExists(VerifyConsumerSettings);
        } else if (state == &TThis::StateDescribeStreamTable) {
            DescribeStreamTable();
        }
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag == RequestCookie) {
            RetryCurrentOperation();
        }
    }

    void Handle(TEvPrivate::TEvUpdateYdbProxy::TPtr& ev) {
        if (YdbProxy != ev->Get()->YdbProxy) {
            YdbProxy = ev->Get()->YdbProxy;
            // Keep the controller's existing scheme-operation permission. Only
            // replay the pending source operation, which may have committed.
            RetryCurrentOperation();
        }
    }

    void Finish(NYdb::TStatus&& status, bool schemaChanges = false) {
        auto result = MakeHolder<TEvPrivate::TEvCreateStreamResult>(ReplicationId, TargetId, std::move(status));
        result->SchemaChanges = schemaChanges;
        Send(Parent, result.Release());
        PassAway();
    }

    void Cancel() {
        // Cancellation only releases the limiter; it must not change the
        // persisted stream state as a successful or failed creation would.
        Send(Parent, new TEvPrivate::TEvCancelCreateStream());
        PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_STREAM_CREATOR;
    }

<<<<<<< HEAD
    explicit TStreamCreator(
            const TActorId& parent,
            const TActorId& proxy,
            ui64 rid,
            ui64 tid,
            const TReplication::ITarget::IConfig::TPtr& config,
            const TString& streamName,
            const TString& streamPath,
            const TString& consumerName,
            const TDuration& retentionPeriod,
            const std::optional<TDuration>& resolvedTimestamps,
            bool supportsTopicAutopartitioning,
            bool schemaChanges,
            bool needCreate,
            bool initialScan,
            bool describeOnly,
            TDuration streamRetentionPeriod,
            TDuration consumerAvailabilityPeriod,
            bool consumerImportant,
            bool enableOmitBackupAttribute,
            bool supportsKeyRangeAutopartitioning)
        : Parent(parent)
        , YdbProxy(proxy)
        , ReplicationId(rid)
        , TargetId(tid)
        , Kind(config->GetKind())
        , SrcPath(config->GetSrcPath())
        , SrcStreamPath(streamPath)
        , SrcConsumerName(consumerName)
        , Changefeed(MakeChangefeed(streamName, retentionPeriod, resolvedTimestamps, NJson::TJsonMap{
            {"path", config->GetDstPath()},
            {"id", ToString(rid)},
=======
    explicit TStreamCreator(const TStreamCreatorSettings& settings)
        : Parent(settings.Parent)
        , YdbProxy(settings.Proxy)
        , ReplicationId(settings.ReplicationId)
        , TargetId(settings.TargetId)
        , Kind((*settings.Config)->GetKind())
        , SrcPath((*settings.Config)->GetSrcPath())
        , SrcStreamPath(settings.StreamPath)
        , SrcConsumerName(settings.ConsumerName)
        , ConsumerReplicationId(settings.ConsumerReplicationId)
        , Changefeed(MakeChangefeed(settings.StreamName, settings.RetentionPeriod, settings.ResolvedTimestamps, NJson::TJsonMap{
            {"path", (*settings.Config)->GetDstPath()},
            {"id", ToString(ReplicationId)},
>>>>>>> da89d58d62c (add replication id to consumer)
            // A schema barrier snapshots its partition membership, so topic
            // repartitioning is unsupported for schema-aware streams.
            {"supports_topic_autopartitioning", supportsTopicAutopartitioning && !schemaChanges},
        }, schemaChanges, initialScan, enableOmitBackupAttribute, supportsKeyRangeAutopartitioning))
        , StreamRetentionPeriod(streamRetentionPeriod)
        , ConsumerAvailabilityPeriod(consumerAvailabilityPeriod)
        , ConsumerImportant(consumerImportant)
        , NeedCreate(needCreate)
        , DescribeOnly(describeOnly)
        , LogPrefix(CreateActorLogPrefix("StreamCreator", ReplicationId, TargetId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        if (!DescribeOnly && IsOwnedChangefeed()
            && (StreamRetentionPeriod < TDuration::Seconds(1) || (!ConsumerImportant && !ConsumerAvailabilityPeriod)))
        {
            NYdb::NIssue::TIssues issues;
            issues.AddIssue("Replication stream retention must be at least one second and finite consumer availability must be positive");
            return Finish(NYdb::TStatus(NYdb::EStatus::BAD_REQUEST, std::move(issues)));
        }

        if (DescribeOnly) {
            DescribeStreamTable();
        } else if (NeedCreate) {
            RequestPermission();
        } else {
            CheckConsumerExists();
        }
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvUpdateYdbProxy, Handle);
            sFunc(TEvents::TEvPoison, Cancel);
        }
    }

private:
    const TActorId Parent;
    TActorId YdbProxy;
    ui64 RequestCookie = 0;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const TReplication::ETargetKind Kind;
    const TString SrcPath;
    const TString SrcStreamPath;
    const TString SrcConsumerName;
    const TString ConsumerReplicationId;
    const NYdb::NTable::TChangefeedDescription Changefeed;
    const TDuration StreamRetentionPeriod;
    const TDuration ConsumerAvailabilityPeriod;
    const bool ConsumerImportant;
    ETopicOperation TopicOperation = ETopicOperation::CreateConsumer;
    bool VerifyConsumerSettings = false;
    const bool NeedCreate;
    const bool DescribeOnly;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

}; // TStreamCreator

IActor* CreateStreamCreator(TReplication* replication, ui64 targetId, const TActorContext& ctx, bool describeOnly) {
    const auto* target = replication->FindTarget(targetId);
    Y_ABORT_UNLESS(target);
    // Use the persisted replication path and target ids; no separately stored id is needed.
    const TString consumerReplicationId = target->GetKind() == TReplication::ETargetKind::Topic
        ? replication->GetPathId().ToString() + ":" + ToString(target->GetId())
        : TString();

    const auto& config = replication->GetConfig();
    const auto& consistency = config.GetConsistencySettings();
    const auto resolvedTimestamps = consistency.HasGlobal()
        ? std::make_optional(TDuration::MilliSeconds(consistency.GetGlobal().GetCommitIntervalMilliSeconds()))
        : std::nullopt;
    const bool needCreate = !config.HasTransferSpecific() || !config.GetTransferSpecific().GetTarget().HasConsumerName();
    const bool supportsTopicAutopartitioning = !consistency.HasGlobal() && AppData()->FeatureFlags.GetEnableTopicAutopartitioningForReplication();
    const bool supportsKeyRangeAutopartitioning = consistency.HasGlobal() && !target->IsIndexBuild()
        && AppData()->FeatureFlags.GetEnableCdcKeyRangePartitioning();
    const bool schemaChanges = AppData()->FeatureFlags.GetEnableAsyncReplicationSchemaChanges();
    const bool initialScan = config.GetInitialScan() || target->IsIndexBuild();
    const bool consumerImportant = !config.HasTransferSpecific() && config.GetAvailabilityPeriod().HasUnlimited();
    // Preserve the cluster-wide finite window for legacy configurations without a policy.
    const auto consumerAvailabilityPeriod = consumerImportant ? TDuration::Zero()
        : config.GetAvailabilityPeriod().HasDuration() ? GetDuration(config.GetAvailabilityPeriod().GetDuration())
        : TDuration::Seconds(AppData()->ReplicationConfig.GetConsumerAvailabilityPeriodSeconds());

<<<<<<< HEAD
    return CreateStreamCreator(ctx.SelfID, replication->GetYdbProxy(),
        replication->GetId(), target->GetId(),
        target->GetConfig(), target->GetStreamName(), target->GetStreamPath(), target->GetStreamConsumerName(),
        TDuration::Seconds(AppData()->ReplicationConfig.GetRetentionPeriodSeconds()), resolvedTimestamps,
        supportsTopicAutopartitioning, needCreate, schemaChanges, initialScan, describeOnly,
        TDuration::Seconds(AppData()->ReplicationConfig.GetStreamRetentionPeriodSeconds()),
        consumerAvailabilityPeriod, consumerImportant, AppData()->ReplicationConfig.GetEnableOmitBackupAttribute(),
        supportsKeyRangeAutopartitioning);
=======
    return CreateStreamCreator({
        .Parent = ctx.SelfID,
        .Proxy = replication->GetYdbProxy(),
        .ReplicationId = replication->GetId(),
        .TargetId = target->GetId(),
        .Config = target->GetConfig(),
        .StreamName = target->GetStreamName(),
        .StreamPath = target->GetStreamPath(),
        .ConsumerName = target->GetStreamConsumerName(),
        .RetentionPeriod = TDuration::Seconds(AppData()->ReplicationConfig.GetRetentionPeriodSeconds()),
        .ResolvedTimestamps = resolvedTimestamps,
        .SupportsTopicAutopartitioning = supportsTopicAutopartitioning,
        .NeedCreate = needCreate,
        .SchemaChanges = schemaChanges,
        .InitialScan = initialScan,
        .DescribeOnly = describeOnly,
        .StreamRetentionPeriod = TDuration::Seconds(AppData()->ReplicationConfig.GetStreamRetentionPeriodSeconds()),
        .ConsumerAvailabilityPeriod = consumerAvailabilityPeriod,
        .ConsumerImportant = consumerImportant,
        .EnableOmitBackupAttribute = AppData()->ReplicationConfig.GetEnableOmitBackupAttribute(),
        .SupportsKeyRangeAutopartitioning = supportsKeyRangeAutopartitioning,
        .ConsumerReplicationId = consumerReplicationId,
    });
>>>>>>> da89d58d62c (add replication id to consumer)
}

IActor* CreateStreamCreator(const TActorId& parent, const TActorId& proxy, ui64 rid, ui64 tid,
        const TReplication::ITarget::IConfig::TPtr& config,
        const TString& streamName, const TString& streamPath, const TString& consumerName, const TDuration& retentionPeriod,
        const std::optional<TDuration>& resolvedTimestamps,
        bool supportsTopicAutopartitioning, bool needCreate, bool schemaChanges, bool initialScan, bool describeOnly,
        TDuration streamRetentionPeriod, TDuration consumerAvailabilityPeriod, bool consumerImportant, bool enableOmitBackupAttribute,
        bool supportsKeyRangeAutopartitioning)
{
    return new TStreamCreator(parent, proxy, rid, tid, config,
        streamName, streamPath, consumerName, retentionPeriod, resolvedTimestamps, supportsTopicAutopartitioning,
        schemaChanges, needCreate, initialScan, describeOnly, streamRetentionPeriod, consumerAvailabilityPeriod, consumerImportant,
        enableOmitBackupAttribute, supportsKeyRangeAutopartitioning);
}

}
