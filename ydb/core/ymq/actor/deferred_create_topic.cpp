#include "deferred_create_topic.h"

#include "create_topic_tx.h"
#include "executor.h"
#include "log.h"

#include <ydb/core/persqueue/public/schema/schema.h>
#include <ydb/core/ymq/actor/cfg/cfg.h>
#include <ydb/core/ymq/base/query_id.h>
#include <ydb/core/ymq/base/queue_path.h>
#include <ydb/core/ymq/queues/common/key_hashes.h>

#include "yql_result.h"

#include <util/generic/guid.h>
#include <util/generic/maybe.h>
#include <util/generic/utility.h>
#include <util/generic/ymath.h>

namespace NKikimr::NSQS {

namespace {

enum class EPhase {
    ReadingAttrs,
    CreatingScheme,
    MarkingDb,
};

struct TLoadedAttrs {
    ui64 MessageRetentionMs = 0;
    ui64 DelayMs = 0;
    TMaybe<ui64> VisibilityMs;
    ui64 ReceiveWaitMs = 0;
    bool HasContentBasedDeduplication = false;
    bool ContentBasedDeduplication = false;
    TString DlqName;
    ui64 MaxReceiveCount = 0;
};

static TString MakeMarkTopicCreatedProgram(const TString& root, bool isFifo) {
    const TString sub = isFifo ? ".FIFO" : ".STD";
    return TStringBuilder() << R"__(
--!syntax_v1
DECLARE $QUEUE_ID_NUMBER AS Uint64;
DECLARE $QUEUE_ID_NUMBER_HASH AS Uint64;
DECLARE $USER_NAME AS Utf8;
DECLARE $NAME AS Utf8;

UPDATE `)__" << root << R"__(/.Queues`
SET TopicCreated = true
WHERE Account = $USER_NAME
  AND QueueName = $NAME;

UPDATE `)__" << root << "/" << sub << R"__(/Attributes`
SET TopicCreated = true
WHERE QueueIdNumberHash = $QUEUE_ID_NUMBER_HASH
  AND QueueIdNumber = $QUEUE_ID_NUMBER;
)__";
}

class TDeferredCreateTopicActor : public NActors::TActorBootstrapped<TDeferredCreateTopicActor> {
public:
    TDeferredCreateTopicActor(
        const NActors::TActorId& sqsServiceId,
        TString userName,
        TString queueName,
        TString folderId,
        bool isFifo,
        ui64 version,
        ui32 tablesFormat,
        TIntrusivePtr<TTransactionCounters> transactionCounters
    )
        : SqsServiceId_(sqsServiceId)
        , UserName_(std::move(userName))
        , QueueName_(std::move(queueName))
        , FolderId_(std::move(folderId))
        , IsFifo_(isFifo)
        , Version_(version)
        , TablesFormat_(tablesFormat)
        , TransactionCounters_(std::move(transactionCounters))
    {
    }

    void Bootstrap() {
        Become(&TDeferredCreateTopicActor::StateFunc);
        RequestReadAttributes();
    }

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SQS_ACTOR;
    }

private:
    STATEFN(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TSqsEvents::TEvYqlExecuted, HandleExecuted);
            hFunc(NPQ::NSchema::TEvSchemaResponse, Handle);
            cFunc(TEvPoisonPill::EventType, PassAway);
        default:
            break;
        }
    }

    void RequestReadAttributes() {
        Phase_ = EPhase::ReadingAttrs;
        const TString reqId = CreateGuidAsString();
        TExecutorBuilder(SelfId(), reqId)
            .User(UserName_)
            .Queue(QueueName_)
            .QueryId(INTERNAL_GET_QUEUE_ATTRIBUTES_ID)
            .QueueVersion(Version_)
            .Fifo(IsFifo_)
            .TablesFormat(TablesFormat_)
            .CreateExecutorActor(true)
            .RetryOnTimeout()
            .Counters(TransactionCounters_)
            .Params()
                .Uint64("QUEUE_ID_NUMBER", Version_)
                .Uint64("QUEUE_ID_NUMBER_HASH", GetKeysHash(Version_))
                .Utf8("NAME", QueueName_)
                .Utf8("USER_NAME", UserName_)
            .ParentBuilder()
            .Start();
    }

    void HandleExecuted(TSqsEvents::TEvYqlExecuted::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        switch (Phase_) {
        case EPhase::ReadingAttrs:
            OnReadAttributes(record);
            break;
        case EPhase::CreatingScheme:
            Y_UNREACHABLE();
            break;
        case EPhase::MarkingDb:
            OnMarkDb(record);
            break;
        }
    }

    void OnReadAttributes(const NKikimrKqp::TEvQueryResponse& record) {
        if (record.GetYdbStatus() != Ydb::StatusIds::SUCCESS) {
            LOG_SQS_WARN("Deferred topic: read attributes failed for [" << UserName_ << "/" << QueueName_ << "]: " << record);
            Finish(false);
            return;
        }
        if (!YqlHasRows(record, 0)) {
            LOG_SQS_WARN("Deferred topic: queue [" << UserName_ << "/" << QueueName_ << "] has no attributes row");
            Finish(false);
            return;
        }
        auto attrs = YqlResultSet(record, 0);
        Y_ABORT_UNLESS(attrs.TryNextRow());
        LoadedAttrs_.MessageRetentionMs = attrs.ColumnParser("MessageRetentionPeriod").GetOptionalUint64().value_or(0);
        LoadedAttrs_.DelayMs = attrs.ColumnParser("DelaySeconds").GetOptionalUint64().value_or(0);
        if (auto visibility = attrs.ColumnParser("VisibilityTimeout").GetOptionalUint64()) {
            LoadedAttrs_.VisibilityMs = *visibility;
        }
        LoadedAttrs_.ReceiveWaitMs = attrs.ColumnParser("ReceiveMessageWaitTime").GetOptionalUint64().value_or(0);
        if (auto contentBased = attrs.ColumnParser("ContentBasedDeduplication").GetOptionalBool()) {
            LoadedAttrs_.HasContentBasedDeduplication = true;
            LoadedAttrs_.ContentBasedDeduplication = *contentBased;
        }
        if (auto dlqName = attrs.ColumnParser("DlqName").GetOptionalUtf8()) {
            LoadedAttrs_.DlqName = *dlqName;
        }
        if (auto maxReceive = attrs.ColumnParser("MaxReceiveCount").GetOptionalUint64()) {
            LoadedAttrs_.MaxReceiveCount = *maxReceive;
        }

        RequestCreateTopicScheme();
    }

    void RequestCreateTopicScheme() {
        Phase_ = EPhase::CreatingScheme;
        const TQueuePath path(Cfg().GetRoot(), UserName_, QueueName_);
        const TString versionName = TStringBuilder() << "v" << Version_;

        TTopicParams params;
        ui64 retentionMs = LoadedAttrs_.MessageRetentionMs;
        if (!retentionMs) {
            retentionMs = TDuration::Days(4).MilliSeconds();
        }
        const ui64 minRetentionMs = Cfg().GetMinMessageRetentionPeriodMs();
        if (retentionMs < minRetentionMs) {
            retentionMs = minRetentionMs;
        }
        params.MessageRetentionPeriod = Max<ui64>(1, retentionMs / 1000);
        params.HasContentBasedDeduplication = LoadedAttrs_.HasContentBasedDeduplication;
        params.ContentBasedDeduplication = LoadedAttrs_.ContentBasedDeduplication;
        params.DefaultDelayMessageTimeMs = LoadedAttrs_.DelayMs;
        if (LoadedAttrs_.VisibilityMs) {
            params.DefaultProcessingTimeoutSeconds = CeilDiv<ui64>(*LoadedAttrs_.VisibilityMs, 1000);
        }
        params.DefaultReceiveMessageWaitTimeMs = LoadedAttrs_.ReceiveWaitMs;
        params.ReadRequestAttemptIdPeriodMs = Cfg().GetGroupsReadAttemptIdsPeriodMs();
        params.MaxReceiveCount = LoadedAttrs_.MaxReceiveCount;
        if (LoadedAttrs_.DlqName && LoadedAttrs_.MaxReceiveCount) {
            params.RedriveTargetQueueName = LoadedAttrs_.DlqName;
        }
        params.AccountName = UserName_;
        params.FolderId = FolderId_;
        params.QueueName = QueueName_;

        auto tx = BuildCreateTopicTx(path.GetQueuePath(), versionName, IsFifo_, params);
        Register(NPQ::NSchema::CreateCreateTopicActor(SelfId(), {
            .Database = Cfg().GetRoot() == "/Root/SQS" ? "/Root" : Cfg().GetRoot(),
            .Request = std::move(tx),
            .IfNotExists = true,
        }));
    }

    void Handle(NPQ::NSchema::TEvSchemaResponse::TPtr& ev) {
        const auto& response = *ev->Get();
        if (response.Status == Ydb::StatusIds::SUCCESS) {
            RequestMarkTopicCreated();
        } else {
            LOG_SQS_WARN("Deferred topic: CreateTopic failed for [" << UserName_ << "/" << QueueName_ << "]: " << response.ErrorMessage);
            Finish(false);
        }
    }

    void RequestMarkTopicCreated() {
        Phase_ = EPhase::MarkingDb;
        const TString reqId = CreateGuidAsString();
        const TString program = MakeMarkTopicCreatedProgram(Cfg().GetRoot(), IsFifo_);
        TExecutorBuilder(SelfId(), reqId)
            .User(UserName_)
            .Queue(QueueName_)
            .QueueVersion(Version_)
            .Fifo(IsFifo_)
            .TablesFormat(TablesFormat_)
            .CreateExecutorActor(true)
            .RetryOnTimeout()
            .Counters(TransactionCounters_)
            .Text(program)
            .Params()
                .Uint64("QUEUE_ID_NUMBER", Version_)
                .Uint64("QUEUE_ID_NUMBER_HASH", GetKeysHash(Version_))
                .Utf8("NAME", QueueName_)
                .Utf8("USER_NAME", UserName_)
            .ParentBuilder()
            .Start();
    }

    void OnMarkDb(const NKikimrKqp::TEvQueryResponse& record) {
        if (record.GetYdbStatus() != Ydb::StatusIds::SUCCESS) {
            LOG_SQS_WARN("Deferred topic: mark TopicCreated failed for [" << UserName_ << "/" << QueueName_ << "]: " << record);
            Finish(false);
            return;
        }
        LOG_SQS_INFO("Deferred topic: created PersQueue topic for [" << UserName_ << "/" << QueueName_ << "]");
        Finish(true);
    }

    void Finish(bool success) {
        auto done = MakeHolder<TSqsEvents::TEvDeferredTopicCreationResult>();
        done->UserName = UserName_;
        done->QueueName = QueueName_;
        done->Success = success;
        Send(SqsServiceId_, done.Release());
        PassAway();
    }

private:
    const NActors::TActorId SqsServiceId_;
    const TString UserName_;
    const TString QueueName_;
    const TString FolderId_;
    const bool IsFifo_;
    const ui64 Version_;
    const ui32 TablesFormat_;
    TIntrusivePtr<TTransactionCounters> TransactionCounters_;

    EPhase Phase_ = EPhase::ReadingAttrs;
    TLoadedAttrs LoadedAttrs_;
};

} // namespace

NActors::IActor* CreateDeferredCreateTopicActor(
    const NActors::TActorId& sqsServiceId,
    TString userName,
    TString queueName,
    TString folderId,
    bool isFifo,
    ui64 version,
    ui32 tablesFormat,
    TIntrusivePtr<TTransactionCounters> transactionCounters
) {
    return new TDeferredCreateTopicActor(
        sqsServiceId,
        std::move(userName),
        std::move(queueName),
        std::move(folderId),
        isFifo,
        version,
        tablesFormat,
        std::move(transactionCounters)
    );
}

} // namespace NKikimr::NSQS
