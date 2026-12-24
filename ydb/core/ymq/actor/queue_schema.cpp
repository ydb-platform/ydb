#include <ydb/core/ymq/actor/cfg/cfg.h>
#include "create_topic_tx.h"
#include "executor.h"
#include "log.h"
#include "params.h"
#include "queue_schema.h"
#include "serviceid.h"
#include "yql_result.h"

#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/ymq/base/limits.h>
#include <ydb/core/ymq/queues/common/db_queries_maker.h>
#include <ydb/core/ymq/queues/common/key_hashes.h>
#include <ydb/core/ymq/queues/fifo/schema.h>
#include <ydb/core/ymq/queues/std/schema.h>

#include <util/generic/utility.h>
#include <util/generic/guid.h>


namespace NKikimr::NSQS {

constexpr TStringBuf FIFO_TABLES_DIR = ".FIFO";
constexpr TStringBuf STD_TABLES_DIR = ".STD";

static bool IsGoodStatusCode(ui32 code) {
    switch (NTxProxy::TResultStatus::EStatus(code)) {
        case NTxProxy::TResultStatus::EStatus::ExecComplete:
        case NTxProxy::TResultStatus::EStatus::ExecAlready:
            return true;
        default:
            return false;
    }
}

TCreateQueueSchemaActorV2::TCreateQueueSchemaActorV2(const TString& accountName,
                                                     const TQueuePath& path,
                                                     const TCreateQueueRequest& req,
                                                     const TActorId& sender,
                                                     const TString& requestId,
                                                     const TString& customQueueName,
                                                     const TString& folderId,
                                                     const bool isCloudMode,
                                                     const bool enableQueueAttributesValidation,
                                                     TIntrusivePtr<TUserCounters> userCounters,
                                                     TIntrusivePtr<TSqsEvents::TQuoterResourcesForActions> quoterResources,
                                                     const TString& tagsJson,
                                                     const TString& userSid,
                                                     const TString& maskedToken,
                                                     const TString& authType,
                                                     const TString& sourceAddress)
    : AccountName_(accountName)
    , QueuePath_(path)
    , Request_(req)
    , Sender_(sender)
    , CustomQueueName_(customQueueName)
    , FolderId_(folderId)
    , RequestId_(requestId)
    , GeneratedQueueId_(CreateGuidAsString())
    , QueueCreationTimestamp_(TInstant::Now())
    , IsCloudMode_(isCloudMode)
    , EnableQueueAttributesValidation_(enableQueueAttributesValidation)
    , UserCounters_(std::move(userCounters))
    , QuoterResources_(std::move(quoterResources))
    , TagsJson_(tagsJson)
    , UserSid_(userSid)
    , MaskedToken_(maskedToken)
    , AuthType_(authType)
    , SourceAddress_(sourceAddress)
{
    IsFifo_ = AsciiHasSuffixIgnoreCase(IsCloudMode_ ? CustomQueueName_ : QueuePath_.QueueName, ".fifo");

    if (IsFifo_) {
        RequiredShardsCount_ = 1;
        RequiredTables_ = GetFifoTables();
    } else {
        RequiredShardsCount_ = Request_.GetShards();
        RequiredTables_ = GetStandardTables(RequiredShardsCount_, req.GetPartitions(), req.GetEnableAutosplit(), req.GetSizeToSplit());
    }
}

TCreateQueueSchemaActorV2::~TCreateQueueSchemaActorV2() = default;

static THolder<TSqsEvents::TEvQueueCreated> MakeErrorResponse(const TErrorClass& errorClass) {
    auto resp = MakeHolder<TSqsEvents::TEvQueueCreated>();
    resp->Success = false;
    resp->State = EQueueState::Active;
    resp->ErrorClass = &errorClass;

    return resp;
}

template<typename TMaybeAttribute, typename TValueType>
static void SetDefaultIfMissing(TMaybeAttribute& attribute, const TValueType& defaultVal) {
    if (!attribute) {
        attribute = defaultVal;
    }
}

static ui64 SecondsToMs(ui64 seconds) {
    return TDuration::Seconds(seconds).MilliSeconds();
}

void TCreateQueueSchemaActorV2::InitMissingQueueAttributes(const NKikimrConfig::TSqsConfig& config) {
    // https://docs.aws.amazon.com/en_us/AWSSimpleQueueService/latest/APIReference/API_CreateQueue.html

    SetDefaultIfMissing(ValidatedAttributes_.DelaySeconds, 0);
    SetDefaultIfMissing(ValidatedAttributes_.MaximumMessageSize, 256 * 1024); // 256 KB
    SetDefaultIfMissing(ValidatedAttributes_.MessageRetentionPeriod,
                        Max(TDuration::MilliSeconds(config.GetMinMessageRetentionPeriodMs()).Seconds(), TDuration::Days(4).Seconds()));
    SetDefaultIfMissing(ValidatedAttributes_.ReceiveMessageWaitTimeSeconds, 0); // seconds
    SetDefaultIfMissing(ValidatedAttributes_.VisibilityTimeout, 30); // seconds
    SetDefaultIfMissing(ValidatedAttributes_.ContentBasedDeduplication, false); // bool

    // RedrivePolicy could be unspecified
}

void TCreateQueueSchemaActorV2::Bootstrap() {
    Become(&TCreateQueueSchemaActorV2::Preamble);

    THashMap<TString, TString> attributes;
    for (const auto& attr : Request_.attributes()) {
        attributes[attr.GetName()] = attr.GetValue();
    }

    const bool clampValues = !EnableQueueAttributesValidation_;
    ValidatedAttributes_ = TQueueAttributes::FromAttributesAndConfig(attributes, Cfg(), IsFifo_, clampValues);

    if (!ValidatedAttributes_.Validate()) {
        auto resp = MakeErrorResponse(NErrors::VALIDATION_ERROR);
        resp->Error = ValidatedAttributes_.ErrorText;

        Send(Sender_, std::move(resp));
        PassAway();
        return;
    }

    if (ValidatedAttributes_.HasClampedAttributes()) {
        RLOG_SQS_WARN("Clamped some queue attribute values for account " << QueuePath_.UserName << " and queue name " << QueuePath_.QueueName);
    }

    InitMissingQueueAttributes(Cfg());

    if (ValidatedAttributes_.RedrivePolicy.TargetQueueName) {
        const TString createdQueueName = IsCloudMode_ ? CustomQueueName_ : QueuePath_.QueueName;
        auto resp = MakeErrorResponse(NErrors::VALIDATION_ERROR);
        if (ValidatedAttributes_.RedrivePolicy.TargetQueueName->empty()) {
            resp->Error = "Empty target dead letter queue name.";
        } else if (*ValidatedAttributes_.RedrivePolicy.TargetQueueName == createdQueueName) {
            resp->Error = "Using the queue itself as a dead letter queue is not allowed.";
        } else {
            Send(MakeSqsServiceID(SelfId().NodeId()),
                                      new TSqsEvents::TEvGetQueueId(RequestId_, QueuePath_.UserName,
                                      *ValidatedAttributes_.RedrivePolicy.TargetQueueName, FolderId_));
            return;
        }

        Send(Sender_, std::move(resp));
        PassAway();

        return;
    }

    RequestQueueParams();
}

static const char* const ReadQueueParamsQueryCloud = R"__(
--!syntax_v1
DECLARE $CUSTOMNAME AS Utf8;
DECLARE $FOLDERID AS Utf8;
DECLARE $DEFAULT_MAX_QUEUES_COUNT AS Uint64;
DECLARE $USER_NAME AS Utf8;

$maxQueuesCount = IF(
    EXISTS(SELECT * FROM `%1$s/.Settings` WHERE Account = $USER_NAME AND Name = CAST("MaxQueuesCount" AS Utf8)),
    COALESCE(CAST((SELECT Value FROM `%1$s/.Settings` WHERE Account = $USER_NAME AND Name = CAST("MaxQueuesCount" AS Utf8)) AS Uint64), 0UL),
    $DEFAULT_MAX_QUEUES_COUNT
);
$queuesCount = SELECT COUNT(*) FROM `%1$s/.Queues` WHERE Account = $USER_NAME;
$existing = (
    SELECT QueueName, Version, TablesFormat
    FROM `%1$s/.Queues`
    WHERE Account = $USER_NAME
      AND CustomQueueName = $CUSTOMNAME
      AND FolderId = $FOLDERID
);

SELECT
    EXISTS(SELECT * FROM $existing) AS exists,
    COALESCE((SELECT QueueName FROM $existing), CAST("" AS Utf8)) AS resourceId,
    $maxQueuesCount <= $queuesCount AS overLimit,
    COALESCE((SELECT Version FROM $existing), 0UL) AS version,
    COALESCE((SELECT TablesFormat FROM $existing), 0U) AS tablesFormat;
)__";

static const char* const ReadQueueParamsQueryYandex = R"__(
--!syntax_v1
DECLARE $NAME AS Utf8;
DECLARE $DEFAULT_MAX_QUEUES_COUNT AS Uint64;
DECLARE $USER_NAME AS Utf8;

$maxQueuesCount = IF(
    EXISTS(SELECT * FROM `%1$s/.Settings` WHERE Account = $USER_NAME AND Name = CAST("MaxQueuesCount" AS Utf8)),
    COALESCE(CAST((SELECT Value FROM `%1$s/.Settings` WHERE Account = $USER_NAME AND Name = CAST("MaxQueuesCount" AS Utf8)) AS Uint64), 0UL),
    $DEFAULT_MAX_QUEUES_COUNT
);
$queuesCount = SELECT COUNT(*) FROM `%1$s/.Queues` WHERE Account = $USER_NAME;
$queue = (
    SELECT QueueState, Version, TablesFormat
    FROM `%1$s/.Queues`
    WHERE Account = $USER_NAME
      AND QueueName = $NAME
);

SELECT
    COALESCE((SELECT QueueState FROM $queue) IN (1, 3), false) AS exists,
    $maxQueuesCount <= $queuesCount AS overLimit,
    COALESCE((SELECT Version FROM $queue), 0UL) AS version,
    COALESCE((SELECT TablesFormat FROM $queue), 0U) AS tablesFormat;
)__";

void TCreateQueueSchemaActorV2::RequestQueueParams() {
    TExecutorBuilder builder(SelfId(), RequestId_);
    builder
        .User(QueuePath_.UserName)
        .Queue(QueuePath_.QueueName)
        .RetryOnTimeout()
        .Counters(UserCounters_)
        .CreateExecutorActor(true);
    if (IsCloudMode_) {
        builder
            .Text(Sprintf(ReadQueueParamsQueryCloud, Cfg().GetRoot().c_str()))
            .Params()
                .Utf8("CUSTOMNAME", CustomQueueName_)
                .Utf8("FOLDERID", FolderId_)
                .Uint64("DEFAULT_MAX_QUEUES_COUNT", Cfg().GetAccountSettingsDefaults().GetMaxQueuesCount())
                .Utf8("USER_NAME", QueuePath_.UserName)
            .ParentBuilder()
            .StartExecutorActor();
    } else {
        builder
            .Text(Sprintf(ReadQueueParamsQueryYandex, Cfg().GetRoot().c_str()))
            .Params()
                .Utf8("NAME", QueuePath_.QueueName)
                .Uint64("DEFAULT_MAX_QUEUES_COUNT", Cfg().GetAccountSettingsDefaults().GetMaxQueuesCount())
                .Utf8("USER_NAME", QueuePath_.UserName)
            .ParentBuilder()
            .StartExecutorActor();
    }
}

STATEFN(TCreateQueueSchemaActorV2::Preamble) {
    switch (ev->GetTypeRewrite()) {
        hFunc(TSqsEvents::TEvQueueId,  HandleQueueId);
        hFunc(TSqsEvents::TEvYqlExecuted, OnReadQueueParams);
        hFunc(TEvQuota::TEvClearance, OnCreateQueueQuota);
        hFunc(TSqsEvents::TEvAtomicCounterIncrementResult, OnAtomicCounterIncrement);
        cFunc(TEvPoisonPill::EventType, PassAway);
    }
}

void TCreateQueueSchemaActorV2::HandleQueueId(TSqsEvents::TEvQueueId::TPtr& ev) {
    THolder<TSqsEvents::TEvQueueCreated> resp;
    if (ev->Get()->Failed) {
        RLOG_SQS_WARN("Get queue id failed");
        resp = MakeErrorResponse(NErrors::INTERNAL_FAILURE);
    } else if (!ev->Get()->Exists) {
        resp = MakeErrorResponse(NErrors::VALIDATION_ERROR);
        resp->Error = "Target DLQ does not exist";
    } else {
        RequestQueueParams();
        return;
    }

    Y_ABORT_UNLESS(resp);
    Send(Sender_, std::move(resp));
    PassAway();
}

void TCreateQueueSchemaActorV2::OnReadQueueParams(TSqsEvents::TEvYqlExecuted::TPtr& ev) {
    const auto& record = ev->Get()->Record;

    THolder<TSqsEvents::TEvQueueCreated> resp;

    if (ev->Get()->IsOk() && YqlHasRows(record)) {
        auto parser = YqlResultSet(record);
        Y_ABORT_UNLESS(parser.TryNextRow());
        if (YqlBool(parser.ColumnParser("exists"))) {
            if (IsCloudMode_) {
                ExistingQueueResourceId_ = YqlUtf8(parser.ColumnParser("resourceId"));
            }
            const ui64 currentVersion = YqlUint64(parser.ColumnParser("version"));
            const ui32 currentTablesFormat = YqlUint32(parser.ColumnParser("tablesFormat"));
            MatchQueueAttributes(currentVersion, currentTablesFormat);
            return;
        } else {
            if (YqlBool(parser.ColumnParser("overLimit"))) {
                resp = MakeErrorResponse(NErrors::OVER_LIMIT);
                resp->Error = "Too many queues.";
            } else {
                if (Cfg().GetQuotingConfig().GetEnableQuoting() && QuoterResources_) {
                    RequestCreateQueueQuota();
                } else {
                    RunAtomicCounterIncrement();
                }
                return;
            }
        }
    } else {
        resp = MakeErrorResponse(NErrors::INTERNAL_FAILURE);
        resp->Error = "Failed to read queue params.";
        RLOG_SQS_ERROR("Failed to read queue params: " << record);
    }

    Y_ABORT_UNLESS(resp);
    Send(Sender_, std::move(resp));
    PassAway();
}

void TCreateQueueSchemaActorV2::RequestCreateQueueQuota() {
    TDuration deadline = TDuration::Max();
    const auto& quotingConfig = Cfg().GetQuotingConfig();
    if (quotingConfig.HasQuotaDeadlineMs()) {
        deadline = TDuration::MilliSeconds(quotingConfig.GetQuotaDeadlineMs());
    }
    Send(MakeQuoterServiceID(),
        new TEvQuota::TEvRequest(
            TEvQuota::EResourceOperator::And,
            { TEvQuota::TResourceLeaf(QuoterResources_->CreateQueueAction.QuoterId, QuoterResources_->CreateQueueAction.ResourceId, 1) },
            deadline));
}

void TCreateQueueSchemaActorV2::OnCreateQueueQuota(TEvQuota::TEvClearance::TPtr& ev) {
        switch (ev->Get()->Result) {
        case TEvQuota::TEvClearance::EResult::GenericError:
        case TEvQuota::TEvClearance::EResult::UnknownResource: {
            RLOG_SQS_ERROR("Failed to get quota for queue creation: " << ev->Get()->Result);
            Send(Sender_, MakeErrorResponse(NErrors::INTERNAL_FAILURE));
            PassAway();
            break;
        }
        case TEvQuota::TEvClearance::EResult::Deadline: {
            RLOG_SQS_WARN("Failed to get quota for queue creation: deadline expired");
            Send(Sender_, MakeErrorResponse(NErrors::THROTTLING_EXCEPTION));
            PassAway();
            break;
        }
        case TEvQuota::TEvClearance::EResult::Success: {
            RLOG_SQS_DEBUG("Successfully got quota for create queue request");
            RunAtomicCounterIncrement();
            break;
        }
        }
}

void TCreateQueueSchemaActorV2::RunAtomicCounterIncrement() {
    Register(new TAtomicCounterActor(SelfId(), QueuePath_.GetRootPath(), RequestId_));
}

void TCreateQueueSchemaActorV2::OnAtomicCounterIncrement(TSqsEvents::TEvAtomicCounterIncrementResult::TPtr& ev) {
    auto event = ev->Get();
    if (event->Success) {
        Become(&TCreateQueueSchemaActorV2::CreateComponentsState);
        Version_ = event->NewValue;
        VersionName_ = "v" + ToString(Version_); // add "v" prefix to provide the difference with deprecated version shards
        VersionedQueueFullPath_ = TString::Join(QueuePath_.GetQueuePath(), '/', VersionName_);
        CreateComponents();
        return;
    } else {
        auto resp = MakeErrorResponse(NErrors::INTERNAL_FAILURE);
        resp->Error = "Failed to create unique id.";
        resp->State = EQueueState::Creating;
        Send(Sender_, std::move(resp));
    }

    PassAway();
}

static const char* const GetTablesFormatQuery = R"__(
--!syntax_v1
DECLARE $DEFAULT_TABLES_FORMAT AS Uint32;
DECLARE $USER_NAME AS Utf8;

$hasSetting = EXISTS(
    SELECT * FROM `%1$s/.Settings`
    WHERE Account = $USER_NAME
      AND Name = CAST("CreateQueuesWithTabletFormat" AS Utf8)
);
$settingValue = (
    SELECT Value FROM `%1$s/.Settings`
    WHERE Account = $USER_NAME
      AND Name = CAST("CreateQueuesWithTabletFormat" AS Utf8)
);

SELECT IF(
    $hasSetting,
    CAST($settingValue AS Uint32?),
    CAST($DEFAULT_TABLES_FORMAT AS Uint32?)
) AS tablesFormat;
)__";

void TCreateQueueSchemaActorV2::RequestTablesFormatSettings(const TString& accountName) {
    TExecutorBuilder(SelfId(), RequestId_)
        .User(QueuePath_.UserName)
        .Queue(QueuePath_.QueueName)
        .RetryOnTimeout()
        .Counters(UserCounters_)
        .CreateExecutorActor(true)
        .Text(Sprintf(GetTablesFormatQuery, Cfg().GetRoot().c_str()))
        .Params()
            .Utf8("USER_NAME", accountName)
            .Uint32("DEFAULT_TABLES_FORMAT", 1)
        .ParentBuilder()
        .StartExecutorActor();
}

void TCreateQueueSchemaActorV2::RegisterMakeDirActor(const TString& workingDir, const TString& dirName) {
    auto ev = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
    auto* trans = ev->Record.MutableTransaction()->MutableModifyScheme();

    trans->SetWorkingDir(workingDir);
    trans->SetOperationType(NKikimrSchemeOp::ESchemeOpMkDir);
    trans->MutableMkDir()->SetName(dirName);

    Register(new TSchemeExecutionActor(SelfId(), RequestId_, std::move(ev), false, QueuePath_, GetTransactionCounters(UserCounters_)));
}

void TCreateQueueSchemaActorV2::RegisterMakeTopicActor(const TString& workingDir, const TString& dirName) {
    TTopicParams params;
    params.MessageRetentionPeriod = Max<ui64>(1, *ValidatedAttributes_.MessageRetentionPeriod);
    if (ValidatedAttributes_.ContentBasedDeduplication) {
        params.HasContentBasedDeduplication = true;
        params.ContentBasedDeduplication = *ValidatedAttributes_.ContentBasedDeduplication;
    }
    if (ValidatedAttributes_.DelaySeconds) {
        params.DefaultDelayMessageTimeMs = SecondsToMs(*ValidatedAttributes_.DelaySeconds);
    }
    if (ValidatedAttributes_.VisibilityTimeout) {
        params.DefaultProcessingTimeoutSeconds = *ValidatedAttributes_.VisibilityTimeout;
    }
    if (ValidatedAttributes_.ReceiveMessageWaitTimeSeconds) {
        params.DefaultReceiveMessageWaitTimeMs = SecondsToMs(*ValidatedAttributes_.ReceiveMessageWaitTimeSeconds);
    }
    params.ReadRequestAttemptIdPeriodMs = Cfg().GetGroupsReadAttemptIdsPeriodMs();
    if (ValidatedAttributes_.RedrivePolicy.MaxReceiveCount) {
        params.MaxReceiveCount = *ValidatedAttributes_.RedrivePolicy.MaxReceiveCount;
    }
    if (ValidatedAttributes_.RedrivePolicy.TargetQueueName) {
        params.RedriveTargetQueueName = *ValidatedAttributes_.RedrivePolicy.TargetQueueName;
    }
    params.AccountName = AccountName_;
    params.FolderId = FolderId_;
    params.QueueName = QueuePath_.QueueName;

    auto request = BuildCreateTopicTx(workingDir, dirName, IsFifo_, params);
    Register(NPQ::NSchema::CreateCreateTopicActor(SelfId(), {
        .Database = Cfg().GetRoot() == "/Root/SQS" ? "/Root" : Cfg().GetRoot(),
        .Request = std::move(request),
        .IfNotExists = true,
    }));
}

void TCreateQueueSchemaActorV2::RequestLeaderTabletId() {
    RLOG_SQS_TRACE("Requesting leader tablet id for path id " << TableWithLeaderPathId_.second);
    THolder<TEvTxUserProxy::TEvNavigate> request(new TEvTxUserProxy::TEvNavigate());
    request->Record.MutableDescribePath()->SetSchemeshardId(TableWithLeaderPathId_.first);
    request->Record.MutableDescribePath()->SetPathId(TableWithLeaderPathId_.second);
    Send(MakeTxProxyID(), std::move(request));
}

void TCreateQueueSchemaActorV2::CreateComponents() {
    switch (CurrentCreationStep_) {
        case ECreateComponentsStep::GetTablesFormatSetting: {
            RequestTablesFormatSettings(QueuePath_.UserName);
            break;
        }
        case ECreateComponentsStep::MakeQueueDir: {
            RegisterMakeDirActor(QueuePath_.GetUserPath(), QueuePath_.QueueName);
            break;
        }
        case ECreateComponentsStep::MakeQueueVersionDir: {
            RegisterMakeDirActor(QueuePath_.GetQueuePath(), VersionName_);
            break;
        }
        case ECreateComponentsStep::MakeShards: {
            for (ui64 shardIdx = 0; shardIdx < RequiredShardsCount_; ++shardIdx) {
                RegisterMakeDirActor(VersionedQueueFullPath_, ToString(shardIdx));
            }
            break;
        }
        case ECreateComponentsStep::MakeTables: {
            for (const TTable& table : RequiredTables_) {
                auto ev = MakeCreateTableEvent(VersionedQueueFullPath_, table, RequiredShardsCount_);
                auto* cmd = ev->Record.MutableTransaction()->MutableModifyScheme()->MutableCreateTable();
                cmd->MutablePartitionConfig()->MutablePipelineConfig()->SetEnableOutOfOrder(Request_.GetEnableOutOfOrderTransactionsExecution());

                const TActorId actorId = Register(new TSchemeExecutionActor(
                    SelfId(), RequestId_, std::move(ev), false, QueuePath_, GetTransactionCounters(UserCounters_)));

                if (table.HasLeaderTablet && !CreateTableWithLeaderTabletActorId_) {
                    CreateTableWithLeaderTabletActorId_ = actorId;
                }
            }

            break;
        }
        case ECreateComponentsStep::DiscoverLeaderTabletId: {
            RequestLeaderTabletId();
            break;
        }
        case ECreateComponentsStep::AddQuoterResource: {
            AddRPSQuota();
            break;
        }
        case ECreateComponentsStep::MakeTopic: {
            RegisterMakeTopicActor(QueuePath_.GetQueuePath(), VersionName_);
            break;
        }
        case ECreateComponentsStep::Commit: {
            CommitNewVersion();
            break;
        }
    }
}

STATEFN(TCreateQueueSchemaActorV2::CreateComponentsState) {
    switch (ev->GetTypeRewrite()) {
        hFunc(TSqsEvents::TEvExecuted, OnExecuted);
        hFunc(TSqsEvents::TEvYqlExecuted, OnYqlExecuted);
        hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, OnDescribeSchemeResult);
        hFunc(NKesus::TEvKesus::TEvAddQuoterResourceResult, HandleAddQuoterResource);
        hFunc(NPQ::NSchema::TEvSchemaResponse, Handle);
        cFunc(TEvPoisonPill::EventType, PassAway);
    }
}

void TCreateQueueSchemaActorV2::Step() {
    RLOG_SQS_TRACE("Next step. Step: " << (int)CurrentCreationStep_);
    switch (CurrentCreationStep_) {
        case ECreateComponentsStep::GetTablesFormatSetting: {
            CurrentCreationStep_ = ECreateComponentsStep::MakeQueueDir;
            break;
        }
        case ECreateComponentsStep::MakeQueueDir: {
            CurrentCreationStep_ = ECreateComponentsStep::MakeQueueVersionDir;
            break;
        }
        case ECreateComponentsStep::MakeQueueVersionDir: {
            if (TablesFormat_ == 0) {
                if (IsFifo_) {
                    CurrentCreationStep_ = ECreateComponentsStep::MakeTables;
                } else {
                    CurrentCreationStep_ = ECreateComponentsStep::MakeShards;
                }
            } else {
                if (Cfg().GetQuotingConfig().GetEnableQuoting() && Cfg().GetQuotingConfig().HasKesusQuoterConfig()) {
                    CurrentCreationStep_ = ECreateComponentsStep::AddQuoterResource;
                } else {
                    CurrentCreationStep_ = ECreateComponentsStep::MakeTopic;
                }
            }
            break;
        }
        case ECreateComponentsStep::MakeShards: {
            if (++CreatedShardsCount_ != RequiredShardsCount_) {
                return; // do not progress
            }

            CurrentCreationStep_ = ECreateComponentsStep::MakeTables;
            break;
        }

        case ECreateComponentsStep::MakeTables: {
            if (++CreatedTablesCount_ != RequiredTables_.size()) {
                return; // do not progress
            }

            Y_ABORT_UNLESS(TableWithLeaderPathId_.first && TableWithLeaderPathId_.second);
            CurrentCreationStep_ = ECreateComponentsStep::DiscoverLeaderTabletId;
            break;
        }
        case ECreateComponentsStep::DiscoverLeaderTabletId: {
            if (Cfg().GetQuotingConfig().GetEnableQuoting() && Cfg().GetQuotingConfig().HasKesusQuoterConfig()) {
                CurrentCreationStep_ = ECreateComponentsStep::AddQuoterResource;
            } else {
                CurrentCreationStep_ = ECreateComponentsStep::MakeTopic;
            }
            break;
        }
        case ECreateComponentsStep::AddQuoterResource: {
            CurrentCreationStep_ = ECreateComponentsStep::MakeTopic;
            break;
        }
        case ECreateComponentsStep::MakeTopic: {
            CurrentCreationStep_ = ECreateComponentsStep::Commit;
            break;
        }
        default: {
            Y_VERIFY_S(false, "incorrect queue creation step: " << CurrentCreationStep_); // unreachable
            break;
        }
    }

    CreateComponents();
}

void TCreateQueueSchemaActorV2::Handle(NPQ::NSchema::TEvSchemaResponse::TPtr& ev) {
    const auto& response = *ev->Get();
    if (response.Status == Ydb::StatusIds::SUCCESS) {
        Step();
    } else {
        RLOG_SQS_WARN("CreateTopic failed for [" << QueuePath_.UserName << "/" << QueuePath_.QueueName << "]: " << response.ErrorMessage);

        auto resp = MakeErrorResponse(NErrors::INTERNAL_FAILURE);
        resp->State = EQueueState::Creating;
        resp->Error = std::move(ev->Get()->ErrorMessage);
        Send(Sender_, std::move(resp));

        PassAway();
    }
}

void TCreateQueueSchemaActorV2::OnExecuted(TSqsEvents::TEvExecuted::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    const auto status = record.GetStatus();
    RLOG_SQS_TRACE("OnExecuted: " << ev->Get()->Record);

    if (ev->Sender == CreateTableWithLeaderTabletActorId_) {
        CreateTableWithLeaderTabletTxId_ = record.GetTxId();
        TableWithLeaderPathId_ = std::make_pair(record.GetSchemeShardTabletId(), record.GetPathId());
        RLOG_SQS_TRACE("Handle executed transaction with leader tablet: " << record);
    }

    // Note:
    // SS finishes transaction immediately if the specified path already exists
    // DO NOT add any special logic based on the result type (except for an error)
    if (IsGoodStatusCode(status)) {
        Step();
    } else {
        RLOG_SQS_WARN("Component creation request execution error: " << record);

        auto resp = MakeErrorResponse(NErrors::INTERNAL_FAILURE);
        resp->State = EQueueState::Creating;

        if (status == TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::WrongRequest) {
            resp->Error = TStringBuilder() << "Missing account: " << QueuePath_.UserName << ".";
        } else {
            resp->Error = TStringBuilder() << "status=" << status;
        }

        Send(Sender_, std::move(resp));

        PassAway();
    }
}

void TCreateQueueSchemaActorV2::OnYqlExecuted(TSqsEvents::TEvYqlExecuted::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    if (!ev->Get()->IsOk() || !YqlHasRows(record)) {
        RLOG_SQS_WARN("Incorrect TablesFormat settings for account "
            << QueuePath_.UserName << ", responce:" << record);

        auto resp = MakeErrorResponse(NErrors::INTERNAL_FAILURE);
        resp->State = EQueueState::Creating;
        resp->Error = "Incorrect TablesFormat settings for account";

        Send(Sender_, std::move(resp));
        PassAway();
        return;
    }

    auto parser = YqlResultSet(record);
    Y_ABORT_UNLESS(parser.TryNextRow());
    auto formatValue = parser.ColumnParser("tablesFormat").GetOptionalUint32();
    if (formatValue) {
        TablesFormat_ = *formatValue;
    }
    if (!formatValue || TablesFormat_ > 1) {
        RLOG_SQS_WARN("Incorrect TablesFormat settings for account "
            << QueuePath_.UserName << ", responce:" << record);

        auto resp = MakeErrorResponse(NErrors::INTERNAL_FAILURE);
        resp->State = EQueueState::Creating;
        resp->Error = "Incorrect TablesFormat settings for account";

        Send(Sender_, std::move(resp));
        PassAway();
        return;
    }
    RLOG_SQS_DEBUG("Got table format '" << TablesFormat_ << "' for "
        << QueuePath_.UserName << record);
    Step();
}

void TCreateQueueSchemaActorV2::OnDescribeSchemeResult(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
    RLOG_SQS_TRACE("OnDescribeSchemeResult for leader tablet: " << ev->Get()->GetRecord());
    const auto& pathDescription = ev->Get()->GetRecord().GetPathDescription();

    if (ev->Get()->GetRecord().GetStatus() != NKikimrScheme::StatusSuccess || pathDescription.TablePartitionsSize() == 0 || !pathDescription.GetTablePartitions(0).GetDatashardId()) {
        RLOG_SQS_ERROR("Failed to discover leader: " << ev->Get()->GetRecord());
        auto resp = MakeErrorResponse(NErrors::INTERNAL_FAILURE);
        resp->State = EQueueState::Creating;
        resp->Error = "Failed to discover leader.";

        Send(Sender_, std::move(resp));

        PassAway();
        return;
    }

    LeaderTabletId_ = pathDescription.GetTablePartitions(0).GetDatashardId();

    Step();
}

void TCreateQueueSchemaActorV2::AddRPSQuota() {
    NKikimrKesus::TEvAddQuoterResource cmd;
    auto& res = *cmd.MutableResource();
    res.SetResourcePath(TStringBuilder() << RPS_QUOTA_NAME << "/" << QueuePath_.QueueName);
    res.MutableHierarchicalDRRResourceConfig()->SetMaxUnitsPerSecond(Cfg().GetQuotingConfig().GetKesusQuoterConfig().GetDefaultLimits().GetStdSendMessageRate());
    AddQuoterResourceActor_ = RunAddQuoterResource(TStringBuilder() << QueuePath_.GetUserPath() << "/" << QUOTER_KESUS_NAME, cmd, RequestId_);
}

void TCreateQueueSchemaActorV2::HandleAddQuoterResource(NKesus::TEvKesus::TEvAddQuoterResourceResult::TPtr& ev) {
    AddQuoterResourceActor_ = TActorId();
    auto status = ev->Get()->Record.GetError().GetStatus();
    if (status == Ydb::StatusIds::SUCCESS || status == Ydb::StatusIds::ALREADY_EXISTS) {
        RLOG_SQS_DEBUG("Successfully added quoter resource. Id: " << ev->Get()->Record.GetResourceId());
        Step();
    } else {
        RLOG_SQS_WARN("Failed to add quoter resource: " << ev->Get()->Record);
        auto resp = MakeErrorResponse(status == Ydb::StatusIds::BAD_REQUEST ? NErrors::VALIDATION_ERROR : NErrors::INTERNAL_FAILURE);
        resp->State = EQueueState::Creating;
        resp->Error = "Failed to add quoter resource.";

        Send(Sender_, std::move(resp));

        PassAway();
        return;
    }
}

TString TCreateQueueSchemaActorV2::GenerateCommitQueueParamsQuery() {
    bool isCloudEventsEnabled = Cfg().HasCloudEventsConfig() && Cfg().GetCloudEventsConfig().GetEnableCloudEvents();

    TString queuePath;
    if (TablesFormat_ == 0) {
        queuePath = Join("/", QueuePath_.GetUserPath(), QueuePath_.QueueName, VersionName_);
    } else {
        queuePath = Join("/", Cfg().GetRoot(), IsFifo_ ? FIFO_TABLES_DIR : STD_TABLES_DIR);
    }

    TStringBuilder result;
    result << R"__(
--!syntax_v1
DECLARE $NAME AS Utf8;
DECLARE $CUSTOMNAME AS Utf8;
DECLARE $FOLDERID AS Utf8;
DECLARE $ID AS String;
DECLARE $FIFO AS Bool;
DECLARE $CONTENT_BASED_DEDUPLICATION AS Bool;
DECLARE $NOW AS Uint64;
DECLARE $CREATED_TIMESTAMP AS Uint64;
DECLARE $SHARDS AS Uint64;
DECLARE $PARTITIONS AS Uint64;
DECLARE $MASTER_TABLET_ID AS Uint64;
DECLARE $TABLES_FORMAT AS Uint32;
DECLARE $QUEUE_ID_NUMBER AS Uint64;
DECLARE $QUEUE_ID_NUMBER_HASH AS Uint64;
DECLARE $MAX_SIZE AS Uint64;
DECLARE $DELAY AS Uint64;
DECLARE $VISIBILITY AS Uint64;
DECLARE $RETENTION AS Uint64;
DECLARE $RECEIVE_MESSAGE_WAIT_TIME AS Uint64;
DECLARE $DLQ_TARGET_ARN AS Utf8;
DECLARE $DLQ_TARGET_NAME AS Utf8;
DECLARE $MAX_RECEIVE_COUNT AS Uint64;
DECLARE $DEFAULT_MAX_QUEUES_COUNT AS Uint64;
DECLARE $USER_NAME AS Utf8;
DECLARE $TAGS AS Utf8;
DECLARE $TOPIC_CREATED AS Bool;
)__";

    if (isCloudEventsEnabled) {
        result << R"__(
DECLARE $CLOUD_EVENT_ID AS Uint64;
DECLARE $CLOUD_EVENT_TYPE AS Utf8;
DECLARE $CLOUD_EVENT_CLOUD_ID AS Utf8;
DECLARE $CLOUD_EVENT_FOLDER_ID AS Utf8;
DECLARE $CLOUD_EVENT_USER_SID AS Utf8;
DECLARE $CLOUD_EVENT_USER_MASKED_TOKEN AS Utf8;
DECLARE $CLOUD_EVENT_AUTHTYPE AS Utf8;
DECLARE $CLOUD_EVENT_PEERNAME AS Utf8;
DECLARE $CLOUD_EVENT_REQUEST_ID AS Utf8;
)__";
    }

    result << TStringBuilder() << "$maxQueuesCount = IF(EXISTS(SELECT * FROM `" << Cfg().GetRoot() << "/.Settings` WHERE Account = $USER_NAME AND Name = CAST(\"MaxQueuesCount\" AS Utf8)), COALESCE(CAST((SELECT Value FROM `" << Cfg().GetRoot() << "/.Settings` WHERE Account = $USER_NAME AND Name = CAST(\"MaxQueuesCount\" AS Utf8)) AS Uint64), 0UL), $DEFAULT_MAX_QUEUES_COUNT);\n";
    result << TStringBuilder() << "$queuesCount = SELECT COUNT(*) FROM `" << Cfg().GetRoot() << "/.Queues` WHERE Account = $USER_NAME;\n";
    result << TStringBuilder() << "$queue = (SELECT QueueState, QueueId, FifoQueue, Shards, Partitions, Version, TablesFormat FROM `" << Cfg().GetRoot() << "/.Queues` WHERE Account = $USER_NAME AND QueueName = $NAME);\n";
    result << TStringBuilder() << "$existingSame = (SELECT QueueName, Version, TablesFormat FROM `" << Cfg().GetRoot() << "/.Queues` WHERE Account = $USER_NAME AND $CUSTOMNAME != CAST(\"\" AS Utf8) AND CustomQueueName = $CUSTOMNAME AND FolderId = $FOLDERID);\n";
    result << R"__(
$existingResourceId = COALESCE((SELECT QueueName FROM $existingSame LIMIT 1), CAST("" AS Utf8));
$queueExists = COALESCE((SELECT QueueState FROM $queue) IN (1, 3), false) OR $existingResourceId != CAST("" AS Utf8);
$currentVersion = COALESCE((SELECT Version FROM $existingSame LIMIT 1), (SELECT Version FROM $queue), 0UL);
$currentTablesFormat = COALESCE((SELECT TablesFormat FROM $existingSame LIMIT 1), (SELECT TablesFormat FROM $queue), $TABLES_FORMAT);
$overLimit = $maxQueuesCount <= $queuesCount;
$willCommit = NOT $queueExists AND NOT $overLimit;
)__";

    result << TStringBuilder() << "UPSERT INTO `" << Cfg().GetRoot() << "/.Queues`\n";
    result << R"__(
SELECT
    $USER_NAME AS Account,
    $NAME AS QueueName,
    $ID AS QueueId,
    $CUSTOMNAME AS CustomQueueName,
    $FOLDERID AS FolderId,
    3UL AS QueueState,
    $FIFO AS FifoQueue,
    false AS DeadLetterQueue,
    $CREATED_TIMESTAMP AS CreatedTimestamp,
    $SHARDS AS Shards,
    $PARTITIONS AS Partitions,
    $QUEUE_ID_NUMBER AS Version,
    $DLQ_TARGET_NAME AS DlqName,
    $MASTER_TABLET_ID AS MasterTabletId,
    $TABLES_FORMAT AS TablesFormat,
    $TAGS AS Tags,
    $TOPIC_CREATED AS TopicCreated
FROM (SELECT 1 AS seed) AS s
WHERE $willCommit;
)__";

    result << TStringBuilder() << "UPSERT INTO `" << Cfg().GetRoot() << "/.Events`\n";
    result << R"__(
SELECT
    $USER_NAME AS Account,
    $NAME AS QueueName,
    1UL AS EventType,
    $CUSTOMNAME AS CustomQueueName,
    $NOW AS EventTimestamp,
    $FOLDERID AS FolderId,
    $TAGS AS Labels
FROM (SELECT 1 AS seed) AS s
WHERE $willCommit;
)__";

    result << TStringBuilder() << "UPSERT INTO `" << queuePath << "/Attributes`\n";
    if (TablesFormat_ == 1) {
        result << R"__(
SELECT
    $QUEUE_ID_NUMBER_HASH AS QueueIdNumberHash,
    $QUEUE_ID_NUMBER AS QueueIdNumber,
    $CONTENT_BASED_DEDUPLICATION AS ContentBasedDeduplication,
    $DELAY AS DelaySeconds,
    $FIFO AS FifoQueue,
    $MAX_SIZE AS MaximumMessageSize,
    $RETENTION AS MessageRetentionPeriod,
    $RECEIVE_MESSAGE_WAIT_TIME AS ReceiveMessageWaitTime,
    $MAX_RECEIVE_COUNT AS MaxReceiveCount,
    $DLQ_TARGET_ARN AS DlqArn,
    $DLQ_TARGET_NAME AS DlqName,
    $VISIBILITY AS VisibilityTimeout,
    $TOPIC_CREATED AS TopicCreated
FROM (SELECT 1 AS seed) AS s
WHERE $willCommit;
)__";
    } else {
        result << R"__(
SELECT
    0UL AS State,
    $CONTENT_BASED_DEDUPLICATION AS ContentBasedDeduplication,
    $DELAY AS DelaySeconds,
    $FIFO AS FifoQueue,
    $MAX_SIZE AS MaximumMessageSize,
    $RETENTION AS MessageRetentionPeriod,
    $RECEIVE_MESSAGE_WAIT_TIME AS ReceiveMessageWaitTime,
    $MAX_RECEIVE_COUNT AS MaxReceiveCount,
    $DLQ_TARGET_ARN AS DlqArn,
    $DLQ_TARGET_NAME AS DlqName,
    $VISIBILITY AS VisibilityTimeout,
    $TOPIC_CREATED AS TopicCreated
FROM (SELECT 1 AS seed) AS s
WHERE $willCommit;
)__";
    }

    for (ui32 shard = 0; shard < RequiredShardsCount_; ++shard) {
        result << TStringBuilder() << "UPSERT INTO `" << queuePath << "/State`\n";
        if (TablesFormat_ == 1) {
            if (IsFifo_) {
                result << R"__(
SELECT
    $QUEUE_ID_NUMBER_HASH AS QueueIdNumberHash,
    $QUEUE_ID_NUMBER AS QueueIdNumber,
)__";
            } else {
                result << TStringBuilder() << "SELECT\n    $QUEUE_ID_NUMBER_HASH AS QueueIdNumberHash,\n    $QUEUE_ID_NUMBER AS QueueIdNumber,\n    " << shard << "U AS Shard,\n";
            }
        } else {
            result << TStringBuilder() << "SELECT\n    " << shard << "UL AS State,\n";
        }
        result << R"__(
    $NOW AS CleanupTimestamp,
    $CREATED_TIMESTAMP AS CreatedTimestamp,
    $NOW AS LastModifiedTimestamp,
    0L AS InflyCount,
    0L AS MessageCount,
    0UL AS RetentionBoundary,
    0UL AS ReadOffset,
    0UL AS WriteOffset,
    0UL AS CleanupVersion
FROM (SELECT 1 AS seed) AS s
WHERE $willCommit;
)__";
    }

    if (isCloudEventsEnabled) {
        result << TStringBuilder() << "UPSERT INTO `" << Cfg().GetRoot() << "/" << NCloudEvents::TProcessor::EventTableName << "`\n";
        result << R"__(
SELECT
    $NOW AS CreatedAt,
    $CLOUD_EVENT_ID AS Id,
    $CUSTOMNAME AS QueueName,
    $CLOUD_EVENT_TYPE AS Type,
    $CLOUD_EVENT_CLOUD_ID AS CloudId,
    $CLOUD_EVENT_FOLDER_ID AS FolderId,
    $NAME AS ResourceId,
    $CLOUD_EVENT_USER_SID AS UserSID,
    $CLOUD_EVENT_USER_MASKED_TOKEN AS MaskedToken,
    $CLOUD_EVENT_AUTHTYPE AS AuthType,
    $CLOUD_EVENT_PEERNAME AS PeerName,
    $CLOUD_EVENT_REQUEST_ID AS RequestId,
    $TAGS AS Labels
FROM (SELECT 1 AS seed) AS s
WHERE $willCommit;
)__";
    }

    result << R"__(
SELECT
    $queueExists AS exists,
    $overLimit AS overLimit,
    $currentVersion AS version,
    $currentTablesFormat AS tablesFormat,
    $existingResourceId AS resourceId,
    $willCommit AS commited;
)__";
    return result;
}

void TCreateQueueSchemaActorV2::CommitNewVersion() {
    bool isCloudEventsEnabled = Cfg().HasCloudEventsConfig() && Cfg().GetCloudEventsConfig().GetEnableCloudEvents();
    Become(&TCreateQueueSchemaActorV2::FinalizeAndCommit);

    TString query = GenerateCommitQueueParamsQuery();

    Y_ABORT_UNLESS(TablesFormat_ == 1 || LeaderTabletId_ != 0);
    TInstant createdTimestamp = Request_.HasCreatedTimestamp() ? TInstant::Seconds(Request_.GetCreatedTimestamp()) : QueueCreationTimestamp_;
    TExecutorBuilder builder(SelfId(), RequestId_);
    builder
        .User(QueuePath_.UserName)
        .Queue(QueuePath_.QueueName)
        .RetryOnTimeout()
        .Counters(UserCounters_)
        .CreateExecutorActor(true)
        .Text(query);
    if (isCloudEventsEnabled) {
        builder.Params()
            .Utf8("NAME", QueuePath_.QueueName)
            .Utf8("CUSTOMNAME", CustomQueueName_)
            .Utf8("FOLDERID", FolderId_)
            .String("ID", GeneratedQueueId_)
            .Bool("FIFO", IsFifo_)
            .Bool("CONTENT_BASED_DEDUPLICATION", *ValidatedAttributes_.ContentBasedDeduplication)
            .Uint64("NOW", QueueCreationTimestamp_.MilliSeconds())
            .Uint64("CREATED_TIMESTAMP", createdTimestamp.MilliSeconds())
            .Uint64("SHARDS", RequiredShardsCount_)
            .Uint64("PARTITIONS", Request_.GetPartitions())
            .Uint64("MASTER_TABLET_ID", LeaderTabletId_)
            .Uint32("TABLES_FORMAT", TablesFormat_)
            .Uint64("QUEUE_ID_NUMBER", Version_)
            .Uint64("QUEUE_ID_NUMBER_HASH", GetKeysHash(Version_))
            .Uint64("MAX_SIZE", *ValidatedAttributes_.MaximumMessageSize)
            .Uint64("DELAY", SecondsToMs(*ValidatedAttributes_.DelaySeconds))
            .Uint64("VISIBILITY", SecondsToMs(*ValidatedAttributes_.VisibilityTimeout))
            .Uint64("RETENTION", SecondsToMs(*ValidatedAttributes_.MessageRetentionPeriod))
            .Uint64("RECEIVE_MESSAGE_WAIT_TIME", SecondsToMs(*ValidatedAttributes_.ReceiveMessageWaitTimeSeconds))
            .Utf8("DLQ_TARGET_ARN", ValidatedAttributes_.RedrivePolicy.TargetArn ? *ValidatedAttributes_.RedrivePolicy.TargetArn : "")
            .Utf8("DLQ_TARGET_NAME", ValidatedAttributes_.RedrivePolicy.TargetQueueName ? *ValidatedAttributes_.RedrivePolicy.TargetQueueName :  "")
            .Uint64("MAX_RECEIVE_COUNT", ValidatedAttributes_.RedrivePolicy.MaxReceiveCount ? *ValidatedAttributes_.RedrivePolicy.MaxReceiveCount : 0)
            .Uint64("DEFAULT_MAX_QUEUES_COUNT", Cfg().GetAccountSettingsDefaults().GetMaxQueuesCount())
            .Utf8("USER_NAME", QueuePath_.UserName)
            .Utf8("TAGS", TagsJson_)
            .Uint64("CLOUD_EVENT_ID", NCloudEvents::TEventIdGenerator::Generate())
            .Utf8("CLOUD_EVENT_TYPE", "CreateMessageQueue")
            .Utf8("CLOUD_EVENT_CLOUD_ID", QueuePath_.UserName)
            .Utf8("CLOUD_EVENT_FOLDER_ID", FolderId_)
            .Utf8("CLOUD_EVENT_USER_SID", UserSid_)
            .Utf8("CLOUD_EVENT_USER_MASKED_TOKEN", MaskedToken_)
            .Utf8("CLOUD_EVENT_AUTHTYPE", AuthType_)
            .Utf8("CLOUD_EVENT_PEERNAME", SourceAddress_)
            .Utf8("CLOUD_EVENT_REQUEST_ID", RequestId_)
            .Bool("TOPIC_CREATED", true);
    } else {
        builder.Params()
            .Utf8("NAME", QueuePath_.QueueName)
            .Utf8("CUSTOMNAME", CustomQueueName_)
            .Utf8("FOLDERID", FolderId_)
            .String("ID", GeneratedQueueId_)
            .Bool("FIFO", IsFifo_)
            .Bool("CONTENT_BASED_DEDUPLICATION", *ValidatedAttributes_.ContentBasedDeduplication)
            .Uint64("NOW", QueueCreationTimestamp_.MilliSeconds())
            .Uint64("CREATED_TIMESTAMP", createdTimestamp.MilliSeconds())
            .Uint64("SHARDS", RequiredShardsCount_)
            .Uint64("PARTITIONS", Request_.GetPartitions())
            .Uint64("MASTER_TABLET_ID", LeaderTabletId_)
            .Uint32("TABLES_FORMAT", TablesFormat_)
            .Uint64("QUEUE_ID_NUMBER", Version_)
            .Uint64("QUEUE_ID_NUMBER_HASH", GetKeysHash(Version_))
            .Uint64("MAX_SIZE", *ValidatedAttributes_.MaximumMessageSize)
            .Uint64("DELAY", SecondsToMs(*ValidatedAttributes_.DelaySeconds))
            .Uint64("VISIBILITY", SecondsToMs(*ValidatedAttributes_.VisibilityTimeout))
            .Uint64("RETENTION", SecondsToMs(*ValidatedAttributes_.MessageRetentionPeriod))
            .Uint64("RECEIVE_MESSAGE_WAIT_TIME", SecondsToMs(*ValidatedAttributes_.ReceiveMessageWaitTimeSeconds))
            .Utf8("DLQ_TARGET_ARN", ValidatedAttributes_.RedrivePolicy.TargetArn ? *ValidatedAttributes_.RedrivePolicy.TargetArn : "")
            .Utf8("DLQ_TARGET_NAME", ValidatedAttributes_.RedrivePolicy.TargetQueueName ? *ValidatedAttributes_.RedrivePolicy.TargetQueueName :  "")
            .Uint64("MAX_RECEIVE_COUNT", ValidatedAttributes_.RedrivePolicy.MaxReceiveCount ? *ValidatedAttributes_.RedrivePolicy.MaxReceiveCount : 0)
            .Uint64("DEFAULT_MAX_QUEUES_COUNT", Cfg().GetAccountSettingsDefaults().GetMaxQueuesCount())
            .Utf8("USER_NAME", QueuePath_.UserName)
            .Utf8("TAGS", TagsJson_)
            .Bool("TOPIC_CREATED", true);
    }

    builder.StartExecutorActor();
}

STATEFN(TCreateQueueSchemaActorV2::FinalizeAndCommit) {
    switch (ev->GetTypeRewrite()) {
        hFunc(TSqsEvents::TEvYqlExecuted, OnCommit);
        cFunc(TEvPoisonPill::EventType, PassAway);
    }
}

void TCreateQueueSchemaActorV2::OnCommit(TSqsEvents::TEvYqlExecuted::TPtr& ev) {
    const auto& record = ev->Get()->Record;

    auto resp = MakeErrorResponse(NErrors::INTERNAL_FAILURE);

    const size_t resultIndex = YqlLastResultIndex(record);
    if (ev->Get()->IsOk() && YqlHasRows(record, resultIndex)) {
        auto parser = YqlResultSet(record, resultIndex);
        Y_ABORT_UNLESS(parser.TryNextRow());
        if (YqlBool(parser.ColumnParser("commited"))) {
            // a new born queue is here!
            resp->QueueId = GeneratedQueueId_;
            resp->Success = true;
            resp->ErrorClass = nullptr;
        } else {
            // something is off
            if (YqlBool(parser.ColumnParser("overLimit"))) {
                resp->ErrorClass = &NErrors::OVER_LIMIT;
                resp->Error = "Too many queues.";
             } else if (YqlBool(parser.ColumnParser("exists"))) {
                if (IsCloudMode_) {
                    ExistingQueueResourceId_ = YqlUtf8(parser.ColumnParser("resourceId"));
                }
                const ui64 currentVersion = YqlUint64(parser.ColumnParser("version"));
                const ui32 currentTablesFormat = YqlUint32(parser.ColumnParser("tablesFormat"));
                MatchQueueAttributes(currentVersion, currentTablesFormat);
                return;
             } else {
                Y_ABORT_UNLESS(false); // unreachable
             }
        }
    } else {
        resp->Error = "Failed to commit new queue version.";
    }

    Send(Sender_, std::move(resp));
    PassAway();
}

void TCreateQueueSchemaActorV2::MatchQueueAttributes(
    const ui64 currentVersion,
    const ui32 currentTablesFormat
) {
    Become(&TCreateQueueSchemaActorV2::MatchAttributes);

    const TString existingQueueName = IsCloudMode_ ? ExistingQueueResourceId_ : QueuePath_.QueueName;
    TDbQueriesMaker queryMaker(
        Cfg().GetRoot(),
        QueuePath_.UserName,
        existingQueueName,
        currentVersion,
        IsFifo_,
        currentTablesFormat
    );
    auto query = queryMaker.GetMatchQueueAttributesQuery();

    TExecutorBuilder(SelfId(), RequestId_)
        .User(QueuePath_.UserName)
        .Queue(existingQueueName)
        .QueueVersion(currentVersion)
        .Fifo(IsFifo_)
        .TablesFormat(currentTablesFormat)
        .RetryOnTimeout()
        .Counters(UserCounters_)
        .CreateExecutorActor(true)
        .Text(query)
        .Params()
            .Uint64("QUEUE_ID_NUMBER", currentVersion)
            .Uint64("QUEUE_ID_NUMBER_HASH", GetKeysHash(currentVersion))
            .Utf8("NAME", existingQueueName)
            .Bool("FIFO", IsFifo_)
            .Uint64("SHARDS", RequiredShardsCount_)
            .Uint64("PARTITIONS", Request_.GetPartitions())
            .Uint64("EXPECTED_VERSION", currentVersion)
            .Uint64("MAX_SIZE", *ValidatedAttributes_.MaximumMessageSize)
            .Uint64("DELAY", SecondsToMs(*ValidatedAttributes_.DelaySeconds))
            .Uint64("VISIBILITY", SecondsToMs(*ValidatedAttributes_.VisibilityTimeout))
            .Uint64("RETENTION", SecondsToMs(*ValidatedAttributes_.MessageRetentionPeriod))
            .Utf8("DLQ_TARGET_NAME", ValidatedAttributes_.RedrivePolicy.TargetQueueName ? *ValidatedAttributes_.RedrivePolicy.TargetQueueName : "")
            .Uint64("MAX_RECEIVE_COUNT", ValidatedAttributes_.RedrivePolicy.MaxReceiveCount ? *ValidatedAttributes_.RedrivePolicy.MaxReceiveCount : 0)
            .Utf8("USER_NAME", QueuePath_.UserName)
            .Utf8("TAGS", TagsJson_)
        .ParentBuilder()
        .StartExecutorActor();
}

STATEFN(TCreateQueueSchemaActorV2::MatchAttributes) {
    switch (ev->GetTypeRewrite()) {
        hFunc(TSqsEvents::TEvYqlExecuted, OnAttributesMatch);
        cFunc(TEvPoisonPill::EventType, PassAway);
    }
}

void TCreateQueueSchemaActorV2::OnAttributesMatch(TSqsEvents::TEvYqlExecuted::TPtr& ev) {
    const auto& record = ev->Get()->Record;

    auto resp = MakeErrorResponse(NErrors::INTERNAL_FAILURE);

    if (ev->Get()->IsOk() && YqlHasRows(record)) {
        auto parser = YqlResultSet(record);
        Y_ABORT_UNLESS(parser.TryNextRow());
        if (YqlBool(parser.ColumnParser("exists"))) {
            resp->AlreadyExists = true;
            resp->ErrorClass = nullptr;
            resp->ExistingQueueResourceId = IsCloudMode_ ? ExistingQueueResourceId_ : QueuePath_.QueueName;
            const bool isSame = YqlBool(parser.ColumnParser("isSame"));
            if (isSame || !EnableQueueAttributesValidation_) {
                resp->Success = true;
                resp->ErrorClass = nullptr;
                resp->QueueId = YqlString(parser.ColumnParser("id"));

                if (!isSame) {
                    RLOG_SQS_WARN("Queue attributes do not match for account " << QueuePath_.UserName << " and queue name " << QueuePath_.QueueName);
                }
            } else {
                resp->Error = "queue with specified name already exists and has different attributes.";
                resp->ErrorClass = &NErrors::VALIDATION_ERROR;
            }

            if (TablesFormat_ == 0 && CurrentCreationStep_ == ECreateComponentsStep::DiscoverLeaderTabletId) {
                // call the special version of cleanup actor
                RLOG_SQS_WARN("Removing redundant queue version: " << Version_ << " for queue " <<
                                    QueuePath_.GetQueuePath() << ". Shards: " << RequiredShardsCount_ << " IsFifo: " << IsFifo_);
                Register(new TDeleteQueueSchemaActorV2(QueuePath_, IsFifo_, TablesFormat_, SelfId(), RequestId_, UserCounters_,
                                                           Version_, RequiredShardsCount_, IsFifo_,
                                                           FolderId_, TagsJson_, UserSid_, MaskedToken_, AuthType_, SourceAddress_));
            }

        } else {
            resp->Error = "Queue was removed recently.";
            resp->ErrorClass = &NErrors::QUEUE_DELETED_RECENTLY;
            resp->State = EQueueState::Deleting;
        }
    } else {
        resp->Error = "Failed to compare queue attributes.";
    }

    Send(Sender_, std::move(resp));
    PassAway();
}

void TCreateQueueSchemaActorV2::PassAway() {
    if (AddQuoterResourceActor_) {
        Send(AddQuoterResourceActor_, new TEvPoisonPill());
        AddQuoterResourceActor_ = TActorId();
    }
    TActorBootstrapped<TCreateQueueSchemaActorV2>::PassAway();
}

TDeleteQueueSchemaActorV2::TDeleteQueueSchemaActorV2(const TQueuePath& path,
                                                     bool isFifo,
                                                     ui32 tablesFormat,
                                                     const TActorId& sender,
                                                     const TString& requestId,
                                                     TIntrusivePtr<TUserCounters> userCounters,
                                                     const TString& folderId,
                                                     const TString& tagsJson,
                                                     const TString& userSid,
                                                     const TString& maskedToken,
                                                     const TString& authType,
                                                     const TString& sourceAddress)
    : QueuePath_(path)
    , IsFifo_(isFifo)
    , TablesFormat_(tablesFormat)
    , Sender_(sender)
    , DeletionStep_(EDeleting::EraseQueueRecord)
    , RequestId_(requestId)
    , UserCounters_(std::move(userCounters))
    , TagsJson_(tagsJson)
    , UserSid_(userSid)
    , MaskedToken_(maskedToken)
    , AuthType_(authType)
    , FolderId_(folderId)
    , SourceAddress_(sourceAddress)
{
}

TDeleteQueueSchemaActorV2::TDeleteQueueSchemaActorV2(const TQueuePath& path,
                                                     bool isFifo,
                                                     ui32 tablesFormat,
                                                     const TActorId& sender,
                                                     const TString& requestId,
                                                     TIntrusivePtr<TUserCounters> userCounters,
                                                     const ui64 advisedQueueVersion,
                                                     const ui64 advisedShardCount,
                                                     const bool advisedIsFifoFlag,
                                                     const TString& folderId,
                                                     const TString& tagsJson,
                                                     const TString& userSid,
                                                     const TString& maskedToken,
                                                     const TString& authType,
                                                     const TString& sourceAddress)
    : QueuePath_(path)
    , IsFifo_(isFifo)
    , TablesFormat_(tablesFormat)
    , Sender_(sender)
    , DeletionStep_(tablesFormat == 0 ? EDeleting::RemoveTables : EDeleting::RemoveQueueVersionDirectory)
    , RequestId_(requestId)
    , UserCounters_(std::move(userCounters))
    , TagsJson_(tagsJson)
    , UserSid_(userSid)
    , MaskedToken_(maskedToken)
    , AuthType_(authType)
    , FolderId_(folderId)
    , SourceAddress_(sourceAddress)
{
    Y_ABORT_UNLESS(advisedQueueVersion > 0);

    Version_ = advisedQueueVersion;

    PrepareCleanupPlan(advisedIsFifoFlag, advisedShardCount);
}

void TDeleteQueueSchemaActorV2::Bootstrap() {
    NextAction();
    Become(&TThis::StateFunc);
}

void TDeleteQueueSchemaActorV2::PrepareCleanupPlan(const bool isFifo, const ui64 shardCount) {
    if (isFifo) {
        Tables_ = GetFifoTables();
    } else {
        Tables_ = GetStandardTableNames(shardCount);

        for (ui64 i = 0; i < shardCount; ++i) {
            Shards_.push_back(i);
        }
    }
}

static TString GetVersionedQueueDir(const TString& baseQueueDir, const ui64 version) {
    if (!version) {
        return baseQueueDir;
    }

    return TString::Join(baseQueueDir, "/v", ToString(version));
}

TString TDeleteQueueSchemaActorV2::GenerateEraseQueueRecordQuery() {
    bool isCloudEventsEnabled = Cfg().HasCloudEventsConfig() && Cfg().GetCloudEventsConfig().GetEnableCloudEvents();

    TString queueStateDir = QueuePath_.GetVersionedQueuePath();
    if (TablesFormat_ == 1) {
        queueStateDir = Join("/", Cfg().GetRoot(), IsFifo_ ? FIFO_TABLES_DIR : STD_TABLES_DIR);
    }

    TStringBuilder result;
    result << R"__(
--!syntax_v1
DECLARE $NAME AS Utf8;
DECLARE $USER_NAME AS Utf8;
DECLARE $NOW AS Uint64;
DECLARE $QUEUE_ID_NUMBER AS Uint64;
DECLARE $QUEUE_ID_NUMBER_HASH AS Uint64;
)__";
    if (isCloudEventsEnabled) {
        result << R"__(
DECLARE $CLOUD_EVENT_ID AS Uint64;
DECLARE $CLOUD_EVENT_TYPE AS Utf8;
DECLARE $CLOUD_EVENT_CLOUD_ID AS Utf8;
DECLARE $CLOUD_EVENT_FOLDER_ID AS Utf8;
DECLARE $CLOUD_EVENT_USER_SID AS Utf8;
DECLARE $CLOUD_EVENT_USER_MASKED_TOKEN AS Utf8;
DECLARE $CLOUD_EVENT_AUTHTYPE AS Utf8;
DECLARE $CLOUD_EVENT_PEERNAME AS Utf8;
DECLARE $CLOUD_EVENT_REQUEST_ID AS Utf8;
DECLARE $CLOUD_EVENT_LABELS AS Utf8;
)__";
    }

    result << TStringBuilder() << "$queue = (SELECT QueueState, Version, FifoQueue, Shards, CustomQueueName, CreatedTimestamp, FolderId, TablesFormat, Tags FROM `" << Cfg().GetRoot() << "/.Queues` WHERE Account = $USER_NAME AND QueueName = $NAME);\n";
    result << TStringBuilder() << "$removed = (SELECT FifoQueue, Shards FROM `" << Cfg().GetRoot() << "/.RemovedQueues` WHERE QueueIdNumber = $QUEUE_ID_NUMBER AND Account = $USER_NAME AND QueueName = $NAME);\n";
    result << R"__(
$currentVersion = COALESCE((SELECT Version FROM $queue), 0UL);
$queueExists = COALESCE($currentVersion = $QUEUE_ID_NUMBER AND (SELECT QueueState FROM $queue) IN (1, 3), false);
$alreadyRemoved = EXISTS(SELECT * FROM $removed);
$eraseDone = $queueExists OR $alreadyRemoved;
$fifoQueue = COALESCE((SELECT FifoQueue FROM $queue), (SELECT FifoQueue FROM $removed), false);
$shards = COALESCE((SELECT Shards FROM $queue), CAST((SELECT Shards FROM $removed) AS Uint64), 0UL);
$folderId = COALESCE((SELECT FolderId FROM $queue), CAST("" AS Utf8));
$customName = COALESCE((SELECT CustomQueueName FROM $queue), CAST("" AS Utf8));
$tablesFormat = COALESCE((SELECT TablesFormat FROM $queue), 0U);
$queueTags = COALESCE((SELECT Tags FROM $queue), CAST("{}" AS Utf8));
$queueCreateTs = COALESCE((SELECT CreatedTimestamp FROM $queue), 0UL);
$eventTs = MAX_OF($NOW, $queueCreateTs + 2UL);
)__";

    result << TStringBuilder() << "UPSERT INTO `" << Cfg().GetRoot() << "/.RemovedQueues`\n";
    result << R"__(
SELECT
    $NOW AS RemoveTimestamp,
    $currentVersion AS QueueIdNumber,
    $USER_NAME AS Account,
    $NAME AS QueueName,
    $fifoQueue AS FifoQueue,
    CAST($shards AS Uint32) AS Shards,
    $customName AS CustomQueueName,
    $folderId AS FolderId,
    $tablesFormat AS TablesFormat
FROM (SELECT 1 AS seed) AS s
WHERE $queueExists;
)__";

    result << TStringBuilder() << "UPSERT INTO `" << Cfg().GetRoot() << "/.Events`\n";
    result << R"__(
SELECT
    $USER_NAME AS Account,
    $NAME AS QueueName,
    0UL AS EventType,
    $customName AS CustomQueueName,
    $eventTs AS EventTimestamp,
    $folderId AS FolderId,
    $queueTags AS Labels
FROM (SELECT 1 AS seed) AS s
WHERE $queueExists;
)__";

    if (isCloudEventsEnabled) {
        result << TStringBuilder() << "UPSERT INTO `" << Cfg().GetRoot() << "/" << NCloudEvents::TProcessor::EventTableName << "`\n";
        result << R"__(
SELECT
    $NOW AS CreatedAt,
    $CLOUD_EVENT_ID AS Id,
    $customName AS QueueName,
    $CLOUD_EVENT_TYPE AS Type,
    $CLOUD_EVENT_CLOUD_ID AS CloudId,
    $CLOUD_EVENT_FOLDER_ID AS FolderId,
    $NAME AS ResourceId,
    $CLOUD_EVENT_USER_SID AS UserSID,
    $CLOUD_EVENT_USER_MASKED_TOKEN AS MaskedToken,
    $CLOUD_EVENT_AUTHTYPE AS AuthType,
    $CLOUD_EVENT_PEERNAME AS PeerName,
    $CLOUD_EVENT_REQUEST_ID AS RequestId,
    $CLOUD_EVENT_LABELS AS Labels
FROM (SELECT 1 AS seed) AS s
WHERE $queueExists;
)__";
    }

    result << TStringBuilder() << "DELETE FROM `" << Cfg().GetRoot() << "/.Queues` WHERE Account = $USER_NAME AND QueueName = $NAME AND $queueExists;\n";
    if (TablesFormat_ == 1) {
        result << TStringBuilder() << "DELETE FROM `" << queueStateDir << "/State` WHERE QueueIdNumberHash = $QUEUE_ID_NUMBER_HASH AND QueueIdNumber = $QUEUE_ID_NUMBER AND $queueExists;\n";
    } else {
        result << TStringBuilder() << "DELETE FROM `" << queueStateDir << "/State` WHERE $queueExists;\n";
    }

    result << R"__(
SELECT
    $eraseDone AS exists,
    IF($queueExists, $currentVersion, $QUEUE_ID_NUMBER) AS version,
    $fifoQueue AS FifoQueue,
    $shards AS Shards;
)__";
    return result;
}

void TDeleteQueueSchemaActorV2::NextAction() {
    bool isCloudEventsEnabled = Cfg().HasCloudEventsConfig() && Cfg().GetCloudEventsConfig().GetEnableCloudEvents();

    switch (DeletionStep_) {
        case EDeleting::EraseQueueRecord: {
            auto nowMs = TInstant::Now().MilliSeconds();
            TExecutorBuilder builder(SelfId(), RequestId_);
            builder
                .User(QueuePath_.UserName)
                .Queue(QueuePath_.QueueName)
                .RetryOnTimeout()
                .Counters(UserCounters_)
                .CreateExecutorActor(true)
                .Text(GenerateEraseQueueRecordQuery());
            if (isCloudEventsEnabled) {
                builder.Params()
                    .Utf8("NAME", QueuePath_.QueueName)
                    .Uint64("QUEUE_ID_NUMBER", QueuePath_.Version)
                    .Uint64("QUEUE_ID_NUMBER_HASH", GetKeysHash(QueuePath_.Version))
                    .Utf8("USER_NAME", QueuePath_.UserName)
                    .Uint64("NOW", nowMs)
                    .Utf8("CLOUD_EVENT_LABELS", TagsJson_)
                    .Uint64("CLOUD_EVENT_ID", NCloudEvents::TEventIdGenerator::Generate())
                    .Utf8("CLOUD_EVENT_TYPE", "DeleteMessageQueue")
                    .Utf8("CLOUD_EVENT_USER_SID", UserSid_)
                    .Utf8("CLOUD_EVENT_CLOUD_ID", QueuePath_.UserName)
                    .Utf8("CLOUD_EVENT_FOLDER_ID", FolderId_)
                    .Utf8("CLOUD_EVENT_USER_MASKED_TOKEN", MaskedToken_)
                    .Utf8("CLOUD_EVENT_AUTHTYPE", AuthType_)
                    .Utf8("CLOUD_EVENT_PEERNAME", SourceAddress_)
                    .Utf8("CLOUD_EVENT_REQUEST_ID", RequestId_);
            } else {
                builder.Params()
                    .Utf8("NAME", QueuePath_.QueueName)
                    .Uint64("QUEUE_ID_NUMBER", QueuePath_.Version)
                    .Uint64("QUEUE_ID_NUMBER_HASH", GetKeysHash(QueuePath_.Version))
                    .Utf8("USER_NAME", QueuePath_.UserName)
                    .Uint64("NOW", nowMs);
            }

            builder.StartExecutorActor();
            break;
        }
        case EDeleting::RemoveTopic: {
            Register(new TSchemeExecutionActor(
                SelfId(), RequestId_, MakeRemoveTopicEvent(GetVersionedQueueDir(QueuePath_, Version_), "streamImpl"), false, QueuePath_, GetTransactionCounters(UserCounters_))
            );
            break;
        }
        case EDeleting::RemoveTables: {
            Y_ABORT_UNLESS(!Tables_.empty());

            Register(new TSchemeExecutionActor(
                SelfId(), RequestId_, MakeDeleteTableEvent(GetVersionedQueueDir(QueuePath_, Version_), Tables_.back()), false, QueuePath_, GetTransactionCounters(UserCounters_))
            );
            break;
        }
        case EDeleting::RemoveShards: {
            Register(new TSchemeExecutionActor(
                SelfId(), RequestId_, MakeRemoveDirectoryEvent(GetVersionedQueueDir(QueuePath_, Version_), ToString(Shards_.back())), false, QueuePath_, GetTransactionCounters(UserCounters_))
            );
            break;
        }
        case EDeleting::RemoveQueueVersionDirectory: {
            Register(new TSchemeExecutionActor(
                SelfId(), RequestId_, MakeRemoveDirectoryEvent(QueuePath_, TString::Join("v", ToString(Version_))), false, QueuePath_, GetTransactionCounters(UserCounters_))
            );
            break;
        }
        case EDeleting::RemoveQueueDirectory: {
            // this may silently fail for versioned queues
            Register(new TSchemeExecutionActor(
                SelfId(), RequestId_, MakeRemoveDirectoryEvent(QueuePath_.GetUserPath(), QueuePath_.QueueName), false, QueuePath_, GetTransactionCounters(UserCounters_))
            );
            break;
        }
        case EDeleting::DeleteQuoterResource: {
            DeleteRPSQuota();
            break;
        }
        case EDeleting::Finish: {
            Send(Sender_, MakeHolder<TSqsEvents::TEvQueueDeleted>(QueuePath_, true));
            PassAway();
            break;
        }
    }
}

void TDeleteQueueSchemaActorV2::DoSuccessOperation() {
    switch (DeletionStep_) {
        case EDeleting::EraseQueueRecord: {
            DeletionStep_ = EDeleting::RemoveTopic;
            break;
        }
        case EDeleting::RemoveTopic: {
            if (TablesFormat_ == 0) {
                DeletionStep_ = EDeleting::RemoveTables;
            } else {
                DeletionStep_ = EDeleting::RemoveQueueVersionDirectory;
            }
            break;
        }
        case EDeleting::RemoveTables: {
            Tables_.pop_back();

            if (Tables_.empty()) {
                if (Shards_.empty()) {
                    DeletionStep_ = Version_ ? EDeleting::RemoveQueueVersionDirectory : EDeleting::RemoveQueueDirectory;
                } else {
                    DeletionStep_ = EDeleting::RemoveShards;
                }
            }
            break;
        }
        case EDeleting::RemoveShards: {
            Shards_.pop_back();

            if (Shards_.empty()) {
                DeletionStep_ = Version_ ? EDeleting::RemoveQueueVersionDirectory : EDeleting::RemoveQueueDirectory;
            }
            break;
        }
        case EDeleting::RemoveQueueVersionDirectory: {
            DeletionStep_ = EDeleting::RemoveQueueDirectory;
            break;
        }
        case EDeleting::RemoveQueueDirectory: {
            if (Cfg().GetQuotingConfig().GetEnableQuoting() && Cfg().GetQuotingConfig().HasKesusQuoterConfig()) {
                DeletionStep_ = EDeleting::DeleteQuoterResource;
            } else {
                DeletionStep_ = EDeleting::Finish;
            }
            break;
        }
        case EDeleting::DeleteQuoterResource: {
            DeletionStep_ = EDeleting::Finish;
            break;
        }
        case EDeleting::Finish: {
            break;
        }
    }

    NextAction();
}

void TDeleteQueueSchemaActorV2::HandleYqlExecuted(TSqsEvents::TEvYqlExecuted::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    const size_t resultIndex = YqlLastResultIndex(record);
    if (ev->Get()->IsOk() && YqlHasRows(record, resultIndex)) {
        auto parser = YqlResultSet(record, resultIndex);
        Y_ABORT_UNLESS(parser.TryNextRow());
        if (!YqlBool(parser.ColumnParser("exists"))) {
            Send(Sender_,
                MakeHolder<TSqsEvents::TEvQueueDeleted>(QueuePath_, false, "Queue does not exist."));
            PassAway();
            return;
        }
        Version_ = YqlUint64(parser.ColumnParser("version"));
        PrepareCleanupPlan(
            YqlBool(parser.ColumnParser("FifoQueue")),
            YqlUint64(parser.ColumnParser("Shards")));
        DoSuccessOperation();
    } else {
        RLOG_SQS_WARN("request execution error: " << record);
        Send(Sender_,
                 MakeHolder<TSqsEvents::TEvQueueDeleted>(QueuePath_, false, "Failed to erase queue record."));
        PassAway();
    }
}

void TDeleteQueueSchemaActorV2::HandleExecuted(TSqsEvents::TEvExecuted::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    if (IsGoodStatusCode(record.GetStatus())) {
        DoSuccessOperation();
    } else {
        RLOG_SQS_WARN("request execution error: " << record);

        // we don't really care if some components are already deleted
        DoSuccessOperation();
    }
}

void TDeleteQueueSchemaActorV2::DeleteRPSQuota() {
    NKikimrKesus::TEvDeleteQuoterResource cmd;
    cmd.SetResourcePath(TStringBuilder() << RPS_QUOTA_NAME << "/" << QueuePath_.QueueName);
    DeleteQuoterResourceActor_ = RunDeleteQuoterResource(TStringBuilder() << QueuePath_.GetUserPath() << "/" << QUOTER_KESUS_NAME, cmd, RequestId_);
}

void TDeleteQueueSchemaActorV2::HandleDeleteQuoterResource(NKesus::TEvKesus::TEvDeleteQuoterResourceResult::TPtr& ev) {
    DeleteQuoterResourceActor_ = TActorId();
    auto status = ev->Get()->Record.GetError().GetStatus();
    if (status == Ydb::StatusIds::SUCCESS || status == Ydb::StatusIds::NOT_FOUND) {
        RLOG_SQS_DEBUG("Successfully deleted quoter resource");

        DoSuccessOperation();
    } else {
        RLOG_SQS_WARN("Failed to delete quoter resource: " << ev->Get()->Record);

        Send(Sender_,
                 MakeHolder<TSqsEvents::TEvQueueDeleted>(QueuePath_, false, "Failed to delete RPS quoter resource."));
        PassAway();
    }
}

void TDeleteQueueSchemaActorV2::PassAway() {
    if (DeleteQuoterResourceActor_) {
        Send(DeleteQuoterResourceActor_, new TEvPoisonPill());
        DeleteQuoterResourceActor_ = TActorId();
    }
    TActorBootstrapped<TDeleteQueueSchemaActorV2>::PassAway();
}

} // namespace NKikimr::NSQS
