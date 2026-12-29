#include "alter_topic_operation.h"
#include "schema_operation.h"
#include "check_dlq_topics.h"

#include <ydb/core/grpc_services/rpc_calls.h>
#include <ydb/core/persqueue/common/actor.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/util/backoff.h>
#include <ydb/core/ydb_convert/tx_proxy_status.h>

#define YDB_LOG_THIS_FILE_COMPONENT Service

namespace NKikimr::NPQ::NSchema {

namespace {

// 5 attempts total: the first try plus 4 TBackoff retries.
constexpr size_t MaxConcurrentModificationRetries = 4;
constexpr TDuration InitialConcurrentModificationRetryDelay = TDuration::MilliSeconds(50);
constexpr TDuration MaxConcurrentModificationRetryDelay = TDuration::Seconds(1);

bool IsConcurrentModification(Ydb::StatusIds::StatusCode status, const TString& errorMessage) {
    if (errorMessage.Contains("StatusMultipleModifications")) {
        return true;
    }
    // A concurrent alter can finish between describe and propose. ApplyIf then
    // fails because the path version captured at describe is already stale.
    return status == Ydb::StatusIds::PRECONDITION_FAILED
        && errorMessage.Contains("ApplyIf")
        && errorMessage.Contains("path version");
}

class TAlterTopicOperationActor: public TBaseActor<TAlterTopicOperationActor>
                               , public TConstantLogPrefix {
public:
    TAlterTopicOperationActor(TActorId parentId, TAlterTopicOperationSettings&& settings)
        : TBaseActor<TAlterTopicOperationActor>(NKikimrServices::EServiceKikimr::PQ_SCHEMA)
        , ParentId(parentId)
        , Settings(std::move(settings))
        , Database(CanonizePath(Settings.Database))
    {
    }

    ~TAlterTopicOperationActor() = default;

    void Bootstrap() {
        // Read the topic after the cluster list so ApplyIf uses a path version
        // taken just before the alter, not one captured across the cluster-list round trip.
        if (AppData()->PQConfig.GetTopicsAreFirstClassCitizen()) {
            DoDescribe();
        } else {
            DoGetClustersList();
        }
    }

    TStructuredMessage BuildLogPrefix() const override {
        return YDB_LOG_CREATE_MESSAGE(
            {"topic", Settings.Strategy->GetTopicName()});
    }

    void OnException(const std::exception& exc) override {
        Send(ParentId, new TEvSchemaResponse(Settings.Strategy->GetTopicName(), Ydb::StatusIds::INTERNAL_ERROR, exc.what(), NKikimrSchemeOp::TModifyScheme()), 0, Settings.Cookie);
    }

private:
    void DoDescribe() {
        LOG_D("DoDescribe");
        Become(&TAlterTopicOperationActor::DescribeState);

        RegisterWithSameMailbox(NDescriber::CreateDescriberActor(
            SelfId(),
            Database,
            { Settings.Strategy->GetTopicName() },
            {
                .UserToken = Settings.UserToken,
                .AccessRights = NACLib::EAccessRights::AlterSchema,
                .ForceSyncVersion = true,
                .EnableRelativePaths = Settings.EnableRelativePaths,
            }));
    }

    void Handle(NDescriber::TEvDescribeTopicsResponse::TPtr& ev) {
        LOG_D("Handle NDescriber::TEvDescribeTopicsResponse");

        auto& topics = ev->Get()->Topics;
        YDB_LOG_ENSURE(topics.size() == 1,
            {"s", topics.size()});

        TopicInfo = std::move(topics.begin()->second);
        switch(TopicInfo.Status) {
            case NDescriber::EStatus::Success: {
                return DoAlter();
            }
            case NDescriber::EStatus::NotFound: {
                if (Settings.IfExists) {
                    return ReplyAndDie(Ydb::StatusIds::SUCCESS, "");
                }
                return ReplyAndDie(Ydb::StatusIds::SCHEME_ERROR, NDescriber::Description(Settings.Strategy->GetTopicName(), NDescriber::EStatus::NotFound));
            }
            case NDescriber::EStatus::UnauthorizedWithDescribeAccess: {
                return ReplyAndDie(Ydb::StatusIds::UNAUTHORIZED, NDescriber::Description(Settings.Strategy->GetTopicName(), TopicInfo.Status));
            }
            case NDescriber::EStatus::BadRequest: {
                return ReplyAndDie(Ydb::StatusIds::BAD_REQUEST, NDescriber::Description(Settings.Strategy->GetTopicName(), TopicInfo.Status));
            }
            default: {
                return ReplyAndDie(Ydb::StatusIds::SCHEME_ERROR, NDescriber::Description(Settings.Strategy->GetTopicName(), TopicInfo.Status));
            }
        }
    }

    STFUNC(DescribeState) {
        switch(ev->GetTypeRewrite()) {
            hFunc(NDescriber::TEvDescribeTopicsResponse, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    void DoGetClustersList() {
        LOG_D("DoGetClustersList");
        Become(&TAlterTopicOperationActor::GetClustersListState);
        Send(NPQ::NClusterTracker::MakeClusterTrackerID(), new NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersList());
    }

    void Handle(NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersListResponse::TPtr& ev) {
        LOG_D(
            "Handle",
            {"getClustersListResponse", (ev->Get()->Success ? ev->Get()->ClustersList->DebugString() : "error")}
        );

        auto& response = *ev->Get();
        if (response.Success) {
            ClustersList = std::move(response.ClustersList);
        }

        return DoDescribe();
    }

    STFUNC(GetClustersListState) {
        switch(ev->GetTypeRewrite()) {
            hFunc(NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersListResponse, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    void DoAlter() {
        LOG_D("DoAlter");

        Become(&TAlterTopicOperationActor::AlterState);

        auto proposal = std::make_unique<TEvTxUserProxy::TEvProposeTransaction>();

        proposal->Record.SetDatabaseName(Database);
        proposal->Record.SetPeerName(Settings.PeerName);
        if (Settings.UserToken) {
            proposal->Record.SetUserToken(Settings.UserToken->GetSerializedToken());
        }

        NKikimrSchemeOp::TModifyScheme& modifyScheme = *proposal->Record.MutableTransaction()->MutableModifyScheme();

        auto [workingDir, _] = GetWorkingDirAndName(TopicInfo.RealPath);
        if (workingDir.empty()) {
            return ReplyAndDie(Ydb::StatusIds::SCHEME_ERROR, "Wrong topic name");
        }

        modifyScheme.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpAlterPersQueueGroup);
        modifyScheme.SetWorkingDir(workingDir);
        modifyScheme.SetAllowAccessToPrivatePaths(true);
        modifyScheme.SetSuccessOnNotExist(Settings.IfExists);

        auto* config = modifyScheme.MutableAlterPersQueueGroup();

        {
            auto applyIf = modifyScheme.AddApplyIf();
            applyIf->SetPathId(TopicInfo.Self->Info.GetPathId());
            applyIf->SetPathVersion(TopicInfo.Self->Info.GetPathVersion());
        }

        auto result = Settings.Strategy->ApplyChanges(
            GetLocalClusterName(ClustersList),
            TopicInfo,
            modifyScheme,
            *config,
            TopicInfo.Info->Description
        );
        if (result) {
            // The alter copies the stored config, so pass it to skip the
            // checks for values inherited unchanged (see ValidateConfig).
            const NKikimrPQ::TPQTabletConfig* oldConfig = TopicInfo.Info
                ? &TopicInfo.Info->Description.GetPQTabletConfig()
                : nullptr;
            result = ValidateConfig(config->GetPQTabletConfig(), EOperation::Alter, oldConfig);
        }

        if (!result) {
            return ReplyAndDie(result.GetStatus(), std::move(result.GetErrorMessage()));
        }

        ModifyScheme = modifyScheme;
        Proposal = std::move(proposal);
        return DoCheckDlqOrPropose();
    }

    void Handle(TEvSchemaOperationResponse::TPtr& ev) {
        LOG_D("Handle TEvSchemaOperationResponse");
        auto& response = *ev->Get();
        if (response.Status != Ydb::StatusIds::SUCCESS
            && IsConcurrentModification(response.Status, response.ErrorMessage)
            && ConcurrentModificationBackoff.HasMore())
        {
            const TDuration delay = ConcurrentModificationBackoff.Next();
            LOG_D(
                "Retry alter after concurrent modification",
                {"attempt", ConcurrentModificationBackoff.GetIteration()},
                {"delayMs", delay.MilliSeconds()},
                {"errorMessage", response.ErrorMessage}
            );
            Become(&TAlterTopicOperationActor::RetryWaitState);
            Schedule(delay, new TEvents::TEvWakeup());
            return;
        }
        return ReplyAndDie(response.Status, std::move(response.ErrorMessage));
    }

    STFUNC(AlterState) {
        switch(ev->GetTypeRewrite()) {
            hFunc(TEvSchemaOperationResponse, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void HandleRetryWakeup(TEvents::TEvWakeup::TPtr&) {
        LOG_D("HandleRetryWakeup", {"attempt", ConcurrentModificationBackoff.GetIteration()});
        DoDescribe();
    }

    STFUNC(RetryWaitState) {
        switch(ev->GetTypeRewrite()) {
            hFunc(TEvents::TEvWakeup, HandleRetryWakeup);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    void DoCheckDlqOrPropose() {
        const NKikimrPQ::TPQTabletConfig emptyOldConfig;
        const auto& oldConfig = TopicInfo.Info
            ? TopicInfo.Info->Description.GetPQTabletConfig()
            : emptyOldConfig;
        if (auto* actor = CreateCheckDlqTopicsActorIfNeeded(
                SelfId(),
                Database,
                ModifyScheme.GetAlterPersQueueGroup().GetPQTabletConfig(),
                oldConfig,
                TCheckDlqTopicsSettings{
                    .UserToken = Settings.UserToken
                }))
        {
            Become(&TAlterTopicOperationActor::CheckDlqState);
            RegisterWithSameMailbox(actor);
            return;
        }
        return DoProposeOrReply();
    }

    void Handle(TEvCheckDlqTopicsResponse::TPtr& ev) {
        LOG_D(
            "Handle TEvCheckDlqTopicsResponse",
            {"status", ev->Get()->Status},
                    {"errorMessage", ev->Get()->ErrorMessage}
        );
        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            return ReplyAndDie(ev->Get()->Status, std::move(ev->Get()->ErrorMessage));
        }
        return DoProposeOrReply();
    }

    STFUNC(CheckDlqState) {
        switch(ev->GetTypeRewrite()) {
            hFunc(TEvCheckDlqTopicsResponse, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void DoProposeOrReply() {
        if (Settings.PrepareOnly) {
            return ReplyAndDie(Ydb::StatusIds::SUCCESS, "");
        }
        RegisterWithSameMailbox(CreateSchemaOperation(
            SelfId(),
            TopicInfo.RealPath,
            std::move(Proposal),
            Settings.Cookie
        ));
        Become(&TAlterTopicOperationActor::AlterState);
    }

private:
    void ReplyAndDie(Ydb::StatusIds::StatusCode errorCode, TString&& errorMessage) {
        LOG_D(
            "ReplyAndDie",
            {"errorCode", errorCode},
            {"errorMessage", errorMessage}
        );
        if (errorCode == Ydb::StatusIds::SUCCESS && !Settings.PrepareOnly) {
            ModifyScheme = {};
        }
        Send(ParentId, new TEvSchemaResponse(Settings.Strategy->GetTopicName(), errorCode, std::move(errorMessage), std::move(ModifyScheme)), 0, Settings.Cookie);
        PassAway();
    }

private:
    const TActorId ParentId;
    const TAlterTopicOperationSettings Settings;
    const TString Database;

    NDescriber::TTopicInfo TopicInfo;
    std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> Proposal;
    NKikimrSchemeOp::TModifyScheme ModifyScheme;
    NPQ::NClusterTracker::TClustersList::TConstPtr ClustersList;
    TBackoff ConcurrentModificationBackoff = TBackoff(
        MaxConcurrentModificationRetries,
        InitialConcurrentModificationRetryDelay,
        MaxConcurrentModificationRetryDelay);
};

}

IActor* CreateAlterTopicOperationActor(TActorId parentId, TAlterTopicOperationSettings&& settings) {
    return new TAlterTopicOperationActor(parentId, std::move(settings));
}

} // namespace NKikimr::NPQ::NSchema
