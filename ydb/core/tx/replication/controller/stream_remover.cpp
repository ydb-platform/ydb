#include "logging.h"
#include "private_events.h"
#include "schema_sync.h"
#include "stream_remover.h"
#include "util.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/replication_request.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status/status.h>

#include <util/generic/algorithm.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TStreamRemover: public TActorBootstrapped<TStreamRemover> {
    void RequestPermission() {
        Send(Parent, new TEvPrivate::TEvRequestDropStream());
        Become(&TThis::StateRequestPermission);
    }

    STATEFN(StateRequestPermission) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateRequestPermission"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvAllowDropStream, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvPrivate::TEvAllowDropStream::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        DropStream();
    }

    void DropStream() {
        if (Kind == TReplication::ETargetKind::Topic && SrcIdentity) {
            // The path may name a replacement by now: only the followed topic holds the consumer.
            Verifying = true;
            Become(&TThis::StateWork);
            Send(YdbProxy, new TEvYdbProxy::TEvDescribeTopicRequest(SrcPath, {}), 0, ProxyGeneration);
            return;
        }
        SendDrop();
    }

    void SendDrop() {
        const auto* requestType = WaitForCleanup ? ReplicationSourceCleanupRequestType : "";
        switch (Kind) {
        case TReplication::ETargetKind::Table:
        case TReplication::ETargetKind::IndexTable:
            Send(YdbProxy, new TEvYdbProxy::TEvAlterTableRequest(SrcPath, NYdb::NTable::TAlterTableSettings()
                .AppendDropChangefeeds(StreamName).RequestType(requestType)),
                0,
                ProxyGeneration);
            break;
        case TReplication::ETargetKind::CdcTopic:
        case TReplication::ETargetKind::Topic:
            Send(YdbProxy, new TEvYdbProxy::TEvAlterTopicRequest(SrcPath,
                NYdb::NTopic::TAlterTopicSettings().AppendDropConsumers(StreamName).RequestType(requestType)),
                0, ProxyGeneration);
            break;
        case TReplication::ETargetKind::Transfer:
            Y_ABORT("Unreachable");
        }

        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvAlterTableResponse, HandleResult);
            hFunc(TEvYdbProxy::TEvAlterTopicResponse, HandleResult);
            hFunc(TEvYdbProxy::TEvListDirectoryResponse, Handle);
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, Handle);
            hFunc(TEvYdbProxy::TEvDescribeTopicResponse, Handle);
            hFunc(TEvYdbProxy::TEvDescribePathResponse, Handle);
        default:
            return StateBase(ev);
        }
    }

    template <typename TEvent>
    void HandleResult(TEvent& ev) {
        if (ev->Cookie != ProxyGeneration) {
            return;
        }
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        auto& result = ev->Get()->Result;
        if (IsTopicTarget(Kind) && result.GetStatus() == NYdb::EStatus::NOT_FOUND) {
            result = NYdb::TStatus(NYdb::EStatus::SUCCESS, {});
        }

        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                YDB_LOG_DEBUG("Retry");
                return Retry();
            }

            YDB_LOG_ERROR("Error",
                {"srcPath", SrcPath},
                {"stream", StreamName},
                {"status", result.GetStatus()},
                {"issues", result.GetIssues().ToOneLineString()});

            // Keep cleanup pending: the important consumer still retains source data.
            if (IsTopicTarget(Kind)) {
                if (result.GetStatus() == NYdb::EStatus::SCHEME_ERROR) {
                    if (Kind == TReplication::ETargetKind::CdcTopic) {
                        return CheckStreamAbsent(std::move(result));
                    }
                    return CheckParentDirectory(SrcPath);
                }
                return Retry();
            }
            // Only a confirmed absence counts as removed: a failure keeps the stream for a retry.
            if (EqualToOneOf(result.GetStatus(), NYdb::EStatus::SCHEME_ERROR, NYdb::EStatus::NOT_FOUND)) {
                return CheckStreamAbsent(std::move(result));
            }
        } else {
            YDB_LOG_INFO("Success",
                {"issues", result.GetIssues().ToOneLineString()});
        }

        Reply(std::move(result));
    }

    void CheckStreamAbsent(NYdb::TStatus failure) {
        Failure = std::move(failure);
        const TString tablePath = Kind == TReplication::ETargetKind::CdcTopic ? TString(ExtractParent(SrcPath)) : SrcPath;
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(tablePath, {}), 0, ProxyGeneration);
    }

    void Handle(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        if (ev->Cookie != ProxyGeneration || !Failure) {
            return;
        }

        const bool cdc = Kind == TReplication::ETargetKind::CdcTopic;
        const auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            const auto changefeeds = result.GetTableDescription().GetChangefeedDescriptions();
            const auto name = cdc ? ExtractBase(SrcPath) : TStringBuf(StreamName);
            const bool present = AnyOf(changefeeds, [&](const auto& changefeed) {
                return TStringBuf(changefeed.GetName()) == name;
            });
            if (!present) {
                return Reply(NYdb::TStatus(NYdb::EStatus::SUCCESS, {}));
            }
        } else if (EqualToOneOf(result.GetStatus(), NYdb::EStatus::SCHEME_ERROR, NYdb::EStatus::NOT_FOUND)) {
            if (cdc) {
                // Check the table's directory to confirm that its CDC consumer is gone.
                return CheckParentDirectory(TString(ExtractParent(SrcPath)));
            }
            return Reply(NYdb::TStatus(NYdb::EStatus::SUCCESS, {}));
        }

        if (cdc || IsRetryableError(result)) {
            return Retry();
        }
        Reply(std::move(*Failure));
    }

    void Handle(TEvYdbProxy::TEvDescribeTopicResponse::TPtr& ev) {
        if (ev->Cookie != ProxyGeneration || !Verifying) {
            return;
        }
        const auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            const auto txId = result.GetTopicDescription().GetCreationTimestamp().TxId;
            if (txId && ToString(txId) != SrcIdentity) {
                // A cached describe may lag behind: confirm with SchemeShard before taking the topic for gone.
                YDB_LOG_DEBUG("Described topic differs from the followed one",
                    {"identity", SrcIdentity},
                    {"described", txId});
                Send(YdbProxy, new TEvYdbProxy::TEvDescribePathRequest(SrcPath, {}), 0, ProxyGeneration);
                return;
            }
            Verifying = false;
            return SendDrop();
        }
        if (IsRetryableError(result)) {
            return Retry();
        }
        // Gone, or not describable by this account: the listing tells.
        CheckParentDirectory(SrcPath);
    }

    void Handle(TEvYdbProxy::TEvDescribePathResponse::TPtr& ev) {
        if (ev->Cookie != ProxyGeneration || !Verifying) {
            return;
        }
        using EType = NYdb::NScheme::ESchemeEntryType;
        const auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            const auto& entry = result.GetEntry();
            if (!EqualToOneOf(entry.Type, EType::Topic, EType::PqGroup) || ToString(entry.CreatedAt.TxId) != SrcIdentity) {
                YDB_LOG_INFO("Source topic was replaced, its consumer went with it",
                    {"identity", SrcIdentity},
                    {"current", entry.CreatedAt.TxId});
                return Reply(NYdb::TStatus(NYdb::EStatus::SUCCESS, {}));
            }
            Verifying = false;
            return SendDrop();
        }
        if (IsRetryableError(result)) {
            return Retry();
        }
        CheckParentDirectory(SrcPath);
    }

    void CheckParentDirectory(TString childPath) {
        const TString parent(ExtractParent(childPath));
        if (parent.empty()) {
            return Retry();
        }

        ChildPath = std::move(childPath);
        Send(YdbProxy, new TEvYdbProxy::TEvListDirectoryRequest(parent, {}), 0, ProxyGeneration);
    }

    bool SourceTopicIsGone(const NYdb::NScheme::TListDirectoryResult& result) const {
        using EType = NYdb::NScheme::ESchemeEntryType;
        const auto parentType = result.GetEntry().Type;
        if (!EqualToOneOf(parentType, EType::Directory, EType::SubDomain)) {
            // An ordinary source topic cannot be nested under a table or another topic.
            return EqualToOneOf(parentType, EType::Table, EType::Topic, EType::PqGroup);
        }

        // Directory listings include children regardless of their ACLs.
        const auto name = ExtractBase(ChildPath);
        const auto& children = result.GetChildren();
        const auto child = FindIf(children, [&](const auto& entry) {
            return TStringBuf(entry.Name) == name;
        });
        if (child == children.end()) {
            return true;
        }

        if (Kind == TReplication::ETargetKind::CdcTopic) {
            return ChildPath == ExtractParent(SrcPath) && !EqualToOneOf(child->Type, EType::Table, EType::Unknown);
        }

        return ChildPath == SrcPath
            && (!EqualToOneOf(child->Type, EType::Topic, EType::PqGroup, EType::Unknown)
                || (SrcIdentity && ToString(child->CreatedAt.TxId) != SrcIdentity));
    }

    void Handle(TEvYdbProxy::TEvListDirectoryResponse::TPtr& ev) {
        if (ev->Cookie != ProxyGeneration) {
            return;
        }

        const auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            if (SourceTopicIsGone(result)) {
                return Reply(NYdb::TStatus(NYdb::EStatus::SUCCESS, {}));
            }
            if (std::exchange(Verifying, false)) {
                return SendDrop();
            }
        } else if (EqualToOneOf(result.GetStatus(), NYdb::EStatus::SCHEME_ERROR, NYdb::EStatus::NOT_FOUND)) {
            return CheckParentDirectory(TString(ExtractParent(ChildPath)));
        } else {
            YDB_LOG_ERROR("Cannot confirm source topic absence",
                {"status", result.GetStatus()},
                {"issues", result.GetIssues().ToOneLineString()});
        }

        Retry();
    }

    void Reply(NYdb::TStatus result) {
        if (WaitForCleanup && !result.IsSuccess()) {
            return Retry();
        }
        Send(Parent, new TEvPrivate::TEvDropStreamResult(ReplicationId, TargetId, std::move(result)));
        PassAway();
    }

    void Retry() {
        // Give the slot to other removers while the source is unavailable.
        Send(Parent, new TEvPrivate::TEvCancelDropStream());
        Become(&TThis::StateRetry);
        Schedule(RetryInterval, new TEvents::TEvWakeup(ProxyGeneration));
    }

    STATEFN(StateRetry) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateRetry"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag == ProxyGeneration) {
            Failure.reset();
            RequestPermission();
        }
    }

    void Handle(TEvPrivate::TEvUpdateYdbProxy::TPtr& ev) {
        if (YdbProxy != ev->Get()->YdbProxy) {
            YdbProxy = ev->Get()->YdbProxy;
            ++ProxyGeneration;
            if (CurrentStateFunc() == &TThis::StateWork) {
                DropStream();
            } else if (CurrentStateFunc() == &TThis::StateRetry) {
                Failure.reset();
                RequestPermission();
            }
        }
    }

    void Cancel() {
        if (CurrentStateFunc() != &TThis::StateRetry) {
            Send(Parent, new TEvPrivate::TEvCancelDropStream());
        }
        PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_STREAM_REMOVER;
    }

    explicit TStreamRemover(const TStreamRemoverSettings& settings)
        : Parent(settings.Parent)
        , YdbProxy(settings.Proxy)
        , ReplicationId(settings.ReplicationId)
        , TargetId(settings.TargetId)
        , Kind(settings.Kind)
        , SrcPath(settings.SrcPath)
        , StreamName(settings.StreamName)
        , SrcIdentity(settings.SrcIdentity)
        , WaitForCleanup(settings.WaitForCleanup)
        , LogPrefix(CreateActorLogPrefix("StreamRemover", ReplicationId, TargetId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        switch (Kind) {
        case TReplication::ETargetKind::Table:
        case TReplication::ETargetKind::IndexTable:
        case TReplication::ETargetKind::CdcTopic:
        case TReplication::ETargetKind::Topic:
            return RequestPermission();
        case TReplication::ETargetKind::Transfer:
            Y_ABORT("Unreachable");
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
    ui64 ProxyGeneration = 0;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const TReplication::ETargetKind Kind;
    const TString SrcPath;
    const TString StreamName;
    const TString SrcIdentity; // topics followed by schema sync: the creation the consumer was added to
    const bool WaitForCleanup;
    TString ChildPath;
    bool Verifying = false; // listing the source before the drop
    std::optional<NYdb::TStatus> Failure; // a drop error waiting for the stream's absence to be checked
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    static constexpr auto RetryInterval = TDuration::Seconds(10);

}; // TStreamRemover

IActor* CreateStreamRemover(TReplication* replication, ui64 targetId, const TActorContext& ctx) {
    const auto* target = replication->FindTarget(targetId);
    Y_ABORT_UNLESS(target);
    auto srcPath = target->GetSrcPath();
    TString srcIdentity;
    if (target->GetKind() == TReplication::ETargetKind::Topic) {
        if (const auto* object = replication->GetSchemaSync().FindByTargetId(targetId)) {
            srcIdentity = object->SrcIdentity;
        }
        srcPath = CanonizePath(IsStartWithSlash(srcPath) ? srcPath
            : replication->GetConfig().GetSrcConnectionParams().GetDatabase() + "/" + srcPath);
    }
    return CreateStreamRemover({
        .Parent = ctx.SelfID,
        .Proxy = replication->GetYdbProxy(),
        .ReplicationId = replication->GetId(),
        .TargetId = target->GetId(),
        .Kind = target->GetKind(),
        .SrcPath = srcPath,
        .StreamName = target->GetStreamName(),
        .SrcIdentity = srcIdentity,
        .WaitForCleanup = replication->GetState() == TReplication::EState::Removing,
    });
}

IActor* CreateStreamRemover(TStreamRemoverSettings s) {
    return new TStreamRemover(s);
}

}
