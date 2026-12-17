#include "target_cdc.h"
#include "stream_remover.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NReplication::NController {

using TCdc = NKikimrReplicationController::TCdcTarget;

struct TTargetCdcTopic::TConfig: public TConfigBase {
    TConfig(const TString& srcPath, const TString& dstPath, const TCdc& cdc)
        : TConfigBase(ETargetKind::CdcTopic, srcPath, dstPath)
        , Cdc(cdc)
    {
    }

    TCdc Cdc;
};

TReplication::ITarget::IConfig::TPtr TTargetCdcTopic::MakeConfig(const TString& srcPath, const TString& dstPath,
        const TCdc& cdc)
{
    return std::make_shared<TConfig>(srcPath, dstPath, cdc);
}

TTargetCdcTopic::TTargetCdcTopic(TReplication* replication, ui64 id, const IConfig::TPtr& config)
    : TTargetTopic(replication, id, config)
    , Cdc(std::make_unique<TCdc>(static_cast<const TConfig&>(*config).Cdc))
{
}

TTargetCdcTopic::~TTargetCdcTopic() = default;

bool TTargetCdcTopic::IsPrepared() const {
    switch (Cdc->GetPhase()) {
    case TCdc::PREPARED:
    case TCdc::FINISHED:
        return true;
    default:
        return false;
    }
}

bool TTargetCdcTopic::FinishAfterDetach() {
    if (Cdc->GetPhase() == TCdc::FINISHED) {
        return false;
    }
    Y_ABORT_UNLESS(Cdc->GetPhase() == TCdc::PREPARED);
    Cdc->SetPhase(TCdc::FINISHED);
    SetDstState(EDstState::Done);
    return true;
}

bool TTargetCdcTopic::ActivateOnDetach() const {
    return Cdc->GetActivateOnDetach();
}

void TTargetCdcTopic::SaveCreateIntent(const TCdc& prepared) {
    *Cdc->MutableTablePathId() = prepared.GetTablePathId();
    Cdc->SetActivateOnDetach(prepared.GetActivateOnDetach());
    Cdc->SetInitialCreateTxId(prepared.GetInitialCreateTxId());
    *Cdc->MutableDefinition() = prepared.GetDefinition();
    *Cdc->MutableTopicSetup() = prepared.GetTopicSetup();
}

void TTargetCdcTopic::CompleteCreate(const TPathId& topicPathId, const TPathId& streamPathId) {
    SetDstPathId(topicPathId);
    SetDstState(EDstState::Alter);
    streamPathId.ToProto(Cdc->MutableStreamPathId());
    Cdc->ClearInitialCreateTxId();
    Cdc->ClearSourceStream();
    Cdc->ClearDefinition();
    Cdc->ClearTopicSetup();

    const auto* replication = GetReplication();
    if (replication->GetState() == TReplication::EState::Removing) {
        // Initial setup leaves the disabled stream without a mirrorer.
        Cdc->SetPhase(TCdc::FINISHED);
        SetDstState(EDstState::Done);
    } else if (replication->GetDesiredState() == TReplication::EState::Done
        && Cdc->GetPhase() == TCdc::STOPPING)
    {
        Cdc->SetPhase(TCdc::PREPARED);
    }
}

bool TTargetCdcTopic::PrepareForceDone(const TActorContext& ctx) {
    if (Cdc->GetPhase() != TCdc::RUNNING) {
        return false;
    }

    // Invalidate a pending mirror start before STOPPING, even if DONE is deferred.
    // Keep the actor completing an admitted CREATE.
    TBase::Shutdown(ctx);

    if (Cdc->HasSourceStream() && !Cdc->HasInitialCreateTxId()) {
        // Cancel source preparation before any destination DDL. Keep its cleanup metadata.
        SetDstState(TReplication::EDstState::Done);
        Cdc->SetPhase(TCdc::FINISHED);
        if (GetStreamState() != TReplication::EStreamState::Error) {
            SetIssue({});
        }
    } else {
        // An admitted initial CREATE can finish locally even when the source is offline.
        Cdc->SetPhase(TCdc::STOPPING);
    }
    return true;
}

bool TTargetCdcTopic::PrepareDropDuringCreation(bool cascade, bool abandonSource, const TActorContext& ctx) {
    if (!Cdc->HasSourceStream() || GetDstPathId()) {
        return false;
    }

    // SWITCHOVER only attaches an existing feed. Until CompleteCreate saves its topic id,
    // no mirror can have started, so DROP must not retry the attachment.
    const bool finishDestination = Cdc->HasInitialCreateTxId() && !cascade
        && !IsSwitchover(GetReplication()->GetConfig());
    const bool removeSource = !abandonSource && !GetStreamName().empty();
    const bool finishSource = removeSource && !Cdc->HasInitialCreateTxId() && GetStreamState() == EStreamState::Creating;
    const bool creatingDestination = finishDestination && GetDstState() == EDstState::Creating;
    if (!finishSource && !creatingDestination) {
        Shutdown(ctx);
    }

    if (!finishSource) {
        SetStreamState(removeSource ? EStreamState::Removing : EStreamState::Removed);
    }
    SetDstState(finishDestination ? EDstState::Creating : EDstState::Done);
    return true;
}

bool TTargetCdcTopic::KeepCreateDuringAlter(const TActorContext& ctx) {
    if (!Cdc->HasSourceStream() || GetDstPathId() || GetDstState() == EDstState::Done) {
        return false;
    }

    const auto desired = GetReplication()->GetDesiredState();
    const bool resuming = desired == TReplication::EState::Ready;
    const bool finishing = desired == TReplication::EState::Done && Cdc->HasInitialCreateTxId();
    const bool retrySource = resuming && GetStreamState() == EStreamState::Error;
    const bool retryDestination = GetDstState() == EDstState::Error && (resuming || finishing);
    if (retrySource || retryDestination) {
        Shutdown(ctx);
        SetDstState(EDstState::Creating);
        if (retrySource) {
            SetStreamState(EStreamState::Creating);
        }
    }
    return true;
}

bool TTargetCdcTopic::PrepareDirectDrop() {
    if (Cdc->GetPhase() == TCdc::FINISHED) {
        return false;
    }

    if (Cdc->GetPhase() == TCdc::PREPARED) {
        Cdc->SetPhase(TCdc::FINISHED);
        SetDstState(EDstState::Done);
    } else {
        Cdc->SetPhase(TCdc::STOPPING);
        SetDstState(EDstState::Alter);
    }
    return true;
}

bool TTargetCdcTopic::FinishAbsentStream(const TActorContext& ctx) {
    const auto* replication = GetReplication();
    const bool stoppingForDone = replication->GetDesiredState() == TReplication::EState::Done
        && Cdc->GetPhase() == TCdc::STOPPING;
    if (replication->GetState() != TReplication::EState::Removing && !stoppingForDone) {
        return false;
    }

    Cdc->ClearInitialCreateTxId();
    Cdc->SetPhase(TCdc::FINISHED);
    SetDstState(EDstState::Done);
    Shutdown(ctx);
    return true;
}

bool TTargetCdcTopic::OnDstAltered(const TActorContext& ctx) {
    if (Cdc->GetPhase() != TCdc::STOPPING) {
        return false;
    }

    if (GetReplication()->GetState() == TReplication::EState::Removing) {
        Cdc->SetPhase(TCdc::FINISHED);
        SetDstState(EDstState::Done);
    } else {
        Cdc->SetPhase(TCdc::PREPARED);
    }

    Shutdown(ctx);
    return true;
}

IActor* TTargetCdcTopic::MakeStreamRemover(const TActorContext& ctx) const {
    const auto* replication = GetReplication();
    return CreateStreamRemover({
        .Parent = ctx.SelfID,
        .Proxy = replication->GetYdbProxy(),
        .ReplicationId = replication->GetId(),
        .TargetId = GetId(),
        .Kind = GetKind(),
        .SrcPath = GetCanonicalSourceTopicPath(),
        .StreamName = GetStreamConsumerName(),
    });
}

bool TTargetCdcTopic::CanDetachWithoutStream() const {
    return GetReplication()->GetState() != TReplication::EState::Removing && TBase::CanDetachWithoutStream();
}

TCdc& TTargetCdcTopic::GetCdc() {
    return *Cdc;
}

const TCdc& TTargetCdcTopic::GetCdc() const {
    return *Cdc;
}

bool TTargetCdcTopic::IsExpectedDstCreator(const TActorId& actor) const {
    return (HandoffActor && HandoffActor == actor) || TBase::IsExpectedDstCreator(actor);
}

void TTargetCdcTopic::Progress(const TActorContext& ctx) {
    auto* replication = GetReplication();
    if (GetDstState() == EDstState::Creating && Cdc->HasInitialCreateTxId()) {
        if (!HandoffActor) {
            HandoffActor = ctx.Register(MakeDstCreator(ctx, false));
        }
        return;
    }
    if (GetDstState() == EDstState::Creating && GetStreamState() == EStreamState::Ready) {
        const auto* table = replication->FindTarget(Cdc->GetParentTargetId());
        if (!table || !table->GetDstPathId()) {
            return;
        }

        // On resume the attached parent waits in Alter until its CDC children are ready.
        const bool resuming = table->GetDstState() == EDstState::Alter
            && replication->GetDesiredState() == TReplication::EState::Ready;
        if (!resuming && !EqualToOneOf(table->GetDstState(), EDstState::Ready, EDstState::Paused, EDstState::PreparingCdc)) {
            return;
        }
    }

    if (GetDstState() == EDstState::Alter) {
        switch (Cdc->GetPhase()) {
        case TCdc::RUNNING:
            if (replication->GetDesiredState() == TReplication::EState::Done) {
                return; // No CDC handoff policy has been admitted.
            }
            break;
        case TCdc::PREPARED:
        case TCdc::FINISHED:
            return;
        default:
            break;
        }
    }
    TTargetTopic::Progress(ctx);
}

void TTargetCdcTopic::Shutdown(const TActorContext& ctx) {
    Reset(HandoffActor);
    TTargetTopic::Shutdown(ctx);
}

TTargetCdcTopic* TTargetCdcTopic::Cast(TReplication::ITarget* target) {
    return target && target->GetKind() == TReplication::ETargetKind::CdcTopic
        ? static_cast<TTargetCdcTopic*>(target) : nullptr;
}

const TTargetCdcTopic* TTargetCdcTopic::Cast(const TReplication::ITarget* target) {
    return target && target->GetKind() == TReplication::ETargetKind::CdcTopic
        ? static_cast<const TTargetCdcTopic*>(target) : nullptr;
}

bool TTargetCdcTopic::IsUserStream(const NYdb::NTable::TChangefeedDescription& stream) {
    Ydb::Table::ChangefeedDescription proto;
    stream.SerializeTo(proto);
    return IsUserStream(proto);
}

bool TTargetCdcTopic::IsUserStream(const Ydb::Table::ChangefeedDescription& stream) {
    return stream.format() != Ydb::Table::ChangefeedFormat::FORMAT_UNSPECIFIED
        && !stream.attributes().contains("__async_replication");
}

}
