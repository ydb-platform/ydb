#include "target_cdc.h"
#include "private_events.h"
#include "stream_remover.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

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

void TTargetCdcTopic::Finish() {
    Cdc->SetPhase(TCdc::FINISHED);
    SetDstState(EDstState::Done);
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
        Finish();
    } else if (replication->GetDesiredState() == TReplication::EState::Done
        && Cdc->GetPhase() == TCdc::STOPPING)
    {
        Cdc->SetPhase(TCdc::PREPARED);
    }
}

bool TTargetCdcTopic::KeepCreateDuringAlter(const TActorContext& ctx) {
    if (!Cdc->HasSourceStream() || GetDstPathId() || GetDstState() == EDstState::Done) {
        return false;
    }

    const auto desired = GetReplication()->GetDesiredState();
    const bool resuming = desired == TReplication::EState::Ready;
    const bool retrySource = resuming && GetStreamState() == EStreamState::Error;
    const bool retryDestination = GetDstState() == EDstState::Error && resuming;
    if (retrySource || retryDestination) {
        Shutdown(ctx);
        SetDstState(EDstState::Creating);
        if (retrySource) {
            SetStreamState(EStreamState::Creating);
        }
    }
    return true;
}

bool TTargetCdcTopic::HandleCreateFailure(ECdcCreateFailure failure, const TActorContext& ctx) {
    switch (failure) {
    case ECdcCreateFailure::UnsupportedPartitions:
        // The source consumer was registered before we knew both partition layouts.
        if (GetStreamState() == EStreamState::Ready) {
            SetStreamState(EStreamState::Removing);
        }
        break;
    case ECdcCreateFailure::StreamAbsent:
    case ECdcCreateFailure::Other:
        return false;
    }

    Cdc->ClearInitialCreateTxId();
    Finish();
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
        if (IsPrepared()) {
            return;
        }
        if (Cdc->GetPhase() == TCdc::RUNNING && replication->GetDesiredState() == TReplication::EState::Done) {
            return; // No CDC handoff policy has been admitted.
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

bool TTargetCdcTopic::IsUserStream(const Ydb::Table::ChangefeedDescription& stream) {
    return stream.format() != Ydb::Table::ChangefeedFormat::FORMAT_UNSPECIFIED
        && !stream.attributes().contains("__async_replication");
}

bool TTargetCdcTopic::CanMirror(const Ydb::Table::ChangefeedDescription& stream) {
    using TFeed = Ydb::Table::ChangefeedDescription;
    if (!EqualToOneOf(stream.state(), TFeed::STATE_ENABLED, TFeed::STATE_DISABLED, TFeed::STATE_INITIAL_SCAN)) {
        return false;
    }

    if (!IsUserStream(stream) || stream.name().empty() || stream.name().find('/') != TString::npos) {
        return false;
    }

    return !stream.schema_changes() && !stream.virtual_timestamps() && !stream.has_resolved_timestamps_interval();
}

}
