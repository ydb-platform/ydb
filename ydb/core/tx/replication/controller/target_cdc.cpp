#include "target_cdc.h"
#include "stream_remover.h"

#include <ydb/core/base/path.h>

#include <ydb/core/protos/replication.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NReplication::NController {

using TCdc = NKikimrReplicationController::TCdcTarget;

TTargetCdcTopic::TTargetCdcTopic(TReplication* replication, ui64 id, const IConfig::TPtr& config)
    : TTargetTopic(replication, id, config)
    , Cdc(static_cast<const TConfig&>(*config).Cdc)
{
}

bool TTargetCdcTopic::IsPrepared() const {
    switch (Cdc.GetPhase()) {
    case TCdc::PREPARED:
    case TCdc::FINISHED:
        return true;
    default:
        return false;
    }
}

bool TTargetCdcTopic::FinishAfterDetach() {
    if (Cdc.GetPhase() == TCdc::FINISHED) {
        return false;
    }
    Y_ABORT_UNLESS(Cdc.GetPhase() == TCdc::PREPARED);
    Cdc.SetPhase(TCdc::FINISHED);
    SetDstState(EDstState::Done);
    return true;
}

bool TTargetCdcTopic::ActivateOnDetach() const {
    return Cdc.GetActivateOnDetach();
}

void TTargetCdcTopic::ApplyDstCreateResult(const TPathId& dstPathId, const TCdc& created) {
    if (!dstPathId) {
        // Persist the reserved CREATE before starting destination DDL.
        *Cdc.MutableTablePathId() = created.GetTablePathId();
        Cdc.SetActivateOnDetach(created.GetActivateOnDetach());
        Cdc.SetInitialCreateTxId(created.GetInitialCreateTxId());
        *Cdc.MutableDefinition() = created.GetDefinition();
        *Cdc.MutableTopicSetup() = created.GetTopicSetup();
        return;
    }

    SetDstPathId(dstPathId);
    SetDstState(EDstState::Alter);
    *Cdc.MutableStreamPathId() = created.GetStreamPathId();
    Cdc.ClearInitialCreateTxId();
    Cdc.ClearSourceStream();
    Cdc.ClearDefinition();
    Cdc.ClearTopicSetup();

    const auto* replication = GetReplication();
    if (replication->GetState() == TReplication::EState::Removing) {
        // Initial setup leaves the disabled stream without a mirrorer.
        Cdc.SetPhase(TCdc::FINISHED);
        SetDstState(EDstState::Done);
    } else if (replication->GetDesiredState() == TReplication::EState::Done
        && Cdc.GetPhase() == TCdc::STOPPING)
    {
        Cdc.SetPhase(TCdc::PREPARED);
    }
}

bool TTargetCdcTopic::PrepareForceDone(const TActorContext& ctx) {
    if (Cdc.GetPhase() != TCdc::RUNNING) {
        return false;
    }

    if (Cdc.HasSourceStream() && !Cdc.HasInitialCreateTxId()) {
        // Cancel source preparation before any destination DDL. Keep its cleanup metadata.
        Shutdown(ctx);
        SetDstState(TReplication::EDstState::Done);
        Cdc.SetPhase(TCdc::FINISHED);
        if (GetStreamState() != TReplication::EStreamState::Error) {
            SetIssue({});
        }
    } else {
        // An admitted initial CREATE can finish locally even when the source is offline.
        Cdc.SetPhase(TCdc::STOPPING);
    }
    return true;
}

bool TTargetCdcTopic::PrepareDirectDrop() {
    if (Cdc.GetPhase() == TCdc::FINISHED) {
        return false;
    }

    if (Cdc.GetPhase() == TCdc::PREPARED) {
        Cdc.SetPhase(TCdc::FINISHED);
        SetDstState(EDstState::Done);
    } else {
        Cdc.SetPhase(TCdc::STOPPING);
        SetDstState(EDstState::Alter);
    }
    return true;
}

bool TTargetCdcTopic::FinishAbsentStream(const TActorContext& ctx) {
    const auto* replication = GetReplication();
    if (replication->GetState() != TReplication::EState::Removing
        && !(replication->GetDesiredState() == TReplication::EState::Done && Cdc.GetPhase() == TCdc::STOPPING))
    {
        return false;
    }

    Cdc.ClearInitialCreateTxId();
    Cdc.SetPhase(TCdc::FINISHED);
    SetDstState(EDstState::Done);
    Shutdown(ctx);
    return true;
}

bool TTargetCdcTopic::OnDstAltered(const TActorContext& ctx) {
    if (Cdc.GetPhase() != TCdc::STOPPING) {
        return false;
    }

    if (GetReplication()->GetState() == TReplication::EState::Removing) {
        Cdc.SetPhase(TCdc::FINISHED);
        SetDstState(EDstState::Done);
    } else {
        Cdc.SetPhase(TCdc::PREPARED);
    }

    Shutdown(ctx);
    return true;
}

IActor* TTargetCdcTopic::MakeStreamRemover(const TActorContext& ctx) const {
    const auto* replication = GetReplication();
    const auto path = GetCanonicalSourceTopicPath();
    return CreateCdcStreamConsumerRemover(ctx.SelfID, replication->GetYdbProxy(),
        replication->GetId(), GetId(), TString(ExtractParent(path)), TString(ExtractBase(path)), GetStreamConsumerName());
}

bool TTargetCdcTopic::CanDetachWithoutStream() const {
    return GetReplication()->GetState() != TReplication::EState::Removing && TBase::CanDetachWithoutStream();
}

TCdc& TTargetCdcTopic::GetCdc() { return Cdc; }
const TCdc& TTargetCdcTopic::GetCdc() const { return Cdc; }

bool TTargetCdcTopic::IsExpectedDstCreator(const TActorId& actor) const {
    return (HandoffActor && HandoffActor == actor) || TBase::IsExpectedDstCreator(actor);
}

void TTargetCdcTopic::Progress(const TActorContext& ctx) {
    auto* replication = GetReplication();
    if (GetDstState() == EDstState::Creating && Cdc.HasInitialCreateTxId()) {
        if (!HandoffActor) {
            HandoffActor = ctx.Register(MakeDstCreator(ctx));
        }
        return;
    }
    if (GetDstState() == EDstState::Creating && GetStreamState() == EStreamState::Ready) {
        const auto* table = replication->FindTarget(Cdc.GetParentTargetId());
        if (!table || !table->GetDstPathId()
            || !EqualToOneOf(table->GetDstState(), EDstState::Ready, EDstState::Paused, EDstState::PreparingCdc))
        {
            return;
        }
    }

    if (GetDstState() == EDstState::Alter) {
        switch (Cdc.GetPhase()) {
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
