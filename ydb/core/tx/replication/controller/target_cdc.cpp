#include "target_cdc.h"
#include "dst_creator.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NReplication::NController {

using TCdc = NKikimrReplicationController::TCdcTarget;

TTargetCdc::TTargetCdc(TReplication* replication, ui64 id, const IConfig::TPtr& config)
    : TTargetTopic(replication, id, config)
    , Cdc(static_cast<const TConfig&>(*config).Cdc)
{
    replication->RegisterCdcChild(Cdc.GetParentTargetId(), *this);
}

TCdc& TTargetCdc::GetCdc() { return Cdc; }
const TCdc& TTargetCdc::GetCdc() const { return Cdc; }

bool TTargetCdc::ActivateOnDetach() const {
    return Cdc.GetActivateOnDetach();
}

void TTargetCdc::ApplyDstCreateResult(const TPathId& dstPathId, const TCdc& created) {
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

bool TTargetCdc::PrepareForceDone(const TActorContext& ctx) {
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

bool TTargetCdc::PrepareDirectDrop() {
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

bool TTargetCdc::FinishAbsentStream(const TActorContext& ctx) {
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

bool TTargetCdc::OnDstAltered(const TActorContext& ctx) {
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

bool TTargetCdc::IsExpectedDstCreator(const TActorId& actor) const {
    return (HandoffActor && HandoffActor == actor) || TBase::IsExpectedDstCreator(actor);
}

void TTargetCdc::Progress(const TActorContext& ctx) {
    auto* replication = GetReplication();
    if (GetDstState() == EDstState::Creating && Cdc.HasInitialCreateTxId()) {
        if (!HandoffActor) {
            HandoffActor = ctx.Register(CreateDstCreator(replication, GetId(), ctx));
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

void TTargetCdc::Shutdown(const TActorContext& ctx) {
    Reset(HandoffActor);
    TTargetTopic::Shutdown(ctx);
}

TTargetCdc* TTargetCdc::Cast(TReplication::ITarget* target) {
    return target && target->GetKind() == TReplication::ETargetKind::CdcTopic
        ? static_cast<TTargetCdc*>(target) : nullptr;
}

const TTargetCdc* TTargetCdc::Cast(const TReplication::ITarget* target) {
    return target && target->GetKind() == TReplication::ETargetKind::CdcTopic
        ? static_cast<const TTargetCdc*>(target) : nullptr;
}

bool TTargetCdc::IsUserStream(const NYdb::NTable::TChangefeedDescription& stream) {
    Ydb::Table::ChangefeedDescription proto;
    stream.SerializeTo(proto);
    return IsUserStream(proto);
}

bool TTargetCdc::IsUserStream(const Ydb::Table::ChangefeedDescription& stream) {
    return stream.format() != Ydb::Table::ChangefeedFormat::FORMAT_UNSPECIFIED
        && !stream.attributes().contains("__async_replication");
}

}
