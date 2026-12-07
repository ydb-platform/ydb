#include "dst_alterer.h"
#include "dst_creator.h"
#include "dst_remover.h"
#include "logging.h"
#include "private_events.h"
#include "target_base.h"
#include "util.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/library/actors/core/events.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using ETargetKind = TReplication::ETargetKind;
using EDstState = TReplication::EDstState;
using EStreamState = TReplication::EStreamState;

namespace {

bool CanAttachDestination(const TReplication* replication, ETargetKind kind) {
    if (replication->GetState() == TReplication::EState::Removing
        || replication->GetDesiredState() == TReplication::EState::Done)
    {
        return false;
    }

    if (replication->GetDesiredState() == TReplication::EState::Paused) {
        return kind != ETargetKind::Topic && replication->GetConfig().GetInitialScan();
    }

    return true;
}

} // anonymous namespace

TTargetBase::TConfigBase::TConfigBase(ETargetKind kind, const TString& srcPath, const TString& dstPath)
    : Kind(kind)
    , SrcPath(srcPath)
    , DstPath(dstPath)
{
}

ETargetKind TTargetBase::TConfigBase::GetKind() const {
    return Kind;
}

const TString& TTargetBase::TConfigBase::GetSrcPath() const {
    return SrcPath;
}

const TString& TTargetBase::TConfigBase::GetDstPath() const {
    return DstPath;
}

bool TTargetBase::TConfigBase::GetSrcIsImpl() const {
    return false;
}

TTargetBase::TTargetBase(
        TReplication* replication,
        ETargetKind kind,
        ui64 id,
        const IConfig::TPtr& config)
    : Replication(replication)
    , Kind(kind)
    , Id(id)
    , Config(config)
{
    Y_ABORT_UNLESS(kind == config->GetKind());
}

ui64 TTargetBase::GetId() const {
    return Id;
}

ETargetKind TTargetBase::GetKind() const {
    return Kind;
}

const TReplication::ITarget::IConfig::TPtr& TTargetBase::GetConfig() const {
    return Config;
}

const TString& TTargetBase::GetSrcPath() const {
    return Config->GetSrcPath();
}

const TString& TTargetBase::GetDstPath() const {
    return Config->GetDstPath();
}

EDstState TTargetBase::GetDstState() const {
    return DstState;
}

void TTargetBase::SetDstState(const EDstState value) {
    DstState = value;
    switch (DstState) {
    case EDstState::Alter:
        Replication->AddPendingAlterTarget(Id);
        break;
    default:
        Replication->RemovePendingAlterTarget(Id);
        break;
    }

    if (DstState != EDstState::Creating) {
        Reset(DstCreator);
        DstCreateCanceller = {};
    }
    if (DstState != EDstState::Ready) {
        Reset(WorkerRegistar);
    }
    if (DstState != EDstState::Alter) {
        Reset(DstAlterer);
    }
    if (DstState != EDstState::Removing) {
        Reset(DstRemover);
    }
    if (DstState != EDstState::Alter && DstState != EDstState::Removing) {
        PendingRemoveWorkers = false;
    }
}

const TPathId& TTargetBase::GetDstPathId() const {
    return DstPathId;
}

bool TTargetBase::IsExpectedDstCreator(const TActorId& actorId) const {
    return actorId && (actorId == DstCreator || actorId == DstCreateCanceller);
}

bool TTargetBase::IsExpectedDstAlterer(const TActorId& actorId) const {
    return DstAlterer && DstAlterer == actorId;
}

void TTargetBase::SetDstPathId(const TPathId& value) {
    DstPathId = value;
}

const TString& TTargetBase::GetStreamName() const {
    return StreamName;
}

void TTargetBase::SetStreamName(const TString& value) {
    StreamName = value;
}

const TString& TTargetBase::GetStreamConsumerName() const {
    return StreamConsumerName;
}

void TTargetBase::SetStreamConsumerName(const TString& value) {
    StreamConsumerName = value;
}

EStreamState TTargetBase::GetStreamState() const {
    return StreamState;
}

void TTargetBase::SetStreamState(EStreamState value) {
    StreamState = value;
}

std::optional<bool> TTargetBase::GetStreamSchemaChanges() const {
    return StreamSchemaChanges;
}

void TTargetBase::SetStreamSchemaChanges(bool value) {
    StreamSchemaChanges = value;
}

const TString& TTargetBase::GetIssue() const {
    return Issue;
}

void TTargetBase::SetIssue(const TString& value) {
    Issue = value;
    TruncatedIssue(Issue);
}

void TTargetBase::AddWorker(ui64 id) {
    if (Workers.try_emplace(id).second) {
        TLagProvider::AddPendingLag(id);
        Replication->UpdateLag(GetId(), GetLag());
    }
}

void TTargetBase::RemoveWorker(ui64 id) {
    const auto it = Workers.find(id);
    if (it == Workers.end()) {
        return;
    }

    TLagProvider::RemoveLag(it->second, id);
    Workers.erase(it);
    Replication->UpdateLag(GetId(), GetLag());
}

const NKikimrReplication::TReplicationLocationConfig& TTargetBase::GetLocation() const {
    return Replication->GetLocation();
}

TVector<ui64> TTargetBase::GetWorkers() const {
    TVector<ui64> result(::Reserve(Workers.size()));
    for (const auto& [id, _] : Workers) {
        result.push_back(id);
    }
    return result;
}

bool TTargetBase::HasWorkers() const {
    return !Workers.empty();
}

bool TTargetBase::HasWorker(ui64 id) const {
    return Workers.contains(id);
}

void TTargetBase::RemoveWorkers(const TActorContext& ctx) {
    if (!PendingRemoveWorkers) {
        PendingRemoveWorkers = true;
        for (const auto& [id, _] : Workers) {
            ctx.Send(ctx.SelfID, new TEvPrivate::TEvRemoveWorker(Replication->GetId(), Id, id));
        }
    }
}

void TTargetBase::UpdateLag(ui64 workerId, TDuration lag) {
    auto it = Workers.find(workerId);
    if (it == Workers.end()) {
        return;
    }

    if (TLagProvider::UpdateLag(it->second, workerId, lag)) {
        Replication->UpdateLag(GetId(), GetLag());
    }
}

void TTargetBase::InvalidateLag(ui64 workerId) {
    const auto it = Workers.find(workerId);
    if (it == Workers.end()) {
        return;
    }

    TLagProvider::InvalidateLag(it->second, workerId);
    Replication->UpdateLag(GetId(), GetLag());
}

const std::optional<TDuration> TTargetBase::GetLag() const {
    return TLagProvider::GetLag();
}

void TTargetBase::Progress(const TActorContext& ctx) {
    switch (DstState) {
    case EDstState::Creating:
        if (Kind == ETargetKind::Topic && Replication->GetDesiredState() == TReplication::EState::Paused) {
            break;
        }
        if (!DstCreator && !Replication->GetYdbProxy() && IsSchemaSync(Replication->GetConfig())
            && Replication->GetDesiredState() == TReplication::EState::Done
            && Replication->GetState() != TReplication::EState::Removing)
        {
            // The creator must describe the source: fail the create, the removal it blocks goes on locally.
            if (!DstCreateCanceller) {
                YDB_LOG_WARN_CTX(ctx, "Dst create cancelled: DONE has no source connection",
                    {"rid", Replication->GetId()},
                    {"tid", Id},
                    {"dstPath", GetDstPath()});
                DstCreateCanceller = ctx.SelfID;
                ctx.Send(ctx.SelfID, new TEvPrivate::TEvCreateDstResult(Replication->GetId(), Id,
                    NKikimrScheme::StatusNotAvailable, "DONE has no source connection"));
            }
        } else if (!DstCreator) {
            DstCreator = ctx.Register(CreateDstCreator(Replication, Id, ctx));
        }
        break;
    case EDstState::Ready:
        if (Kind == ETargetKind::Topic) {
            break;
        }
        if (WorkerRegistar && WorkerRegistarProxy != Replication->GetYdbProxy()) {
            // Registration also captures connection settings for the workers.
            // Restart this read-only actor so both its proxy and settings refresh.
            Reset(WorkerRegistar);
        }
        if (Replication->GetState() == TReplication::EState::Ready && !WorkerRegistar) {
            WorkerRegistar = ctx.Register(CreateWorkerRegistar(ctx));
            WorkerRegistarProxy = Replication->GetYdbProxy();
        }
        break;
    case EDstState::Alter:
        if (Workers) {
            RemoveWorkers(ctx);
        } else if (!DstCreator) {
            const bool canAttach = !DstPathId && CanAttachDestination(Replication, Kind);
            if (canAttach) {
                DstCreator = ctx.Register(CreateDstCreator(Replication, Id, ctx));
            } else if (!DstAlterer) {
                DstAlterer = ctx.Register(CreateDstAlterer(Replication, Id, ctx));
            }
        }
        break;
    case EDstState::Done:
        break;
    case EDstState::Removing:
        if (Workers) {
            RemoveWorkers(ctx);
        } else if (!DstRemover) {
            DstRemover = ctx.Register(CreateDstRemover(Replication, Id, ctx));
        }
        break;
    case EDstState::Paused:
    case EDstState::WaitingImport:
        break;
    case EDstState::Error:
    case EDstState::Attaching: // Deprecated.
        break;
    }

    if (DstCreator && Replication->GetYdbProxy()) {
        // A config-only ALTER can replace the proxy while the creator is running.
        ctx.Send(DstCreator, new TEvPrivate::TEvUpdateYdbProxy(Replication->GetYdbProxy()));
    }
}

void TTargetBase::Shutdown(const TActorContext& ctx) {
    TVector<TActorId*> toShutdown = {
        &DstCreator,
        &DstAlterer,
        &DstRemover,
        &WorkerRegistar,
    };

    for (auto* x : toShutdown) {
        if (auto actorId = std::exchange(*x, {})) {
            ctx.Send(actorId, new TEvents::TEvPoison());
        }
    }
    DstCreateCanceller = {};
}

void TTargetBase::Reset(TActorId& id) {
    if (auto actorId = std::exchange(id, {})) {
        TlsActivationContext->AsActorContext().Send(actorId, new TEvents::TEvPoison());
    }
}

void TTargetBase::UpdateConfig(const NKikimrReplication::TReplicationConfig&) {
}

TString TTargetBase::GetSrcIndexPath() const {
    Y_ABORT("Unreachable");
}

}
