#include "dq_checkpoints.h"
#include "dq_compute_actor_checkpoints.h"

#include <ydb/library/services/services.pb.h>
#include <ydb/library/yql/dq/actors/dq.h>
#include <ydb/library/yql/dq/common/dq_common.h>

#include <yql/essentials/minikql/comp_nodes/mkql_saveload.h>

#include <algorithm>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE

namespace NYql::NDq {

using namespace NActors;

namespace {

constexpr TDuration SLOW_CHECKPOINT_DURATION = TDuration::Minutes(1);

TString MakeStringForLog(const NDqProto::TCheckpoint& checkpoint) {
    return TStringBuilder() << checkpoint.GetGeneration() << "." << checkpoint.GetId();
}

std::vector<ui64> TaskIdsFromLoadPlan(const NDqProto::NDqStateLoadPlan::TTaskPlan& plan) {
    std::vector<ui64> taskIds;

    if (const auto& program = plan.GetProgram(); program.GetStateType() == NDqProto::NDqStateLoadPlan::STATE_TYPE_FOREIGN && !program.HasState() && program.HasForeignTaskId()) {
        taskIds.push_back(program.GetForeignTaskId());
    }

    for (const auto& sourcePlan : plan.GetSources()) {
        if (sourcePlan.GetStateType() == NDqProto::NDqStateLoadPlan::STATE_TYPE_FOREIGN && !sourcePlan.HasState()) {
            for (const auto& foreignTaskSource : sourcePlan.GetForeignTasksSources()) {
                taskIds.push_back(foreignTaskSource.GetTaskId());
            }
        }
    }
    std::sort(taskIds.begin(), taskIds.end());
    taskIds.erase(std::unique(taskIds.begin(), taskIds.end()), taskIds.end());
    return taskIds;
}

const TComputeActorState& FindTaskState(
    const ui64 taskId,
    const std::vector<TComputeActorState>& states,
    const std::vector<ui64>& taskIds)
{
    // Find state index
    const auto stateIndexIt = std::lower_bound(taskIds.begin(), taskIds.end(), taskId);
    YQL_ENSURE(stateIndexIt != taskIds.end() && *stateIndexIt == taskId, "Task " << taskId << " was not found in plan");
    const size_t stateIndex = std::distance(taskIds.begin(), stateIndexIt);
    YQL_ENSURE(stateIndex < states.size(), "Missing checkpoint state for task " << taskId);
    return states[stateIndex];
}

const TSourceState& FindSourceState(
    const NDqProto::NDqStateLoadPlan::TSourcePlan::TForeignTaskSource& foreignTaskSource,
    const std::vector<TComputeActorState>& states,
    const std::vector<ui64>& taskIds)
{
    const auto& state = FindTaskState(foreignTaskSource.GetTaskId(), states, taskIds);
    for (const TSourceState& sourceState : state.Sources) {
        if (sourceState.InputIndex == foreignTaskSource.GetInputIndex()) {
            return sourceState;
        }
    }
    YQL_ENSURE(false, "Source input index " << foreignTaskSource.GetInputIndex() << " was not found in state");
    // Make compiler happy
    return state.Sources.front();
}

TComputeActorState CombineForeignState(
    const NDqProto::NDqStateLoadPlan::TTaskPlan& plan,
    const std::vector<TComputeActorState>& states,
    const std::vector<ui64>& taskIds)
{
    TComputeActorState state;
    auto& program = state.MiniKqlProgram.ConstructInPlace();
    program.Data.Version = TDqComputeActorCheckpoints::ComputeActorCurrentStateVersion;

    if (const auto& programPlan = plan.GetProgram(); programPlan.GetStateType() == NDqProto::NDqStateLoadPlan::STATE_TYPE_FOREIGN) {
        if (programPlan.HasState()) {
            program.Data.Blob = programPlan.GetState();
            program.RuntimeVersion = NDqProto::RUNTIME_VERSION_YQL_1_0;
        } else {
            YQL_ENSURE(programPlan.HasForeignTaskId(), "Foreign program checkpoint requires explicit state or a task ID");
            const auto& saved = FindTaskState(programPlan.GetForeignTaskId(), states, taskIds);
            YQL_ENSURE(saved.MiniKqlProgram, "Missing program checkpoint for task " << programPlan.GetForeignTaskId());
            program = *saved.MiniKqlProgram;
        }
    } else {
        YQL_ENSURE(programPlan.GetStateType() == NDqProto::NDqStateLoadPlan::STATE_TYPE_EMPTY, "Unsupported program state type. Plan must be either empty or foreign but got: " << plan);
    }

    for (const auto& sinkPlan : plan.GetSinks()) {
        YQL_ENSURE(sinkPlan.GetStateType() == NDqProto::NDqStateLoadPlan::STATE_TYPE_EMPTY, "Unsupported sink state type. Plan: " << sinkPlan);
    }

    for (const auto& sourcePlan : plan.GetSources()) {
        if (const auto stateType = sourcePlan.GetStateType(); stateType == NDqProto::NDqStateLoadPlan::STATE_TYPE_FOREIGN) {
            state.Sources.push_back({});
            auto& sourceState = state.Sources.back();
            sourceState.InputIndex = sourcePlan.GetInputIndex();

            if (sourcePlan.HasState()) {
                sourceState.Data.emplace_back(sourcePlan.GetState(), sourcePlan.GetStateVersion());
            } else {
                for (const auto& foreignTaskSource : sourcePlan.GetForeignTasksSources()) {
                    const TSourceState& srcSourceState = FindSourceState(foreignTaskSource, states, taskIds);
                    for (const TStateData& data : srcSourceState.Data) {
                        sourceState.Data.emplace_back(data);
                    }
                }
            }
            YQL_ENSURE(sourceState.DataSize(), "No data was loaded to source " << sourcePlan.GetInputIndex());
        } else {
            YQL_ENSURE(sourcePlan.GetStateType() == NDqProto::NDqStateLoadPlan::STATE_TYPE_EMPTY, "Unsupported source state type. Plan must be either empty or foreign but got: " << sourcePlan);
        }
    }

    return state;
}

NDqProto::ECheckpointingMode GetInputsCheckpointingMode(const google::protobuf::RepeatedPtrField<NDqProto::TTaskInput>& inputs) {
    for (const auto& input : inputs) {
        if (const TString& srcType = input.GetSource().GetType(); srcType && IsInfiniteSourceType(srcType)) {
            return NDqProto::CHECKPOINTING_MODE_DEFAULT;
        }

        for (const auto& channel : input.GetChannels()) {
            if (channel.GetCheckpointingMode() != NDqProto::CHECKPOINTING_MODE_DISABLED) {
                return NDqProto::CHECKPOINTING_MODE_DEFAULT;
            }
        }
    }

    return NDqProto::CHECKPOINTING_MODE_DISABLED;
}

} // anonymous namespace

//// TPendingCheckpointBase

TDqComputeActorCheckpoints::TPendingCheckpointBase::TPendingCheckpointBase(const TDqTaskSettings& task)
    : SinksCount(GetSinksCount(task))
{}

TDqComputeActorCheckpoints::TPendingCheckpointBase& TDqComputeActorCheckpoints::TPendingCheckpointBase::operator=(const NDqProto::TCheckpoint& checkpoint) {
    Y_ABORT_UNLESS(!Checkpoint);
    Checkpoint = checkpoint;
    CheckpointStartTime = TActivationContext::Now();
    return *this;
}

TDqComputeActorCheckpoints::TPendingCheckpointBase::operator bool() const {
    return Checkpoint.Defined();
}

bool TDqComputeActorCheckpoints::TPendingCheckpointBase::IsSlowCheckpoint(TString& diagnostics) const {
    if (!CheckpointStartTime) {
        return false;
    }

    const auto duration = TActivationContext::Now() - CheckpointStartTime;
    if (duration < SLOW_CHECKPOINT_DURATION) {
        return false;
    }

    TStringBuilder checkpointDiagnostic;

    if (Checkpoint) {
        checkpointDiagnostic << "[Checkpoint " << MakeStringForLog(*Checkpoint) << "] ";
    }

    checkpointDiagnostic << "Slow checkpoint. Duration: " << duration.Seconds() << 's';

    if (const auto& info = GetDiagnostics()) {
        checkpointDiagnostic << " " << info;
    }

    diagnostics = checkpointDiagnostic;
    return true;
}

void TDqComputeActorCheckpoints::TPendingCheckpointBase::Clear() {
    Checkpoint = Nothing();
    ProcessedSinksCount = 0;
    CheckpointStartTime = TInstant::Zero();
}

bool TDqComputeActorCheckpoints::TPendingCheckpointBase::IsReady() const {
    Y_ABORT_UNLESS(Checkpoint);
    return ProcessedSinksCount == SinksCount;
}

TString TDqComputeActorCheckpoints::TPendingCheckpointBase::GetDiagnostics() const {
    if (!SinksCount || !Checkpoint) {
        return "";
    }

    return TStringBuilder() << "Sinks: " << ProcessedSinksCount << '/' << SinksCount;
}

size_t TDqComputeActorCheckpoints::TPendingCheckpointBase::GetSinksCount(const TDqTaskSettings& task) {
    size_t sinksCount = 0;
    for (size_t outputIndex = 0, outputsCount = task.OutputsSize(); outputIndex < outputsCount; ++outputIndex) {
        if (task.GetOutputs(outputIndex).HasSink()) {
            ++sinksCount;
        }
    }

    return sinksCount;
}

//// TPendingStateSavingCheckpoint

void TDqComputeActorCheckpoints::TPendingStateSavingCheckpoint::Clear() {
    TBase::Clear();
    SavedComputeActorState = false;
    SavingToDatabase = false;
    ComputeActorState.Clear();
}

bool TDqComputeActorCheckpoints::TPendingStateSavingCheckpoint::IsReady() const {
    return SavedComputeActorState && TBase::IsReady();
}

TString TDqComputeActorCheckpoints::TPendingStateSavingCheckpoint::GetDiagnostics() const {
    TStringBuilder result;

    if (Checkpoint) {
        result << "CA: " << SavedComputeActorState;

        if (const auto& diagnostics = TBase::GetDiagnostics()) {
            result << " " << diagnostics;
        }

        result << " ";
    }

    return result << "SavingToDatabase: " << SavingToDatabase;
}

//// TPendingCommitCheckpoint

void TDqComputeActorCheckpoints::TPendingCommitCheckpoint::Clear() {
    TBase::Clear();
    Cookie = 0;
    CommittedOutputs.clear();
}

//// TDqComputeActorCheckpoints

TDqComputeActorCheckpoints::TDqComputeActorCheckpoints(const NActors::TActorId& owner, const TTxId& txId, TDqTaskSettings task, ICallbacks* computeActor, TIntrusivePtr<TCheckpointContext> checkpointContext)
    : TActor(&TDqComputeActorCheckpoints::StateFunc)
    , Owner(owner)
    , TxId(txId)
    , Task(std::move(task))
    , IngressTask(IsIngress(Task))
    , CheckpointStorage(MakeCheckpointStorageID())
    , ComputeActor(computeActor)
    , PendingSaveStateCheckpoint(Task)
    , PendingCommitCheckpoint(Task)
    , CheckpointContext(std::move(checkpointContext))
{
    Y_ABORT_UNLESS(CheckpointContext);
}

void TDqComputeActorCheckpoints::Init(NActors::TActorId computeActorId, NActors::TActorId checkpointsId) {
    EventsQueue.Init(TxId, computeActorId, checkpointsId);
}

STRICT_STFUNC_EXC(TDqComputeActorCheckpoints::StateFunc,
    hFunc(TEvDqCompute::TEvNewCheckpointCoordinator, Handle);
    hFunc(TEvDqCompute::TEvInjectCheckpoint, Handle);
    hFunc(TEvDqCompute::TEvSaveTaskStateResult, Handle);
    hFunc(TEvDqCompute::TEvCommitState, Handle);
    hFunc(TEvDqCompute::TEvRestoreFromCheckpoint, Handle);
    hFunc(TEvDqCompute::TEvGetTaskStateResult, Handle);
    hFunc(TEvDqCompute::TEvRun, Handle);
    hFunc(NActors::TEvInterconnect::TEvNodeDisconnected, Handle);
    hFunc(NActors::TEvInterconnect::TEvNodeConnected, Handle);
    hFunc(NActors::TEvents::TEvUndelivered, Handle);
    hFunc(TEvRetryQueuePrivate::TEvRetry, Handle);
    hFunc(TEvents::TEvWakeup, Handle);
    cFunc(TEvents::TEvPoisonPill::EventType, PassAway);,
    ExceptionFunc(std::exception, HandleException)
)

void TDqComputeActorCheckpoints::HandleException(const std::exception& err) {
    NYql::TIssues issues;
    issues.AddIssue(err.what());
    Send(Owner, NYql::NDq::TEvDq::TEvAbortExecution::InternalError("Internal error in checkpointing", issues));
}

namespace {

// Get generation for protobuf event.
template <class E>
auto GetGeneration(const E& ev) -> decltype(ev->Get()->Record.GetGeneration()) {
    return ev->Get()->Record.GetGeneration();
}

// Get generation for local event.
template <class E>
auto GetGeneration(const E& ev) -> decltype(ev->Get()->Generation) {
    return ev->Get()->Generation;
}

ui64 GetGeneration(const TEvDqCompute::TEvSaveTaskStateResult::TPtr& ev) {
    return ev->Get()->Record.GetCheckpoint().GetGeneration();
}

} // anonymous namespace

template <class E>
bool TDqComputeActorCheckpoints::ShouldIgnoreOldCoordinator(const E& ev, bool verifyOnGenerationFromFuture) {
    const ui64 generation = GetGeneration(ev);
    Y_ABORT_UNLESS(!verifyOnGenerationFromFuture || !CheckpointCoordinator || generation <= CheckpointCoordinator->Generation,
        "Got incorrect checkpoint coordinator generation: %lu > %lu", generation, CheckpointCoordinator->Generation);
    if (CheckpointCoordinator && generation < CheckpointCoordinator->Generation) {
        YDB_LOG_WARN("Ignoring event from previous <",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"#_ev->Get()->ToStringHeader", ev->Get()->ToStringHeader()},
            {"coordinator", generation},
            {"#_CheckpointCoordinator->Generation", CheckpointCoordinator->Generation});
        return true;
    }
    return false;
}

void TDqComputeActorCheckpoints::Handle(TEvDqCompute::TEvNewCheckpointCoordinator::TPtr& ev) {
    if (ShouldIgnoreOldCoordinator(ev, /* verifyOnGenerationFromFuture */ false)) {
        return;
    }
    const ui64 newGeneration = ev->Get()->Record.GetGeneration();
    YDB_LOG_DEBUG("Got TEvNewCheckpointCoordinator event: generation",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"newGeneration", newGeneration},
        {"actorId", ev->Sender});

    if (CheckpointCoordinator && CheckpointCoordinator->Generation == newGeneration) { // The same message. It was retry from coordinator.
        Y_ABORT_UNLESS(CheckpointCoordinator->ActorId == ev->Sender, "there shouldn't be two different checkpoint coordinators with the same generation");
        Y_ABORT_UNLESS(GraphId == ev->Get()->Record.GetGraphId());
        return;
    }

    if (CheckpointCoordinator) {
        YDB_LOG_TRACE("Replace stale checkpoint coordinator (generation with a new one",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"#_CheckpointCoordinator->Generation", CheckpointCoordinator->Generation});
    } else {
        YDB_LOG_TRACE("Assign checkpoint coordinator (generation",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"newGeneration", newGeneration});
    }

    CheckpointCoordinator = TCheckpointCoordinatorId(ev->Sender, newGeneration);
    GraphId = ev->Get()->Record.GetGraphId();

    EventsQueue.OnNewRecipientId(ev->Sender);
    Y_ABORT_UNLESS(EventsQueue.OnEventReceived(ev->Get()));
    EventsQueue.Send(new TEvDqCompute::TEvNewCheckpointCoordinatorAck());

    if (PendingCommitCheckpoint) {
        YDB_LOG_WARN("[Checkpoint Drop pending commit checkpoint since coordinator is stale",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"#_MakeStringForLog(*PendingCommitCheckpoint.Checkpoint)", MakeStringForLog(*PendingCommitCheckpoint.Checkpoint)});
    }

    const bool resumeInputs = PendingSaveStateCheckpoint;
    if (resumeInputs) {
        YDB_LOG_WARN("[Checkpoint Drop pending save state checkpoint since coordinator is stale",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"#_MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)", MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)});
    }

    PendingCommitCheckpoint.Clear();
    PendingSaveStateCheckpoint.Clear();
    CheckpointContext->PendingSaveCheckpoint.Clear();
    CheckpointContext->LastCommittedCheckpoint.Clear();

    if (resumeInputs) {
        ComputeActor->ResumeInputsByCheckpoint();
    }
}

void TDqComputeActorCheckpoints::Handle(TEvDqCompute::TEvInjectCheckpoint::TPtr& ev) {
    if (ShouldIgnoreOldCoordinator(ev)) {
        return;
    }

    if (!EventsQueue.OnEventReceived(ev)) {
        return;
    }

    YQL_ENSURE(IngressTask, "Shouldn't inject barriers into non-ingress tasks");
    YQL_ENSURE(!PendingSaveStateCheckpoint);

    StartCheckpoint(ev->Get()->Record.GetCheckpoint());
    YDB_LOG_DEBUG("[Checkpoint TEvInjectCheckpoint",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"#_MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)", MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)});
    ComputeActor->ResumeExecution(EResumeSource::CheckpointInject);
}

void TDqComputeActorCheckpoints::Handle(TEvDqCompute::TEvSaveTaskStateResult::TPtr& ev) {
    if (ShouldIgnoreOldCoordinator(ev)) {
        return;
    }

    PendingSaveStateCheckpoint.SavingToDatabase = false;
    PendingSaveStateCheckpoint.CheckpointStartTime = TInstant::Zero();
    EventsQueue.Send(ev->Release().Release(), ev->Cookie);
}

void TDqComputeActorCheckpoints::Handle(TEvDqCompute::TEvRestoreFromCheckpoint::TPtr& ev) {
    if (ShouldIgnoreOldCoordinator(ev)) {
        return;
    }

    if (!EventsQueue.OnEventReceived(ev)) {
        return;
    }

    ComputeActor->Stop();
    CheckpointContext->LastCommittedCheckpoint.Clear();
    StateLoadPlan = ev->Get()->Record.GetStateLoadPlan();
    const auto& checkpoint = ev->Get()->Record.GetCheckpoint();
    YDB_LOG_DEBUG("[Checkpoint TEvRestoreFromCheckpoint, StateLoadPlan",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"#_MakeStringForLog(checkpoint)", MakeStringForLog(checkpoint)},
        {"stateLoadPlan", StateLoadPlan});
    switch (StateLoadPlan.GetStateType()) {
        case NDqProto::NDqStateLoadPlan::STATE_TYPE_EMPTY: {
            EventsQueue.Send(MakeHolder<TEvDqCompute::TEvRestoreFromCheckpointResult>(checkpoint, Task.GetId(), NDqProto::TEvRestoreFromCheckpointResult::OK, NYql::TIssues{}), ev->Cookie);
            break;
        }
        case NDqProto::NDqStateLoadPlan::STATE_TYPE_OWN: {
            Send(
                CheckpointStorage,
                new TEvDqCompute::TEvGetTaskState(
                    GraphId,
                    {Task.GetId()},
                    ev->Get()->Record.GetCheckpoint(),
                    CheckpointCoordinator->Generation), 0, ev->Cookie);
            break;
        }
        case NDqProto::NDqStateLoadPlan::STATE_TYPE_FOREIGN: {
            const auto& taskIds = TaskIdsFromLoadPlan(StateLoadPlan);
            if (taskIds.empty()) {
                RestoringTaskRunnerForCheckpoint = checkpoint;
                RestoringTaskRunnerForEvent = ev->Cookie;
                ComputeActor->LoadState(CombineForeignState(StateLoadPlan, {}, taskIds), checkpoint);
                break;
            }

            Send(
                CheckpointStorage,
                new TEvDqCompute::TEvGetTaskState(
                    GraphId,
                    taskIds,
                    ev->Get()->Record.GetCheckpoint(),
                    CheckpointCoordinator->Generation), 0, ev->Cookie);
            break;
        }
        default: {
            auto message = TStringBuilder() << "Unsupported state type: "
                  << NDqProto::NDqStateLoadPlan::EStateType_Name(StateLoadPlan.GetStateType()) << " (" << static_cast<int>(StateLoadPlan.GetStateType()) << ")";
            YDB_LOG_ERROR("[Checkpoint",
                {"graphId", GraphId},
                {"task", Task.GetId()},
                {"#_MakeStringForLog(checkpoint)", MakeStringForLog(checkpoint)},
                {"message", message});
            NYql::TIssues issues;
            issues.AddIssue(message);
            EventsQueue.Send(MakeHolder<TEvDqCompute::TEvRestoreFromCheckpointResult>(checkpoint, Task.GetId(), NDqProto::TEvRestoreFromCheckpointResult::INTERNAL_ERROR, issues), ev->Cookie);
            break;
        }
    }
}

void TDqComputeActorCheckpoints::Handle(TEvDqCompute::TEvGetTaskStateResult::TPtr& ev) {
    if (ShouldIgnoreOldCoordinator(ev)) {
        return;
    }

    const auto& checkpoint = ev->Get()->Checkpoint;
    std::vector<ui64> taskIds;
    size_t taskIdsSize = 1;
    if (StateLoadPlan.GetStateType() == NDqProto::NDqStateLoadPlan::STATE_TYPE_FOREIGN) {
        taskIds = TaskIdsFromLoadPlan(StateLoadPlan);
        taskIdsSize = taskIds.size();
    }

    if (!ev->Get()->Issues.Empty()) {
        YDB_LOG_ERROR("[Checkpoint TEvGetTaskStateResult",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"#_MakeStringForLog(checkpoint)", MakeStringForLog(checkpoint)},
            {"error", ev->Get()->Issues.ToOneLineString()});
        EventsQueue.Send(MakeHolder<TEvDqCompute::TEvRestoreFromCheckpointResult>(checkpoint, Task.GetId(), NDqProto::TEvRestoreFromCheckpointResult::STORAGE_ERROR, ev->Get()->Issues), ev->Cookie);
        return;
    }

    if (ev->Get()->States.size() != taskIdsSize) {
        auto message = TStringBuilder() << "TEvGetTaskStateResult unexpected states count: " << ev->Get()->States.size() << ", expected: " << taskIdsSize;
        YDB_LOG_ERROR("[Checkpoint",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"#_MakeStringForLog(checkpoint)", MakeStringForLog(checkpoint)},
            {"message", message});
        NYql::TIssues issues;
        issues.AddIssue(message);
        EventsQueue.Send(MakeHolder<TEvDqCompute::TEvRestoreFromCheckpointResult>(checkpoint, Task.GetId(), NDqProto::TEvRestoreFromCheckpointResult::STORAGE_ERROR, issues), ev->Cookie);
        return;
    }

    YDB_LOG_DEBUG("[Checkpoint TEvGetTaskStateResult: restoring state",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"#_MakeStringForLog(checkpoint)", MakeStringForLog(checkpoint)});
    RestoringTaskRunnerForCheckpoint = checkpoint;
    RestoringTaskRunnerForEvent = ev->Cookie;
    if (StateLoadPlan.GetStateType() == NDqProto::NDqStateLoadPlan::STATE_TYPE_OWN) {
        ComputeActor->LoadState(std::move(ev->Get()->States[0]), checkpoint);
    } else if (StateLoadPlan.GetStateType() == NDqProto::NDqStateLoadPlan::STATE_TYPE_FOREIGN) {
        TComputeActorState state = CombineForeignState(StateLoadPlan, ev->Get()->States, taskIds);
        ComputeActor->LoadState(std::move(state), checkpoint);
    } else {
        Y_ABORT("Unprocessed state type %s (%d)",
            NDqProto::NDqStateLoadPlan::EStateType_Name(StateLoadPlan.GetStateType()).c_str(),
            static_cast<int>(StateLoadPlan.GetStateType()));
    }
}

void TDqComputeActorCheckpoints::AfterStateLoading(const TMaybe<TString>& error) {
    NDqProto::NDqStateLoadPlan::TTaskPlan{}.Swap(&StateLoadPlan);

    auto& checkpoint = RestoringTaskRunnerForCheckpoint;
    if (error.Defined()) {
        auto message = TStringBuilder() << "Failed to load state: " << error << ", ABORTED";
        YDB_LOG_ERROR("[Checkpoint",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"#_MakeStringForLog(checkpoint)", MakeStringForLog(checkpoint)},
            {"message", message});
        NYql::TIssues issues;
        issues.AddIssue(message);
        EventsQueue.Send(MakeHolder<TEvDqCompute::TEvRestoreFromCheckpointResult>(checkpoint, Task.GetId(), NDqProto::TEvRestoreFromCheckpointResult::INTERNAL_ERROR, issues), RestoringTaskRunnerForEvent);
        return;
    }
    EventsQueue.Send(MakeHolder<TEvDqCompute::TEvRestoreFromCheckpointResult>(checkpoint, Task.GetId(), NDqProto::TEvRestoreFromCheckpointResult::OK, NYql::TIssues{}), RestoringTaskRunnerForEvent);
    YDB_LOG_DEBUG("[Checkpoint Checkpoint state restored",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"#_MakeStringForLog(checkpoint)", MakeStringForLog(checkpoint)});
}

void TDqComputeActorCheckpoints::Handle(TEvDqCompute::TEvRun::TPtr& ev) {
    EventsQueue.OnEventReceived(ev);
}

void TDqComputeActorCheckpoints::Handle(TEvDqCompute::TEvCommitState::TPtr& ev) {
    if (ShouldIgnoreOldCoordinator(ev)) {
        return;
    }

    if (!EventsQueue.OnEventReceived(ev)) {
        return;
    }

    YQL_ENSURE(!PendingCommitCheckpoint); // Parallel checkpoints is not supported now
    PendingCommitCheckpoint = ev->Get()->Record.GetCheckpoint();
    PendingCommitCheckpoint.Cookie = ev->Cookie;
    StartSlowCheckpointsMonitoring();
    YDB_LOG_DEBUG("[Checkpoint TEvCommitState",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"#_MakeStringForLog(*PendingCommitCheckpoint.Checkpoint)", MakeStringForLog(*PendingCommitCheckpoint.Checkpoint)});

    ComputeActor->CommitState(*PendingCommitCheckpoint.Checkpoint);

    if (PendingCommitCheckpoint) {
        TryToFinishPendingCommitCheckpoint();
    }
}

void TDqComputeActorCheckpoints::Handle(NActors::TEvents::TEvPoison::TPtr&) {
    YDB_LOG_INFO("Pass Away",
        {"graphId", GraphId},
        {"task", Task.GetId()});
    PassAway();
}

void TDqComputeActorCheckpoints::Handle(NActors::TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
    YDB_LOG_DEBUG("Handle disconnected node",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"#_ev->Get()->NodeId", ev->Get()->NodeId});
    EventsQueue.HandleNodeDisconnected(ev->Get()->NodeId);
}

void TDqComputeActorCheckpoints::Handle(NActors::TEvInterconnect::TEvNodeConnected::TPtr& ev) {
    YDB_LOG_DEBUG("Handle connected node",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"#_ev->Get()->NodeId", ev->Get()->NodeId});
    EventsQueue.HandleNodeConnected(ev->Get()->NodeId);
}

void TDqComputeActorCheckpoints::Handle(NActors::TEvents::TEvUndelivered::TPtr& ev) {
    YDB_LOG_DEBUG("Handle undelivered",
        {"graphId", GraphId},
        {"task", Task.GetId()});
    if (EventsQueue.HandleUndelivered(ev) != NYql::NDq::TRetryEventsQueue::ESessionState::WrongSession) {
        YDB_LOG_ERROR("",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"TEvUndelivered", ev->Get()->SourceType});
    }
}

void TDqComputeActorCheckpoints::Handle(TEvRetryQueuePrivate::TEvRetry::TPtr& ev) {
    Y_UNUSED(ev);
    EventsQueue.Retry();
}

void TDqComputeActorCheckpoints::Handle(NActors::TEvents::TEvWakeup::TPtr&) {
    const auto buildDiagnostics = [task = &Task, ca = ComputeActor, id = SelfId()](const TPendingCheckpointBase& checkpoint, const TString& type) -> TString {
        TString diagnostics;
        if (!checkpoint.IsSlowCheckpoint(diagnostics)) {
            return "";
        }

        return TStringBuilder()
            << " Stage: " << task->GetStageId()
            << ". Self id: " << id
            << ". Channels version: " << task->GetDqChannelVersion()
            << ". Pending checkpoint type: " << type
            << ". " << diagnostics
            << ". Compute actor state diagnostics. " << ca->GetTaskDebugState();
    };

    if (const auto& diagnostics = buildDiagnostics(PendingSaveStateCheckpoint, "PendingSaveStateCheckpoint")) {
        YDB_LOG_WARN("",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"diagnostics", diagnostics});
    }

    if (const auto& diagnostics = buildDiagnostics(PendingCommitCheckpoint, "PendingCommitCheckpoint")) {
        YDB_LOG_WARN("",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"diagnostics", diagnostics});
    }

    Schedule(SLOW_CHECKPOINT_DURATION, new NActors::TEvents::TEvWakeup());
}

bool TDqComputeActorCheckpoints::HasPendingCheckpoint() const {
    return PendingSaveStateCheckpoint;
}

bool TDqComputeActorCheckpoints::ComputeActorStateSaved() const {
    return PendingSaveStateCheckpoint && PendingSaveStateCheckpoint.SavedComputeActorState;
}

NDqProto::TCheckpoint TDqComputeActorCheckpoints::GetPendingCheckpoint() const {
    Y_ABORT_UNLESS(PendingSaveStateCheckpoint);
    return *PendingSaveStateCheckpoint.Checkpoint;
}

TIntrusiveConstPtr<TCheckpointContext> TDqComputeActorCheckpoints::GetCheckpointContext() const {
    return CheckpointContext;
}

void TDqComputeActorCheckpoints::DoCheckpoint() {
    Y_ABORT_UNLESS(CheckpointCoordinator);
    Y_ABORT_UNLESS(PendingSaveStateCheckpoint);

    YDB_LOG_DEBUG("[Checkpoint Performing task checkpoint",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"#_MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)", MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)});
    if (SaveState()) {
        YDB_LOG_INFO("[Checkpoint Injecting checkpoint barrier to outputs",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"#_MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)", MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)});
        ComputeActor->InjectBarrierToOutputs(*PendingSaveStateCheckpoint.Checkpoint);
        ComputeActor->ResumeInputsByCheckpoint();
        TryToSavePendingCheckpoint();
    }
}

[[nodiscard]]
bool TDqComputeActorCheckpoints::SaveState() {
    Y_ABORT_UNLESS(PendingSaveStateCheckpoint);

    try {
        Y_ABORT_UNLESS(!PendingSaveStateCheckpoint.SavedComputeActorState);
        PendingSaveStateCheckpoint.SavedComputeActorState = true;
        ComputeActor->SaveState(*PendingSaveStateCheckpoint.Checkpoint, PendingSaveStateCheckpoint.ComputeActorState);
    } catch (const std::exception& e) {
        YDB_LOG_ERROR("[Checkpoint Failed to save",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"#_MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)", MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)},
            {"state", e.what()});

        auto resultEv = MakeHolder<TEvDqCompute::TEvSaveTaskStateResult>();
        *resultEv->Record.MutableCheckpoint() = *PendingSaveStateCheckpoint.Checkpoint;
        resultEv->Record.SetTaskId(Task.GetId());
        resultEv->Record.SetStatus(NDqProto::TEvSaveTaskStateResult::INTERNAL_ERROR);
        EventsQueue.Send(std::move(resultEv));
        PendingSaveStateCheckpoint.Clear();
        CheckpointContext->PendingSaveCheckpoint.Clear();

        return false;
    }

    YDB_LOG_TRACE("[Checkpoint CA state saved",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"#_MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)", MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)});
    return true;
}

void TDqComputeActorCheckpoints::RegisterCheckpoint(const NDqProto::TCheckpoint& checkpoint, ui64 channelId) {
    if (!PendingSaveStateCheckpoint) {
        StartCheckpoint(checkpoint);
    } else {
        YQL_ENSURE(PendingSaveStateCheckpoint.Checkpoint->GetGeneration() == checkpoint.GetGeneration());
        YQL_ENSURE(PendingSaveStateCheckpoint.Checkpoint->GetId() == checkpoint.GetId());
    }
    YDB_LOG_TRACE("[Checkpoint Got checkpoint barrier from channel",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"#_MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)", MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)},
        {"channelId", channelId});
    ComputeActor->ResumeExecution(EResumeSource::CheckpointRegister);
}

void TDqComputeActorCheckpoints::StartCheckpoint(const NDqProto::TCheckpoint& checkpoint) {
    PendingSaveStateCheckpoint = checkpoint;
    CheckpointContext->PendingSaveCheckpoint = checkpoint;
    PendingSaveStateCheckpoint.SavingToDatabase = false;
    StartSlowCheckpointsMonitoring();
}

void TDqComputeActorCheckpoints::StartSlowCheckpointsMonitoring() {
    if (!SlowCheckpointsMonitoringStarted) {
        SlowCheckpointsMonitoringStarted = true;
        Schedule(SLOW_CHECKPOINT_DURATION, new NActors::TEvents::TEvWakeup());
    }
}

void TDqComputeActorCheckpoints::OnSinkStateSaved(TSinkState&& state, ui64 outputIndex, const NDqProto::TCheckpoint& checkpoint) {
    Y_ABORT_UNLESS(CheckpointCoordinator);
    Y_ABORT_UNLESS(checkpoint.GetGeneration() <= CheckpointCoordinator->Generation);
    if (checkpoint.GetGeneration() < CheckpointCoordinator->Generation) {
        YDB_LOG_WARN("Ignoring sink[ state saved event from previous <",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"outputIndex", outputIndex},
            {"coordinator", checkpoint.GetGeneration()},
            {"#_CheckpointCoordinator->Generation", CheckpointCoordinator->Generation});
        return;
    }

    Y_ABORT_UNLESS(PendingSaveStateCheckpoint);
    Y_ABORT_UNLESS(PendingSaveStateCheckpoint.Checkpoint->GetId() == checkpoint.GetId(),
        "Expected pending checkpoint id %lu, but got %lu", PendingSaveStateCheckpoint.Checkpoint->GetId(), checkpoint.GetId());

    for (const TSinkState& sinkState : PendingSaveStateCheckpoint.ComputeActorState.Sinks) {
        Y_ABORT_UNLESS(sinkState.OutputIndex != outputIndex, "Double save sink[%lu] state", outputIndex);
    }

    state.OutputIndex = outputIndex; // Set index explicitly to avoid errors
    PendingSaveStateCheckpoint.ComputeActorState.Sinks.emplace_back(std::move(state));
    ++PendingSaveStateCheckpoint.ProcessedSinksCount;
    YDB_LOG_TRACE("[Checkpoint Sink[ state saved",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"#_MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)", MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)},
        {"outputIndex", outputIndex});

    TryToSavePendingCheckpoint();
}

void TDqComputeActorCheckpoints::OnSinkStateCommitted(ui64 outputIndex, const NDqProto::TCheckpoint& checkpoint) {
    Y_ABORT_UNLESS(CheckpointCoordinator);
    Y_ABORT_UNLESS(checkpoint.GetGeneration() <= CheckpointCoordinator->Generation); // It is ok to recommit state for previous checkpoints during restore

    if (!PendingCommitCheckpoint || checkpoint.GetGeneration() < PendingCommitCheckpoint.Checkpoint->GetGeneration()) {
        // Stale sink commit from previous coordinator
        Y_ABORT_UNLESS(checkpoint.GetGeneration() < CheckpointCoordinator->Generation);
        auto addLogParams = YDB_LOG_CREATE_MESSAGE({"pendingCommitCheckpoint", static_cast<bool>(PendingCommitCheckpoint)});
        if (PendingCommitCheckpoint) {
            YDB_LOG_UPDATE_MESSAGE(addLogParams, {"pendingCommitCheckpointGeneration", PendingCommitCheckpoint.Checkpoint->GetGeneration()});
        }
        YDB_LOG_WARN("Ignoring sink commit state event from previous < because pending checkpoint already has generation",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"outputIndex", outputIndex},
            {"coordinator", checkpoint.GetGeneration()},
            {"#_CheckpointCoordinator->Generation", CheckpointCoordinator->Generation},
            addLogParams);
        return;
    }

    Y_ABORT_UNLESS(PendingCommitCheckpoint.Checkpoint->GetId() == checkpoint.GetId(),
        "Expected pending commit checkpoint id %lu, but got %lu", PendingCommitCheckpoint.Checkpoint->GetId(), checkpoint.GetId());

    const auto [_, inserted] = PendingCommitCheckpoint.CommittedOutputs.emplace(outputIndex);
    Y_ABORT_UNLESS(inserted, "Double commit sink[%lu] state", outputIndex);

    ++PendingCommitCheckpoint.ProcessedSinksCount;
    YDB_LOG_TRACE("[Checkpoint Sink[ state committed",
        {"graphId", GraphId},
        {"task", Task.GetId()},
        {"#_MakeStringForLog(*PendingCommitCheckpoint.Checkpoint)", MakeStringForLog(*PendingCommitCheckpoint.Checkpoint)},
        {"outputIndex", outputIndex});

    TryToFinishPendingCommitCheckpoint();
}

void TDqComputeActorCheckpoints::OnTransformStateSaved(TSinkState&& state, ui64 outputIndex, const NDqProto::TCheckpoint& checkpoint) {
    Y_UNUSED(state, outputIndex, checkpoint); // Note that we can have both sink and transform on one output index
    Y_ABORT("Transform states are unimplemented");
}

void TDqComputeActorCheckpoints::OnTransformStateCommitted(ui64 outputIndex, const NDqProto::TCheckpoint& checkpoint) {
    Y_UNUSED(outputIndex, checkpoint);
    Y_ABORT("Transform states are unimplemented");
}

void TDqComputeActorCheckpoints::TryToSavePendingCheckpoint() {
    Y_ABORT_UNLESS(PendingSaveStateCheckpoint);
    if (PendingSaveStateCheckpoint.IsReady()) {
        auto saveTaskStateRequest = MakeHolder<TEvDqCompute::TEvSaveTaskState>(GraphId, Task.GetId(), *PendingSaveStateCheckpoint.Checkpoint);
        saveTaskStateRequest->State = std::move(PendingSaveStateCheckpoint.ComputeActorState);
        Send(CheckpointStorage, std::move(saveTaskStateRequest));

        YDB_LOG_DEBUG("[Checkpoint Task checkpoint is done. Send to storage",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"#_MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)", MakeStringForLog(*PendingSaveStateCheckpoint.Checkpoint)});
        const auto startTime = PendingSaveStateCheckpoint.CheckpointStartTime;
        PendingSaveStateCheckpoint.Clear();
        CheckpointContext->PendingSaveCheckpoint.Clear();
        PendingSaveStateCheckpoint.CheckpointStartTime = startTime;
        PendingSaveStateCheckpoint.SavingToDatabase = true;
    }
}

void TDqComputeActorCheckpoints::TryToFinishPendingCommitCheckpoint() {
    Y_ABORT_UNLESS(PendingCommitCheckpoint);
    if (PendingCommitCheckpoint.IsReady()) {
        const auto& checkpoint = *PendingCommitCheckpoint.Checkpoint;
        const auto& lastCommitted = CheckpointContext->LastCommittedCheckpoint;
        const bool advanced = !lastCommitted || std::pair(checkpoint.GetGeneration(), checkpoint.GetId()) > std::pair(lastCommitted->GetGeneration(), lastCommitted->GetId());
        if (advanced) {
            CheckpointContext->LastCommittedCheckpoint = checkpoint;
        }

        EventsQueue.Send(new TEvDqCompute::TEvStateCommitted(checkpoint.GetId(), checkpoint.GetGeneration(), Task.GetId()), PendingCommitCheckpoint.Cookie);

        YDB_LOG_DEBUG("[Checkpoint Task checkpoint commit done",
            {"graphId", GraphId},
            {"task", Task.GetId()},
            {"#_MakeStringForLog(*PendingCommitCheckpoint.Checkpoint)", MakeStringForLog(*PendingCommitCheckpoint.Checkpoint)});
        PendingCommitCheckpoint.Clear();

        if (advanced) {
            ComputeActor->ResumeExecution(EResumeSource::CheckpointCommit);
        }
    }
}

void TDqComputeActorCheckpoints::PassAway() {
    EventsQueue.Unsubscribe();
    NActors::TActor<TDqComputeActorCheckpoints>::PassAway();
}

bool IsInfiniteSourceType(const TString& sourceType) {
    return sourceType == PqSource;
}

NDqProto::ECheckpointingMode GetTaskCheckpointingMode(const NDqProto::TDqTask& task) {
    return GetInputsCheckpointingMode(task.GetInputs());
}

NDqProto::ECheckpointingMode GetTaskCheckpointingMode(const TDqTaskSettings& task) {
    return GetInputsCheckpointingMode(task.GetInputs());
}

bool IsIngress(const TDqTaskSettings& task) {
    // No inputs at all or there is no input channels with checkpoints.
    // We don't want to inject checkpoint into tasks that has checkpointed input channels,
    // otherwise task can be checkpointed twice;
    // once checkpoint will arrive from channels, it will pause reading from sources too.

    const auto& inputs = task.GetInputs();
    if (inputs.empty()) {
        return true;
    }

    bool hasSource = false;
    for (const auto& input : inputs) {
        if (input.HasSource()) {
            hasSource = true;
            continue;
        }

        for (const auto& channel : input.GetChannels()) {
            if (channel.GetCheckpointingMode() != NDqProto::CHECKPOINTING_MODE_DISABLED) {
                return false;
            }
        }
    }

    return hasSource;
}

bool IsEgress(const TDqTaskSettings& task) {
    const auto& outputs = task.GetOutputs();
    if (outputs.empty()) {
        return true;
    }

    for (const auto& output : outputs) {
        if (output.HasSink()) {
            return true;
        }
    }

    return false;
}

bool HasState(const TDqTaskSettings& task) {
    Y_UNUSED(task);
    return true;
}

} // namespace NYql::NDq
