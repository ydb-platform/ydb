#pragma once

#include "dq_tasks_counters.h"
#include "dq_channel_service.h"

#include <ydb/library/yql/dq/common/dq_common.h>
#include <ydb/library/yql/dq/proto/dq_tasks.pb.h>
#include <ydb/library/yql/dq/runtime/dq_async_output.h>
#include <ydb/library/yql/dq/runtime/dq_compute.h>
#include <ydb/library/yql/dq/runtime/dq_input_channel.h>
#include <ydb/library/yql/dq/runtime/dq_input_producer.h>
#include <ydb/library/yql/dq/runtime/dq_output_channel.h>
#include <ydb/library/yql/dq/runtime/dq_output_consumer.h>
#include <ydb/library/yql/dq/runtime/dq_async_input.h>
#include <ydb/library/yql/dq/actors/spilling/counters/spilling_counters.h>
#include <ydb/library/yql/dq/runtime/streaming/dq_watermark_generator_tracker.h>

#include <yql/essentials/minikql/computation/mkql_computation_pattern_cache.h>
#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_node_visitor.h>
#include <yql/essentials/minikql/mkql_node.h>

#include <yql/essentials/public/udf/udf_value_builder.h>

#include <library/cpp/monlib/metrics/histogram_collector.h>

#include <util/generic/size_literals.h>
#include <util/system/types.h>

namespace NActors {
    class TActorSystem;
};

namespace NKikimr::NMiniKQL {
struct TWatermark;
} // namespace NKikimr::NMiniKQL

namespace NYql::NDq {

class TDqComputeActorWatermarks;

// TBD: Add Running status and return PendingInput iff no data was consumed from inputs
//      CA and KQP relies on PendingInput and require careful modifications
enum class ERunStatus : ui32 {
    Finished,
    PendingInput,
    PendingOutput
};

struct TMkqlStat {
    NKikimr::NMiniKQL::TStatKey Key;
    i64 Value = 0;
};

struct TDqTaskRunnerStats {
    // basic stats
    TDuration BuildCpuTime;
    TInstant CreateTs;
    TInstant StartTs;
    TInstant FinishTs;

    TDuration ComputeCpuTime;
    TDuration WaitStartTime;
    TDuration WaitInputTime;
    TDuration WaitOutputTime;

    TInstant CurrentWaitInputStartTime;
    TInstant CurrentWaitOutputStartTime;

    ui64 SpillingComputeWriteBytes;
    ui64 SpillingChannelWriteBytes;

    TDuration SpillingComputeReadTime;
    TDuration SpillingComputeWriteTime;
    TDuration SpillingChannelReadTime;
    TDuration SpillingChannelWriteTime;

    ui64 InputWaitCount;
    ui64 OutputWaitCount;
    ui64 TotalInputsConsumed;
    ui64 TotalOutputsProduced;

    std::deque<std::pair<TInstant, TString>> ComputationLogBuffer;

    // profile stats
    NMonitoring::IHistogramCollectorPtr ComputeCpuTimeByRun; // in millis

    THashMap<ui32, THashMap<ui64, IDqInputChannel::TPtr>> InputChannels;   // SrcStageId => {ChannelId => Channel}
    THashMap<ui64, IDqAsyncInputBuffer::TPtr> Sources;                     // InputIndex => Source
    THashMap<ui32, THashMap<ui64, IDqOutputChannel::TPtr>> OutputChannels; // DstStageId => {ChannelId => Channel}

    TVector<TMkqlStat> MkqlStats;
    TVector<TOperatorStat> OperatorStat;

    TDqTaskRunnerStats() = default;
    TDqTaskRunnerStats(TDqTaskRunnerStats&&) = default;
    TDqTaskRunnerStats& operator=(TDqTaskRunnerStats&&) = default;

    virtual ~TDqTaskRunnerStats() = default;
};

// Provides read access to TDqTaskRunnerStats
// May or may not own the underlying object
class TDqTaskRunnerStatsView {
public:
    TDqTaskRunnerStatsView() : IsDefined(false) {}

    TDqTaskRunnerStatsView(const TDqTaskRunnerStats* stats)   // used in TLocalTaskRunnerActor, cause it holds this stats, and does not modify it asynchronously from TDqAsyncComputeActor
        : StatsPtr(stats)
        , IsDefined(true) {
    }

    TDqTaskRunnerStatsView(const TDqTaskRunnerStats* stats, THashMap<ui32, const IDqAsyncOutputBuffer*>&& sinks,
        THashMap<ui32, const IDqAsyncInputBuffer*>&& inputTransforms, ui64 actorElapsedTicks)
        : StatsPtr(stats)
        , IsDefined(true)
        , Sinks(std::move(sinks))
        , InputTransforms(std::move(inputTransforms))
        , ActorElapsedTicks(actorElapsedTicks) {
    }

    const TDqTaskRunnerStats* Get() {
        if (!IsDefined) {
            return nullptr;
        }
        return StatsPtr;
    }

    operator bool() const {
        return IsDefined;
    }

    const IDqAsyncOutputBuffer* GetSink(ui32 sinkId) const {
        return Sinks.at(sinkId);
    }

    const IDqAsyncInputBuffer* GetInputTransform(ui32 inputTransformId) const {
        return InputTransforms.at(inputTransformId);
    }

    ui64 GetActorElapsedTicks() {
        return ActorElapsedTicks;
    }

private:
    const TDqTaskRunnerStats* StatsPtr;
    bool IsDefined;
    THashMap<ui32, const IDqAsyncOutputBuffer*> Sinks;
    THashMap<ui32, const IDqAsyncInputBuffer*> InputTransforms;
    ui64 ActorElapsedTicks = 0;
};

struct TDqTaskRunnerContext {
    const NKikimr::NMiniKQL::IFunctionRegistry* FuncRegistry = nullptr;
    IRandomProvider* RandomProvider = nullptr;
    ITimeProvider* TimeProvider = nullptr;
    TDqComputeContextBase* ComputeCtx = nullptr;
    NKikimr::NMiniKQL::TComputationNodeFactory ComputationFactory;
    NUdf::IApplyContext* ApplyCtx = nullptr;
    NKikimr::NMiniKQL::TCallableVisitFuncProvider FuncProvider;
    NKikimr::NMiniKQL::TTypeEnvironment* TypeEnv = nullptr;
    std::shared_ptr<NKikimr::NMiniKQL::TComputationPatternLRUCache> PatternCache;
    std::shared_ptr<IDqChannelService> ChannelService;
};

class IDqTaskRunnerExecutionContext {
public:
    virtual ~IDqTaskRunnerExecutionContext() = default;

    virtual IDqOutputConsumer::TPtr CreateOutputConsumer(const NDqProto::TTaskOutput& outputDesc,
        const NKikimr::NMiniKQL::TType* type, NUdf::IApplyContext* applyCtx,
        const NKikimr::NMiniKQL::TTypeEnvironment& typeEnv,
        const NKikimr::NMiniKQL::THolderFactory& holderFactory,
        TVector<IDqOutput::TPtr>&& outputs, NUdf::IPgBuilder* pgBuilder,
        NKikimr::NMiniKQL::EValuePackerVersion packerVersion) const = 0;

    virtual IDqChannelStorage::TPtr CreateChannelStorage(ui64 channelId, bool withSpilling) const = 0;
    virtual IDqChannelStorage::TPtr CreateChannelStorage(ui64 channelId, bool withSpilling, NActors::TActorSystem* actorSystem) const = 0;

    virtual TWakeUpCallback GetWakeupCallback() const = 0;
    virtual TErrorCallback GetErrorCallback() const = 0;
    virtual TIntrusivePtr<TSpillingTaskCounters> GetSpillingTaskCounters() const = 0;
    virtual TTxId GetTxId() const = 0;
};

class TDqTaskRunnerExecutionContextBase : public IDqTaskRunnerExecutionContext {
public:
    IDqOutputConsumer::TPtr CreateOutputConsumer(const NDqProto::TTaskOutput& outputDesc,
        const NKikimr::NMiniKQL::TType* type, NUdf::IApplyContext* applyCtx,
        const NKikimr::NMiniKQL::TTypeEnvironment& typeEnv,
        const NKikimr::NMiniKQL::THolderFactory& holderFactory,
        TVector<IDqOutput::TPtr>&& outputs, NUdf::IPgBuilder* pgBuilder,
        NKikimr::NMiniKQL::EValuePackerVersion packerVersion) const override;
};

class TDqTaskRunnerExecutionContextDefault : public TDqTaskRunnerExecutionContextBase {
public:
    IDqChannelStorage::TPtr CreateChannelStorage(ui64 /*channelId*/, bool /*withSpilling*/) const override {
        return {};
    };

    IDqChannelStorage::TPtr CreateChannelStorage(ui64 /*channelId*/, bool /*withSpilling*/, NActors::TActorSystem* /*actorSystem*/) const override {
        return {};
    };

    TWakeUpCallback GetWakeupCallback() const override {
        return {};
    }

    TErrorCallback GetErrorCallback() const override {
        return {};
    }

    TIntrusivePtr<TSpillingTaskCounters> GetSpillingTaskCounters() const override {
        return {};
    }

    TTxId GetTxId() const override {
        return {};
    }

};

struct TDqTaskRunnerSettings {
    NDqProto::EDqStatsMode StatsMode = NDqProto::DQ_STATS_MODE_NONE;
    bool TerminateOnError = false;
    bool UseCacheForLLVM = true;
    TString OptLLVM = "";
    THashMap<TString, TString> SecureParams;
    THashMap<TString, TString> TaskParams;
    TVector<TString> ReadRanges;
};

struct TDqTaskRunnerMemoryLimits {
    ui32 ChannelBufferSize = 0;
    ui32 OutputChunkMaxSize = 0;
    ui32 ChunkSizeLimit = 48_MB;
    TMaybe<ui8> ArrayBufferMinFillPercentage;
    TMaybe<size_t> BufferPageAllocSize;
    IMemoryQuotaManager::TPtr ChannelQuotaManager;
    bool EnableArrowQuotedAllocator = false;
};

NUdf::TUnboxedValue DqBuildInputValue(
    const NDqProto::TTaskInput& inputDesc,
    const NKikimr::NMiniKQL::TType* type,
    TVector<IDqInputChannel::TPtr>&& channels,
    const NKikimr::NMiniKQL::THolderFactory& holderFactory,
    NUdf::IPgBuilder* pgBuilder,
    NKikimr::NMiniKQL::TWatermark* watermark = nullptr,
    TDqComputeActorWatermarks* watermarksTracker = nullptr
);

IDqOutputConsumer::TPtr DqBuildOutputConsumer(const NDqProto::TTaskOutput& outputDesc, const NKikimr::NMiniKQL::TType* type,
    const NKikimr::NMiniKQL::TTypeEnvironment& typeEnv, const NKikimr::NMiniKQL::THolderFactory& holderFactory,
    TVector<IDqOutput::TPtr>&& channels, NUdf::IPgBuilder* pgBuilder,
    NKikimr::NMiniKQL::EValuePackerVersion packerVersion, TMaybe<ui8> minFillPercentage = {});

IDqOutputConsumer::TPtr DqBuildOutputConsumer(const NDqProto::TTaskOutput& outputDesc, const NKikimr::NMiniKQL::TType* type,
    const NKikimr::NMiniKQL::TTypeEnvironment& typeEnv, const NKikimr::NMiniKQL::THolderFactory& holderFactory,
    TVector<IDqOutput::TPtr>&& channels, NKikimr::NMiniKQL::EValuePackerVersion packerVersion,
    TMaybe<ui8> minFillPercentage = {});

using TDqTaskRunnerParameterProvider = std::function<
    bool(std::string_view name, NKikimr::NMiniKQL::TType* type, const NKikimr::NMiniKQL::TTypeEnvironment& typeEnv,
         const NKikimr::NMiniKQL::THolderFactory& holderFactory, NUdf::TUnboxedValue& value)
>;


/// TDqTaskSettings class that holds all the settings of the DqTask.
/// It accepts pointer and accepts ownership.
class TDqTaskSettings {
public:
    explicit TDqTaskSettings(NDqProto::TDqTask* task, TIntrusivePtr<NActors::TProtoArenaHolder> arena = nullptr,
        const NDqProto::TDqTask* sharedProgram = nullptr)
        : Task_(nullptr)
        , SharedProgram_(sharedProgram)
        , Arena(std::move(arena))
    {
        Y_ABORT_UNLESS(!SharedProgram_ || (Arena && SharedProgram_->GetArena() == Arena->Get()));
        if (!task->GetArena()) {
            HeapTask_ = std::make_unique<NDqProto::TDqTask>();
            HeapTask_->Swap(task);
            Task_ = HeapTask_.get();
            Y_ABORT_UNLESS(!Arena);
        } else {
            Task_ = task;
            Y_ABORT_UNLESS(Arena);
            Y_ABORT_UNLESS(task->GetArena() == Arena->Get());
        }
    }

    TDqTaskSettings(TDqTaskSettings&&) = default;

    TDqTaskSettings(const TDqTaskSettings& task) {
        if (Y_LIKELY(task.HeapTask_)) {
            HeapTask_ = std::make_unique<NDqProto::TDqTask>();
            HeapTask_->CopyFrom(*task.Task_);
            Task_ = HeapTask_.get();
            Y_ABORT_UNLESS(!task.Arena);
        } else {
            Task_ = task.GetTask();
            SharedProgram_ = task.SharedProgram_;
            Arena = task.GetArena();
        }
    }

    ui64 GetId() const {
        return Task_->GetId();
    }

    bool GetCreateSuspended() const {
        return Task_->GetCreateSuspended();
    }

    const NDqProto::TDqTask& GetSerializedTask() const {
        Y_ABORT_UNLESS(!ParamProvider, "GetSerialized isn't supported if external ParamProvider callback is specified!");
        Y_ABORT_UNLESS(!SharedProgram_, "A task with a shared program is not self-contained");
        return *Task_;
    }

    NDqProto::TDqTask* GetTask() const {
        Y_ABORT_UNLESS(Arena);
        return Task_;
    }


    const ::NYql::NDqProto::TTaskInput& GetInputs(size_t index) const {
        return Task_->GetInputs(index);
    }

    const ::NYql::NDqProto::TTaskOutput& GetOutputs(size_t index) const {
        return Task_->GetOutputs(index);
    }

    const ::google::protobuf::RepeatedPtrField<::NYql::NDqProto::TTaskInput>& GetInputs() const {
        return Task_->GetInputs();
    }

    size_t InputsSize() const {
        return Task_->InputsSize();
    }

    size_t OutputsSize() const {
        return Task_->OutputsSize();
    }

    void SetParamsProvider(TDqTaskRunnerParameterProvider&& provider) {
        ParamProvider = std::move(provider);
    }

    void GetParameterValue(std::string_view name, NKikimr::NMiniKQL::TType* type, const NKikimr::NMiniKQL::TTypeEnvironment& typeEnv,
        const NKikimr::NMiniKQL::THolderFactory& holderFactory, NUdf::TUnboxedValue& value) const
    {
        if (ParamProvider && ParamProvider(name, type, typeEnv, holderFactory, value)) {
#ifndef NDEBUG
            YQL_ENSURE(!GetParameters().contains(name), "param: " << name);
#endif
        } else {
            const auto& parameters = GetParameters();
            auto it = parameters.find(name);
            YQL_ENSURE(it != parameters.end());

            auto guard = typeEnv.BindAllocator();
            TDqDataSerializer::DeserializeParam(it->second, type, holderFactory, value);
        }
    }

    bool EnableMetering() const {
        return !Task_->GetDisableMetering();
    }

    ui64 GetStageId() const {
        return Task_->GetStageId();
    }

    const ::NYql::NDqProto::TProgram& GetProgram() const {
        return GetProgramTask().GetProgram();
    }

    const TProtoStringType & GetRateLimiterResource() const {
        return Task_->GetRateLimiterResource();
    }

    const TProtoStringType& GetRateLimiterDatabase() const {
        return Task_->GetRateLimiterDatabase();
    }

    const TProtoStringType& GetRateLimiter() const {
        return Task_->GetRateLimiter();
    }

    const ::google::protobuf::Map<TProtoStringType, ::NYql::NDqProto::TData>& GetParameters() const {
        return GetProgramTask().GetParameters();
    }

    // Task-specific overrides take precedence over stage defaults in both access paths.
    const TString* FindTaskParam(std::string_view name) const {
        const auto& params = Task_->GetTaskParams();
        if (auto it = params.find(name); it != params.end()) {
            return &it->second;
        }
        if (SharedProgram_) {
            const auto& shared = SharedProgram_->GetTaskParams();
            if (auto it = shared.find(name); it != shared.end()) {
                return &it->second;
            }
        }
        return nullptr;
    }

    void CopyTaskParamsTo(THashMap<TString, TString>& params) const {
        if (SharedProgram_) {
            for (const auto& [key, value] : SharedProgram_->GetTaskParams()) {
                params[key] = value;
            }
        }
        for (const auto& [key, value] : Task_->GetTaskParams()) {
            params[key] = value;
        }
    }

    const ::google::protobuf::RepeatedPtrField<TString>& GetReadRanges() const {
        return Task_->GetReadRanges();
    }

    const ::google::protobuf::Map<TProtoStringType, TProtoStringType>& GetSecureParams() const {
        return Task_->GetSecureParams();
    }

    const ::google::protobuf::RepeatedPtrField<::NYql::NDqProto::TTaskOutput>& GetOutputs() const {
        return Task_->GetOutputs();
    }

    const ::google::protobuf::Any& GetMeta() const {
        return Task_->GetMeta();
    }

    bool GetUseLlvm() const {
        return Task_->GetUseLlvm();
    }

    bool HasUseLlvm() const {
        return Task_->HasUseLlvm();
    }

    bool IsLLVMDisabled() const {
        return HasUseLlvm() && !GetUseLlvm();
    }

    const TVector<google::protobuf::Message*>& GetSourceSettings() const {
        return SourceSettings;
    }

    TVector<google::protobuf::Message*>& MutableSourceSettings() {
        return SourceSettings;
    }

    const TIntrusivePtr<NActors::TProtoArenaHolder>& GetArena() const {
        return Arena;
    }

    const google::protobuf::Map<TProtoStringType, TProtoStringType>& GetRequestContext() const {
        return Task_->GetRequestContext();
    }

    bool GetEnableSpilling() const {
        return Task_->HasEnableSpilling() && Task_->GetEnableSpilling();
    }

    NYql::NDqProto::EValuePackerVersion GetValuePackerVersion() const {
        return Task_->GetValuePackerVersion();
    }

    ui32 GetDqChannelVersion() const {
        return Task_->GetDqChannelVersion();
    }

private:
    const NDqProto::TDqTask& GetProgramTask() const {
        return SharedProgram_ ? *SharedProgram_ : *Task_;
    }

    // external callback to retrieve parameter value.
    TDqTaskRunnerParameterProvider ParamProvider;
    NDqProto::TDqTask* Task_ = nullptr;
    // Immutable fields shared by tasks on the same arena. Task_ remains independently mutable.
    const NDqProto::TDqTask* SharedProgram_ = nullptr;
    std::unique_ptr<NDqProto::TDqTask> HeapTask_;
    TIntrusivePtr<NActors::TProtoArenaHolder> Arena;
    TVector<google::protobuf::Message*> SourceSettings;  // used only in case if we execute compute actor locally
};

class IDqTaskRunner : public TSimpleRefCount<IDqTaskRunner>, private TNonCopyable {
public:
    virtual ~IDqTaskRunner() = default;

    virtual ui64 GetTaskId() const = 0;

    virtual void Prepare(const TDqTaskSettings& task, const TDqTaskRunnerMemoryLimits& memoryLimits,
        const IDqTaskRunnerExecutionContext& execCtx,
        TDqComputeActorWatermarks* watermarksTracker = nullptr,
        TDqWatermarkGeneratorTracker* sourceWatermarksTracker = nullptr
    ) = 0;
    virtual ERunStatus Run() = 0;

    virtual bool HasEffects() const = 0;

    virtual IDqInputChannel::TPtr GetInputChannel(ui64 channelId) = 0;
    virtual IDqAsyncInputBuffer::TPtr GetSource(ui64 inputIndex) = 0;
    virtual IDqOutputChannel::TPtr GetOutputChannel(ui64 channelId) = 0;
    virtual IDqAsyncOutputBuffer::TPtr GetSink(ui64 outputIndex) = 0;
    virtual std::optional<std::pair<NUdf::TUnboxedValue, IDqAsyncInputBuffer::TPtr>> GetInputTransform(ui64 inputIndex) = 0;
    virtual TDqComputeActorWatermarks *GetInputTransformWatermarksTracker(ui64 inputId) = 0;
    virtual std::pair<IDqAsyncOutputBuffer::TPtr, IDqOutputConsumer::TPtr> GetOutputTransform(ui64 outputIndex) = 0;

    virtual IRandomProvider* GetRandomProvider() const = 0;

    // if memoryLimit = Nothing()  then don't set memory limit, use existing one (if any)
    // if memoryLimit = 0          then set unlimited
    // otherwise use particular memory limit
    virtual TGuard<NKikimr::NMiniKQL::TScopedAlloc> BindAllocator(TMaybe<ui64> memoryLimit = Nothing()) = 0;
    virtual bool IsAllocatorAttached() = 0;
    virtual const NKikimr::NMiniKQL::TTypeEnvironment& GetTypeEnv() const = 0;
    virtual const NKikimr::NMiniKQL::THolderFactory& GetHolderFactory() const = 0;
    virtual NKikimr::NMiniKQL::TScopedAlloc& GetAllocator() const = 0;

    virtual const THashMap<TString, TString>& GetSecureParams() const = 0;
    virtual const THashMap<TString, TString>& GetTaskParams() const = 0;
    virtual const TVector<TString>& GetReadRanges() const = 0;

    virtual const TDqTaskRunnerStats* GetStats() const = 0;
    virtual const TDqMeteringStats* GetMeteringStats() const = 0;

    [[nodiscard]]
    virtual TString Save() const = 0;
    virtual void Load(TStringBuf in) = 0;

    virtual void SetWatermarkIn(TInstant time) = 0;
    virtual const NKikimr::NMiniKQL::TWatermark& GetWatermark() const = 0;

    virtual void SetSpillerFactory(std::shared_ptr<NKikimr::NMiniKQL::ISpillerFactory> spillerFactory) = 0;
    virtual TString GetOutputDebugString() = 0;
    TInstant LastFetchTime;
    ERunStatus LastFetchStatus = ERunStatus::PendingInput;

};

TIntrusivePtr<IDqTaskRunner> MakeDqTaskRunner(
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
    const TDqTaskRunnerContext& ctx,
    const TDqTaskRunnerSettings& settings,
    const TLogFunc& logFunc
);

} // namespace NYql::NDq

template <>
inline void Out<NYql::NDq::TDqTaskRunnerStats>(IOutputStream& os, TTypeTraits<NYql::NDq::TDqTaskRunnerStats>::TFuncParam stats) {
    os << "TDqTaskRunnerStats:" << Endl
       << "\tBuildCpuTime: " << stats.BuildCpuTime << Endl
       << "\tStartTs: " << stats.StartTs << Endl
       << "\tFinishTs: " << stats.FinishTs << Endl
       << "\tComputeCpuTime: " << stats.ComputeCpuTime << Endl
       << "\tWaitInputTime: " << stats.WaitInputTime << Endl
       << "\tWaitOutputTime: " << stats.WaitOutputTime << Endl
       << "\tsize of InputChannels: " << stats.InputChannels.size() << Endl
       << "\tsize of Sources: " << stats.Sources.size() << Endl
       << "\tsize of OutputChannels: " << stats.OutputChannels.size();
}
