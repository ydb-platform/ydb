#include "dq_input_transform_lookup.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io_factory.h>
#include <ydb/library/yql/dq/runtime/dq_transport.h>
#include <ydb/library/yql/dq/runtime/streaming/dq_compute_actor_watermarks.h>

#include <yql/essentials/minikql/computation/mkql_key_payload_value_lru_cache.h>
#include <yql/essentials/minikql/mkql_node_builder.h>
#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/minikql/mkql_type_builder.h>

#include <chrono>

namespace NYql::NDq {

namespace {

enum class EOutputRowItemSource {
    None,
    InputKey,
    InputOther,
    LookupKey,
    LookupOther
};
using TOutputRowColumnOrder = std::vector<std::pair<EOutputRowItemSource, ui64>>;   //i -> {source, indexInSource}

//Design note: Base implementation is optimized for wide channels
template <typename TInputTransformStreamLookupDerivedBase>
class TInputTransformStreamLookupCommonBase: public NActors::TActor<TInputTransformStreamLookupDerivedBase>,
                                             public NYql::NDq::IDqComputeActorAsyncInput {
    using TDerived = TInputTransformStreamLookupDerivedBase;
    using TActor = NActors::TActor<TInputTransformStreamLookupDerivedBase>;
    friend TDerived;

public:
    TInputTransformStreamLookupCommonBase(IDqAsyncIoFactory::TInputTransformArguments&& args, IDqAsyncIoFactory* factory,
        NDqProto::TDqInputTransformLookupSettings&& settings, TVector<size_t>&& lookupInputIndexes, TVector<size_t>&& otherInputIndexes,
        const NMiniKQL::TMultiType* inputRowType, const NMiniKQL::TStructType* lookupKeyType, const NMiniKQL::TStructType* lookupPayloadType,
        const NMiniKQL::TMultiType* outputRowType, TOutputRowColumnOrder&& outputRowColumnOrder)
        : TActor(&TInputTransformStreamLookupDerivedBase::StateFunc)
        , Alloc(std::move(args.Alloc))
        , HolderFactory(args.HolderFactory)
        , TypeEnv(args.TypeEnv)
        , InputIndex(args.InputIndex)
        , InputFlow(args.TransformInput)
        , ComputeActorId(args.ComputeActorId)
        , StatsLevel(args.StatsLevel)
        , TaskCounters(args.TaskCounters)
        , Factory(factory)
        , Settings(std::move(settings))
        , SecureParams(args.SecureParams)
        , FullscanRowLimit(Settings.HasFullscanLimit() ? Settings.GetFullscanLimit() : Settings.GetCacheLimit())
        , LookupInputIndexes(std::move(lookupInputIndexes))
        , OtherInputIndexes(std::move(otherInputIndexes))
        , InputRowType(inputRowType)
        , LookupKeyType(lookupKeyType)
        , KeyTypeHelper(std::make_shared<IDqAsyncLookupSource::TKeyTypeHelper>(lookupKeyType))
        , LookupPayloadType(lookupPayloadType)
        , OutputRowType(outputRowType)
        , OutputRowColumnOrder(std::move(outputRowColumnOrder))
        , WatermarksTracker(args.WatermarksTracker)
        , InputFlowFetchStatus(NUdf::EFetchStatus::Yield)
        , LruCache(
              std::make_unique<NKikimr::NMiniKQL::TUnboxedKeyValueLruCacheWithTtl>(std::max(Settings.GetCacheLimit(), ui64(1)), lookupKeyType))
        , DisableLruCache(Settings.GetCacheLimit() < 1)
        , MaxDelayedRows(Settings.GetMaxDelayedRows())
        , CacheTtl(std::chrono::seconds(Settings.GetCacheTtlSeconds()))
        , IsMultiMatches(Settings.GetIsMultiMatches())
        , MinimumRowSize(OutputRowColumnOrder.size() * sizeof(NUdf::TUnboxedValuePod))
        , PayloadExtraSize(0)
        , ReadyQueue(OutputRowType)
        , LastLruSize(0)
    {
        Y_ABORT_UNLESS(Alloc);
        for (size_t i = 0; i != LookupInputIndexes.size(); ++i) {
            Y_DEBUG_ABORT_UNLESS(LookupInputIndexes[i] < InputRowType->GetElementsCount());
        }
        for (size_t i = 0; i != OtherInputIndexes.size(); ++i) {
            Y_DEBUG_ABORT_UNLESS(OtherInputIndexes[i] < InputRowType->GetElementsCount());
        }
        Y_DEBUG_ABORT_UNLESS(LookupInputIndexes.size() == LookupKeyType->GetMembersCount());
        InitMonCounters(args);
        static_cast<TDerived*>(this)->ExtraInitialize();
    }

    ~TInputTransformStreamLookupCommonBase() override {
        if (TaskCountersGroup && TaskCountersRoot) {
            // XXX Group will be removed by each task of query (repeatedly);
            // Should be mostly harmless (as all of them removed approximately at once,
            // even though not completely synchronously);
            // Though, there are some racing potential on query restart;
            // This is common problem with solomon sink, pq source, pq sink and this actor
            TaskCountersRoot->RemoveSubgroup(TaskCountersGroup->first, TaskCountersGroup->second);
        }
    }

protected:
    virtual NUdf::EFetchStatus FetchWideInputValue(NUdf::TUnboxedValue* inputRowItems) = 0;
    virtual void PushOutputValue(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, NUdf::TUnboxedValue* outputRowItems) = 0;

    void Handle(IDqComputeActorAsyncInput::TEvAsyncInputError::TPtr ev) {
        auto evptr = ev->Get();
        this->Send(ComputeActorId, new IDqComputeActorAsyncInput::TEvAsyncInputError(InputIndex, evptr->Issues, evptr->FatalCode));
    }

    // checkpointing waits until there are no state to save
    void SaveState(const NYql::NDqProto::TCheckpoint&, NYql::NDq::TSourceState&) final {
    }

    void LoadState(const NYql::NDq::TSourceState&) final {
    }

    void CommitState(const NYql::NDqProto::TCheckpoint&) final {
    }

private:   //IDqComputeActorAsyncInput
    ui64 GetInputIndex() const final {
        return InputIndex;
    }

    const NYql::NDq::TDqAsyncStats& GetIngressStats() const final {
        return IngressStats;
    }

    void PassAway() final {
        InputFlowFetchStatus = NUdf::EFetchStatus::Finish;
        this->Send(LookupSourceId, new NActors::TEvents::TEvPoison{});
        static_cast<TDerived*>(this)->Free();
        TActor::PassAway();
    }

    void Free() {
        if (LruSize && LastLruSize) {
            LruSize->Add(-LastLruSize);
            LastLruSize = 0;
        }
        auto guard = BindAllocator();
        //All resources, held by this class, that have been created with mkql allocator, must be deallocated here
        KeysForLookup.reset();
        FullscanRequest.reset();
        InputFlow.Clear();
        KeyTypeHelper.reset();
        decltype(ReadyQueue){}.swap(ReadyQueue);
        LruCache.reset();
    }

    void DrainReadyQueue(NKikimr::NMiniKQL::TUnboxedValueBatch& batch) {
        while (!ReadyQueue.empty()) {
            PushOutputValue(batch, ReadyQueue.Head());
            ReadyQueue.Pop();
        }
    }

    void CheckPendingWatermark() {
        if (WatermarksTracker && InputFlowFetchStatus == NUdf::EFetchStatus::Yield) {
            if (auto pendingWatermark = WatermarksTracker->GetPendingWatermark()) {
                Y_DEBUG_ABORT_UNLESS(PendingWatermark < *pendingWatermark);
                WatermarksTracker->PopPendingWatermark();
                PendingWatermark = *pendingWatermark;
            }
        }
    }

    void PushReadyWatermark() {
        if (PendingWatermark) {
            Y_DEBUG_ABORT_UNLESS(WatermarksTracker);
            Y_DEBUG_ABORT_UNLESS(ReadyWatermark < *PendingWatermark);
            ReadyWatermark = *PendingWatermark;
            PendingWatermark.Clear();
        }
    }

    void PopReadyWatermark(TMaybe<TInstant>& watermark) {
        if (ReadyWatermark) {
            Y_DEBUG_ABORT_UNLESS(WatermarksTracker);
            watermark = *ReadyWatermark;
            ReadyWatermark.Clear();
        }
    }

    std::shared_ptr<IDqAsyncLookupSource::TUnboxedValueMap> GetKeysForLookup() {   // must be called with mkql allocator
        if (!KeysForLookup) {
            Y_ENSURE(this->SelfId());
            Y_ENSURE(!LookupSourceId);
            NDq::IDqAsyncIoFactory::TLookupSourceArguments lookupSourceArgs{
                .Alloc = Alloc,
                .KeyTypeHelper = KeyTypeHelper,
                .ParentId = this->SelfId(),
                .TaskCounters = TaskCounters,
                .LookupSource = Settings.GetRightSource().GetLookupSource(),
                .KeyType = LookupKeyType,
                .PayloadType = LookupPayloadType,
                .TypeEnv = TypeEnv,
                .HolderFactory = HolderFactory,
                .SecureParams = SecureParams,
                .MaxKeysInRequest = 1000,   // TODO configure me
                .IsMultiMatches = IsMultiMatches,
                .StatsLevel = StatsLevel,
            };
            auto [lookupSource, lookupSourceActor] =
                Factory->CreateDqLookupSource(Settings.GetRightSource().GetProviderName(), std::move(lookupSourceArgs));
            MaxKeysInRequest = lookupSource->GetMaxSupportedKeysInRequest();
            LookupSourceId = this->RegisterWithSameMailbox(lookupSourceActor);
            KeysForLookup = std::make_shared<IDqAsyncLookupSource::TUnboxedValueMap>(
                MaxKeysInRequest, KeyTypeHelper->GetValueHash(), KeyTypeHelper->GetValueEqual());
            FullscanRowLimit = Min(FullscanRowLimit, lookupSource->GetMaxSupportedFullscanRequest());
            if (FullscanRowLimit > 0) {
                FullscanRequest = std::make_shared<IDqAsyncLookupSource::TUnboxedValueMap>(
                    FullscanRowLimit, KeyTypeHelper->GetValueHash(), KeyTypeHelper->GetValueEqual());
                FullscanExpireTime = std::chrono::steady_clock::now();
            } else {
                FullscanRequested = true;
                FullscanExpireTime = std::chrono::time_point<std::chrono::steady_clock>::max();
            }
        }
        return KeysForLookup;
    }

    void InitMonCounters(const IDqAsyncIoFactory::TInputTransformArguments& args) {
        TaskCounters = TaskCountersRoot = args.TaskCounters;
        if (!TaskCounters) {
            return;
        }

        auto txId = args.TxId;
        auto taskParamsIt = args.TaskParams.find("query_path");
        if (taskParamsIt != args.TaskParams.end()) {
            txId = taskParamsIt->second;
        }

        switch (args.StatsLevel) {
            case TCollectStatsLevel::None:
            case TCollectStatsLevel::Basic:
                TaskCounters = nullptr;
                return;
            case TCollectStatsLevel::Full:
                [[fallthrough]];
            case TCollectStatsLevel::Profile:
                TaskCountersGroup = std::pair{ "tx_id", ToString(txId) };
                // XXX this nests counters twice by $TxId, ("operation_id", $TxId)->("tx_id", $TxId) in (obsolete) yqv1
                TaskCounters = TaskCounters->GetSubgroup(TaskCountersGroup->first, TaskCountersGroup->second)
                                   ->GetSubgroup("task_id", ToString(args.TaskId))
                                   ->GetSubgroup("input", ToString(args.InputIndex));
                break;
        }
        auto component = TaskCounters->GetSubgroup("component", "Lookup");
        LruHits = component->GetCounter("Hits");
        LruMiss = component->GetCounter("Miss");
        LruSize = component->GetCounter("Size");
        CpuTimeUs = component->GetCounter("CpuUs");
        Batches = component->GetCounter("Batches");
    }

    static TDuration GetCpuTimeDelta(ui64 startCycleCount) {
        return TDuration::Seconds(NHPTimer::GetSeconds(GetCycleCountFast() - startCycleCount));
    }

    TDuration GetCpuTime() override {
        return CpuTime;
    }

    TMaybe<google::protobuf::Any> ExtraData() override {
        google::protobuf::Any result;
        //TODO fill me
        return result;
    }

    TGuard<NKikimr::NMiniKQL::TScopedAlloc> BindAllocator() {
        return Guard(*Alloc);
    }

    void RuntimeError(const TString& message, NYql::NDqProto::StatusIds::StatusCode statusCode, const NYql::TIssues& subIssues = {}) {
        NYql::TIssue issue(message);
        for (const auto& i : subIssues) {
            issue.AddSubIssue(MakeIntrusive<NYql::TIssue>(i));
        }

        NYql::TIssues issues;
        issues.AddIssue(issue);
        this->Send(ComputeActorId, new TEvAsyncInputError(InputIndex, std::move(issues), statusCode));
    }

    void ExtraInitialize() {
    }

protected:
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
    const NMiniKQL::THolderFactory& HolderFactory;
    const NMiniKQL::TTypeEnvironment& TypeEnv;
    ui64 InputIndex;   // NYql::NDq::IDqComputeActorAsyncInput
    NUdf::TUnboxedValue InputFlow;
    const NActors::TActorId ComputeActorId;
    const TCollectStatsLevel StatsLevel;
    ::NMonitoring::TDynamicCounterPtr TaskCounters;
    ::NMonitoring::TDynamicCounterPtr TaskCountersRoot;
    std::optional<std::pair<TString, TString>> TaskCountersGroup;
    IDqAsyncIoFactory::TPtr Factory;
    NDqProto::TDqInputTransformLookupSettings Settings;
    const THashMap<TString, TString> SecureParams;

protected:
    NActors::TActorId LookupSourceId;
    size_t MaxKeysInRequest;
    size_t FullscanRowLimit;
    const TVector<size_t> LookupInputIndexes;
    const TVector<size_t> OtherInputIndexes;
    const NMiniKQL::TMultiType* const InputRowType;
    const NMiniKQL::TStructType* const LookupKeyType;   //key column types in LookupTable
    std::shared_ptr<IDqAsyncLookupSource::TKeyTypeHelper> KeyTypeHelper;
    const NMiniKQL::TStructType* const LookupPayloadType;   //other column types in LookupTable
    const NMiniKQL::TMultiType* const OutputRowType;
    const TOutputRowColumnOrder OutputRowColumnOrder;

    TDqComputeActorWatermarks* WatermarksTracker;
    NUdf::EFetchStatus InputFlowFetchStatus;
    std::unique_ptr<NKikimr::NMiniKQL::TUnboxedKeyValueLruCacheWithTtl> LruCache;
    const bool DisableLruCache;
    size_t MaxDelayedRows;
    std::chrono::seconds CacheTtl;
    static constexpr auto MinFullscanFailureTtl =
        std::chrono::duration_cast<std::chrono::seconds>(std::chrono::hours(1));   // TODO make tuneable
    const bool IsMultiMatches;
    size_t MinimumRowSize;   // only account for unboxed parts
    size_t PayloadExtraSize;   // non-embedded part of strings in ReadyQueue
    NKikimr::NMiniKQL::TUnboxedValueBatch ReadyQueue;
    TMaybe<TInstant> PendingWatermark;
    TMaybe<TInstant> ReadyWatermark;
    NYql::NDq::TDqAsyncStats IngressStats;
    std::shared_ptr<IDqAsyncLookupSource::TUnboxedValueMap> KeysForLookup;
    std::shared_ptr<IDqAsyncLookupSource::TUnboxedValueMap> FullscanRequest;
    std::chrono::time_point<std::chrono::steady_clock> FullscanExpireTime;
    bool FullscanReady = false;
    bool FullscanRequested = false;
    i64 LastLruSize;

    ::NMonitoring::TDynamicCounters::TCounterPtr LruHits;
    ::NMonitoring::TDynamicCounters::TCounterPtr LruMiss;
    ::NMonitoring::TDynamicCounters::TCounterPtr LruSize;
    ::NMonitoring::TDynamicCounters::TCounterPtr CpuTimeUs;
    ::NMonitoring::TDynamicCounters::TCounterPtr Batches;
    TDuration CpuTime;
};

class TInputTransformStreamLookupBase: public TInputTransformStreamLookupCommonBase<TInputTransformStreamLookupBase> {
    using TCommon = TInputTransformStreamLookupCommonBase<TInputTransformStreamLookupBase>;
    friend TCommon;

public:
    using TCommon::TCommon;

    ~TInputTransformStreamLookupBase() override {
        Free();
    }

private:   //events
    STRICT_STFUNC(StateFunc,
        hFunc(IDqAsyncLookupSource::TEvLookupResult, Handle);
        hFunc(IDqComputeActorAsyncInput::TEvAsyncInputError, TCommon::Handle);
    )

private:
    void AddSingleReadyQueue(NUdf::TUnboxedValue& lookupKey, NUdf::TUnboxedValue& inputOther, const NUdf::TUnboxedValue* lookupPayload, bool firstRow = true) {
        NUdf::TUnboxedValue* outputRowItems;
        NUdf::TUnboxedValue outputRow = HolderFactory.CreateDirectArrayHolder(OutputRowColumnOrder.size(), outputRowItems);
        for (size_t i = 0; i != OutputRowColumnOrder.size(); ++i) {
            const auto& [source, index] = OutputRowColumnOrder[i];
            switch (source) {
                case EOutputRowItemSource::InputKey:
                    outputRowItems[i] = lookupKey.GetElement(index);
                    if (!firstRow) {
                        continue;
                    }
                    break;
                case EOutputRowItemSource::InputOther:
                    outputRowItems[i] = inputOther.GetElement(index);
                    if (!firstRow) {
                        continue;
                    }
                    break;
                case EOutputRowItemSource::LookupKey:
                    if (lookupPayload) {
                        outputRowItems[i] = lookupKey.GetElement(index);
                    }
                    break;
                case EOutputRowItemSource::LookupOther:
                    if (lookupPayload) {
                        outputRowItems[i] = lookupPayload->GetElement(index);
                    }
                    break;
                case EOutputRowItemSource::None:
                    Y_ABORT();
                    break;
            }
            if (outputRowItems[i].IsString()) {
                PayloadExtraSize += outputRowItems[i].AsStringRef().size();
            } else if (outputRowItems[i].IsBoxed()) {
                PayloadExtraSize += TDqDataSerializer::EstimateSize(outputRowItems[i], OutputRowType->GetElementType(i));
            }
        }
        ReadyQueue.PushRow(outputRowItems, OutputRowType->GetElementsCount());
    }

    void AddReadyQueue(NUdf::TUnboxedValue& lookupKey, NUdf::TUnboxedValue& inputOther, NUdf::TUnboxedValue* lookupPayload) {
        if (lookupPayload && !*lookupPayload) {
            lookupPayload = nullptr;
        }
        if (IsMultiMatches && lookupPayload) {
            bool firstRow = true;
            auto ptr = lookupPayload->GetElements();
            Y_ENSURE(ptr);
            auto size = lookupPayload->GetListLength();
            Y_ENSURE(size > 0);
            // TODO consider by-column for large size
            for (; size--; ++ptr) {
                AddSingleReadyQueue(lookupKey, inputOther, ptr, firstRow);
                firstRow = false;
            }
            return;
        }
        AddSingleReadyQueue(lookupKey, inputOther, lookupPayload);
    }

    void Handle(IDqAsyncLookupSource::TEvLookupResult::TPtr ev) {
        auto startCycleCount = GetCycleCountFast();
        if (!KeysForLookup) {
            return;
        }
        auto guard = BindAllocator();
        const auto now = std::chrono::steady_clock::now();
        auto lookupResult = ev->Get()->Result.lock();
        bool fullscan = ev->Get()->FullscanLimit > 0;
        bool resultIncomplete = fullscan && ev->Get()->ResultRows >= ev->Get()->FullscanLimit;
        if (!resultIncomplete) {
            for (; !AwaitingQueue.empty(); AwaitingQueue.pop_front()) {
                auto& [lookupKey, inputOther] = AwaitingQueue.front();
                auto lookupPayload = lookupResult->FindPtr(lookupKey);
                Y_DEBUG_ABORT_UNLESS(fullscan || lookupPayload != nullptr);
                AddReadyQueue(lookupKey, inputOther, lookupPayload);
            }
            PushReadyWatermark();
            Send(ComputeActorId, new TEvNewAsyncInputDataArrived{ InputIndex });
        } else if (!IsMultiMatches) {
#if 0   // TODO \
    // Try to (partially) resolve AwaitingQueue (for MultiMatches we MUST ignore incomplete results)
#endif
#if 0   // TODO                                                          \
    // Opportunistially populate LRU cache with partial fullscan results \
    // (again, in case of MultiMatches, we cannot use partial results)
            if (!DisableLruCache) {
                for (auto& [k, v]: *lookupResult) {
                    Y_DEBUG_ABORT_UNLESS(v);
                    LruCache->Update<true>(NUdf::TUnboxedValue(k), std::move(v), now + CacheTtl);
                }
            }
#endif
        }
        if (fullscan) {
            Y_DEBUG_ABORT_UNLESS(lookupResult == FullscanRequest);
            lookupResult.reset();
            Y_DEBUG_ABORT_UNLESS(FullscanRequested);
            FullscanRequested = false;
            if (resultIncomplete) {
                FullscanExpireTime = now + std::max(CacheTtl, MinFullscanFailureTtl);
            } else {
                FullscanExpireTime = now + CacheTtl;
                FullscanReady = true;
#if 0   // TODO
                LruCache->Clear(); // Erase now-useless LRU cache
#endif
            }
        } else {
            Y_ABORT_UNLESS(lookupResult == KeysForLookup);
            lookupResult.reset();
            if (!FullscanReady && !DisableLruCache) {   // don't populate LRU cache when we have (complete) fullscan results
                for (auto& [k, v] : *KeysForLookup) {
                    LruCache->Update(NUdf::TUnboxedValue(k), std::move(v), now + CacheTtl);
                }
            }
            KeysForLookup->erase(KeysForLookup->begin(), KeysForLookup->end());   // don't ->clear();, it's O(reserved) instead of O(size)
        }
        auto deltaLruSize = (i64)LruCache->Size() - LastLruSize;
        LastLruSize = (i64)LruCache->Size();
        auto deltaTime = GetCpuTimeDelta(startCycleCount);
        CpuTime += deltaTime;
        if (CpuTimeUs) {
            LruSize->Add(deltaLruSize);   // Note: there can be several streamlookup tied to same counter, so Add instead of Set
            CpuTimeUs->Add(deltaTime.MicroSeconds());
        }
    }

    void Free() {
        auto guard = BindAllocator();
        decltype(AwaitingQueue){}.swap(AwaitingQueue);
        TCommon::Free();
    }

    i64 GetAsyncInputData(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, TMaybe<TInstant>& watermark, bool& finished, i64 freeSpace) final {
        Y_UNUSED(freeSpace);
        auto startCycleCount = GetCycleCountFast();
        auto guard = BindAllocator();

        DrainReadyQueue(batch);

        if (InputFlowFetchStatus != NUdf::EFetchStatus::Finish && GetKeysForLookup()->empty()) {
            Y_DEBUG_ABORT_UNLESS(AwaitingQueue.empty());
            NUdf::TUnboxedValue* inputRowItems;
            NUdf::TUnboxedValue inputRow = HolderFactory.CreateDirectArrayHolder(InputRowType->GetElementsCount(), inputRowItems);
            const auto now = std::chrono::steady_clock::now();
            if (now >= FullscanExpireTime) {
                FullscanReady = false;
            }
            LruCache->Prune(now);
            size_t rowLimit = std::numeric_limits<size_t>::max();
            size_t row = 0;
            while (row < rowLimit && (KeysForLookup->size() < MaxKeysInRequest) &&
                   ((InputFlowFetchStatus = FetchWideInputValue(inputRowItems)) == NUdf::EFetchStatus::Ok)) {
                NUdf::TUnboxedValue* keyItems;
                NUdf::TUnboxedValue key = HolderFactory.CreateDirectArrayHolder(LookupInputIndexes.size(), keyItems);
                NUdf::TUnboxedValue* otherItems;
                NUdf::TUnboxedValue other = HolderFactory.CreateDirectArrayHolder(OtherInputIndexes.size(), otherItems);
                bool nullsInKey = false;
                for (size_t i = 0; i != LookupInputIndexes.size(); ++i) {
                    keyItems[i] = inputRowItems[LookupInputIndexes[i]];
                    if (!keyItems[i]) {
                        nullsInKey = true;
                    }
                }
                for (size_t i = 0; i != OtherInputIndexes.size(); ++i) {
                    otherItems[i] = inputRowItems[OtherInputIndexes[i]];
                }
                if (nullsInKey) {
                    AddReadyQueue(key, other, nullptr);
                } else if (FullscanReady) {
                    auto it = FullscanRequest->find(key);
                    AddReadyQueue(key, other, it != FullscanRequest->end() ? &it->second : nullptr);
                } else if (auto lookupPayload = LruCache->Get(key, now)) {
                    AddReadyQueue(key, other, &*lookupPayload);
                } else {
                    // TODO collect statistics and only issue fullscan once we know it is expected to be effective
                    if (!FullscanRequested && now >= FullscanExpireTime) {
                        Y_DEBUG_ABORT_UNLESS(FullscanRowLimit > 0);
                        FullscanRequested = true;
                        FullscanRequest->erase(FullscanRequest->begin(), FullscanRequest->end());   // don't ->clear();!
                        Send(LookupSourceId, new IDqAsyncLookupSource::TEvLookupRequest(FullscanRequest, FullscanRowLimit));
                    }
                    if (AwaitingQueue.empty()) {
                        // look ahead at most MaxDelayedRows after first missing
                        rowLimit = row + MaxDelayedRows;
                    }
                    AwaitingQueue.emplace_back(KeysForLookup->emplace(std::move(key), NUdf::TUnboxedValue{}).first->first, std::move(other));
                }
                ++row;
            }
            CheckPendingWatermark();
            if (Batches && row) {
                Batches->Inc();
                LruHits->Add(row - AwaitingQueue.size());
                LruMiss->Add(AwaitingQueue.size());
            }
            if (KeysForLookup->empty()) {
                PushReadyWatermark();
            } else {
                Send(LookupSourceId, new IDqAsyncLookupSource::TEvLookupRequest(KeysForLookup));
            }
            DrainReadyQueue(batch);
        }
        PopReadyWatermark(watermark);

        auto deltaTime = GetCpuTimeDelta(startCycleCount);
        CpuTime += deltaTime;
        if (CpuTimeUs) {
            CpuTimeUs->Add(deltaTime.MicroSeconds());
        }
        finished = static_cast<TDerived*>(this)->IsFinished();
        if (batch.empty()) {
            // Use non-zero value to signal presence of pending request
            // (value is NOT used for used space accounting)
            return !AwaitingQueue.empty();
        } else {
            // Attempt to estimate actual byte size;
            // May be over-estimated for shared strings;
            // May be under-estimated for complex types;
            auto usedSpace = batch.RowCount() * MinimumRowSize + PayloadExtraSize;
            PayloadExtraSize = 0;
            return usedSpace;
        }
    }

private:
    using TInputKeyOtherPair = std::pair<NUdf::TUnboxedValue, NUdf::TUnboxedValue>;
    using TAwaitingQueue = std::deque<TInputKeyOtherPair,
        NKikimr::NMiniKQL::TMKQLAllocator<TInputKeyOtherPair>>;   //input row split in two parts: key columns and other columns
    TAwaitingQueue AwaitingQueue;

    bool IsFinished() const {
        return NUdf::EFetchStatus::Finish == InputFlowFetchStatus && AwaitingQueue.empty();
    }
};

class TInputTransformStreamLookupWide: public TInputTransformStreamLookupBase {
    using TBase = TInputTransformStreamLookupBase;

public:
    using TBase::TBase;

protected:
    NUdf::EFetchStatus FetchWideInputValue(NUdf::TUnboxedValue* inputRowItems) override {
        return InputFlow.WideFetch(inputRowItems, InputRowType->GetElementsCount());
    }

    void PushOutputValue(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, NUdf::TUnboxedValue* outputRowItems) override {
        batch.PushRow(outputRowItems, OutputRowType->GetElementsCount());
    }
};

class TInputTransformStreamLookupNarrow: public TInputTransformStreamLookupBase {
    using TBase = TInputTransformStreamLookupBase;

public:
    using TBase::TBase;

protected:
    NUdf::EFetchStatus FetchWideInputValue(NUdf::TUnboxedValue* inputRowItems) override {
        NUdf::TUnboxedValue row;
        auto result = InputFlow.Fetch(row);
        if (NUdf::EFetchStatus::Ok == result) {
            for (size_t i = 0; i != row.GetListLength(); ++i) {
                inputRowItems[i] = row.GetElement(i);
            }
        }
        return result;
    }

    void PushOutputValue(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, NUdf::TUnboxedValue* outputRowItems) override {
        NUdf::TUnboxedValue* narrowOutputRowItems;
        NUdf::TUnboxedValue narrowOutputRow = HolderFactory.CreateDirectArrayHolder(OutputRowType->GetElementsCount(), narrowOutputRowItems);
        for (size_t i = 0; i != OutputRowType->GetElementsCount(); ++i) {
            narrowOutputRowItems[i] = std::move(outputRowItems[i]);
        }
        batch.emplace_back(std::move(narrowOutputRow));
    }
};

class TInputTransformStreamMultiLookupBase: public TInputTransformStreamLookupCommonBase<TInputTransformStreamMultiLookupBase> {
    using TCommon = TInputTransformStreamLookupCommonBase<TInputTransformStreamMultiLookupBase>;
    friend TCommon;

public:
    using TCommon::TCommon;

    virtual ~TInputTransformStreamMultiLookupBase() override {
        Free();
    }

private:   //events
    STRICT_STFUNC(StateFunc,
        hFunc(IDqAsyncLookupSource::TEvLookupResult, Handle);
        hFunc(IDqComputeActorAsyncInput::TEvAsyncInputError, TCommon::Handle);
    )

    void Handle(IDqAsyncLookupSource::TEvLookupResult::TPtr ev) {
        auto startCycleCount = GetCycleCountFast();
        if (!KeysForLookup) {
            return;
        }
        auto guard = BindAllocator();
        const auto now = std::chrono::steady_clock::now();
        auto lookupResult = ev->Get()->Result.lock();
        Y_ABORT_UNLESS(lookupResult == KeysForLookup);
        const size_t limit = LastRequestedIncomplete ? 1 : 0;   // Incomplete part requires special processing
        for (; AwaitingQueue.size() > limit; AwaitingQueue.pop_front()) {
            auto& output = AwaitingQueue.front();
            for (auto& [subKey, subIndex] : output.MissingKeysAndIndexes) {
                auto lookupPayload = lookupResult->find(subKey);
                if (lookupPayload == lookupResult->end()) {
                    continue;
                }
                FillOutputRow(output, subIndex, lookupPayload->first, lookupPayload->second);
            }
            PayloadExtraSize += output.PayloadExtraSize;
            ReadyQueue.PushRow(output.OutputRowItems, OutputRowType->GetElementsCount());
        }
        if (LastRequestedIncomplete) {
            Y_DEBUG_ABORT_UNLESS(AwaitingQueue.size() == 1);
            auto& output = AwaitingQueue.front();
            Y_DEBUG_ABORT_UNLESS(LastRequestedIncomplete->ProcessedPosition < LastRequestedIncomplete->RequestedPosition);
            Y_DEBUG_ABORT_UNLESS(LastRequestedIncomplete->RequestedPosition <= output.MissingKeysAndIndexes.size());
            for (; LastRequestedIncomplete->ProcessedPosition < LastRequestedIncomplete->RequestedPosition;
                 ++LastRequestedIncomplete->ProcessedPosition) {
                auto& [subKey, subIndex] = output.MissingKeysAndIndexes[LastRequestedIncomplete->ProcessedPosition];
                if (subIndex == UINT32_MAX) {   // index already filled from LRU
                    continue;
                }
                auto lookupPayload = lookupResult->find(subKey);
                if (lookupPayload == lookupResult->end()) {
                    continue;
                }
                FillOutputRow(output, subIndex, lookupPayload->first, lookupPayload->second);
            }
            if (LastRequestedIncomplete->ProcessedPosition == output.MissingKeysAndIndexes.size()) {
                ReadyQueue.PushRow(output.OutputRowItems, OutputRowType->GetElementsCount());
                PayloadExtraSize += output.PayloadExtraSize;
                AwaitingQueue.pop_front();
                LastRequestedIncomplete.reset();
                PushReadyWatermark();
            }
        } else {
            PushReadyWatermark();
        }
        if (!DisableLruCache) {
            for (auto&& [k, v] : *lookupResult) {
                LruCache->Update(NUdf::TUnboxedValue(const_cast<NUdf::TUnboxedValue&&>(k)), std::move(v), now + CacheTtl);
            }
        }
        KeysForLookup->clear();
        auto deltaLruSize = (i64)LruCache->Size() - LastLruSize;
        auto deltaTime = GetCpuTimeDelta(startCycleCount);
        CpuTime += deltaTime;
        if (CpuTimeUs) {
            LruSize->Add(deltaLruSize);   // Note: there can be several streamlookup tied to same counter, so Add instead of Set
            CpuTimeUs->Add(deltaTime.MicroSeconds());
        }
        LastLruSize += deltaLruSize;
        Send(ComputeActorId, new TEvNewAsyncInputDataArrived{ InputIndex });
    }

    void Free() {
        auto guard = BindAllocator();
        decltype(AwaitingQueue){}.swap(AwaitingQueue);
        TCommon::Free();
    }

    void ExtraInitialize() {
        RightOutputColumns = 0;
        for (size_t i = 0; i != OutputRowColumnOrder.size(); ++i) {
            const auto& [source, index] = OutputRowColumnOrder[i];
            switch (source) {
                case EOutputRowItemSource::InputKey:
                    break;
                case EOutputRowItemSource::InputOther:
                    break;
                case EOutputRowItemSource::LookupKey:
                case EOutputRowItemSource::LookupOther:
                    ++RightOutputColumns;
                    break;
                case EOutputRowItemSource::None:
                    break;
            }
        }
    }

public:
    i64 GetAsyncInputData(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, TMaybe<TInstant>& watermark, bool& finished, i64 freeSpace) final {
        Y_UNUSED(freeSpace);
        auto startCycleCount = GetCycleCountFast();
        auto guard = BindAllocator();
        ui32 hits = 0;
        ui32 miss = 0;

        const bool keysForLookupWasEmpty = GetKeysForLookup()->empty();
        // Some List may exceed MaxKeysInRequest and requires special processing
        if (LastRequestedIncomplete && keysForLookupWasEmpty) {
            // Request more keys from Incomplete state
            const auto now = std::chrono::steady_clock::now();
            Y_DEBUG_ABORT_UNLESS(AwaitingQueue.size() == 1);
            auto& output = AwaitingQueue.front();
            for (; LastRequestedIncomplete->RequestedPosition < output.MissingKeysAndIndexes.size();
                 ++LastRequestedIncomplete->RequestedPosition) {
                auto& [subKey, subIndex] = output.MissingKeysAndIndexes[LastRequestedIncomplete->RequestedPosition];
                if (auto lookupPayload = LruCache->Get(subKey, now)) {
                    // key was just added to LRU in previous round of Incomplete
                    FillOutputRow(output, subIndex, subKey, *lookupPayload);
                    subKey = {};
                    subIndex = UINT32_MAX;   // mark as replaced
                    ++hits;
                } else if (KeysForLookup->size() < MaxKeysInRequest) {
                    auto [it, inserted] = KeysForLookup->emplace(std::move(subKey), NUdf::TUnboxedValue{});
                    subKey = it->first;   // deduplicate
                    if (inserted) {
                        ++miss;
                    } else {
                        ++hits;
                    }
                } else {
                    if (auto it = KeysForLookup->find(subKey); it != KeysForLookup->end()) {
                        // skip until key not in pending lookup
                        subKey = it->first;   // deduplicate
                        ++hits;
                        continue;
                    }
                    // key must be requested, but will exceed MaxKeysInRequest
                    break;
                }
            }
            if (KeysForLookup->empty()) {
                const auto outputColumns = OutputRowType->GetElementsCount();
                PayloadExtraSize += output.PayloadExtraSize;
                ReadyQueue.PushRow(output.OutputRowItems, outputColumns);
                AwaitingQueue.pop_front();
                LastRequestedIncomplete.reset();
                PushReadyWatermark();
            }
        }
        DrainReadyQueue(batch);

        if (InputFlowFetchStatus != NUdf::EFetchStatus::Finish && keysForLookupWasEmpty && !LastRequestedIncomplete) {
            Y_DEBUG_ABORT_UNLESS(AwaitingQueue.empty());
            NUdf::TUnboxedValue* inputRowItems;
            NUdf::TUnboxedValue inputRow = HolderFactory.CreateDirectArrayHolder(InputRowType->GetElementsCount(), inputRowItems);
            const auto now = std::chrono::steady_clock::now();
            LruCache->Prune(now);
            size_t rowLimit = std::numeric_limits<size_t>::max();
            size_t row = 0;
            const auto outputColumns = OutputRowType->GetElementsCount();
            while (row < rowLimit && (KeysForLookup->size() < MaxKeysInRequest) &&
                   ((InputFlowFetchStatus = FetchWideInputValue(inputRowItems)) == NUdf::EFetchStatus::Ok)) {
                NUdf::TUnboxedValue* keyItems;
                NUdf::TUnboxedValue key = HolderFactory.CreateDirectArrayHolder(LookupInputIndexes.size(), keyItems);
                NUdf::TUnboxedValue* otherItems;
                NUdf::TUnboxedValue other = HolderFactory.CreateDirectArrayHolder(OtherInputIndexes.size(), otherItems);
                bool nullsInKey = false;
                ui32 minKeyListLength = std::numeric_limits<ui32>::max();
                for (size_t i = 0; i != LookupInputIndexes.size(); ++i) {
                    auto& key = keyItems[i] = inputRowItems[LookupInputIndexes[i]];
                    if (!key) {
                        nullsInKey = true;
                        minKeyListLength = 0;
                    } else {
                        ui32 listLength = key.GetListLength();
                        minKeyListLength = std::min(minKeyListLength, listLength);
                        PayloadExtraSize += listLength * sizeof(NUdf::TUnboxedValue);
                    }
                }
                PayloadExtraSize += minKeyListLength * RightOutputColumns * sizeof(NUdf::TUnboxedValue);
                for (size_t i = 0; i != OtherInputIndexes.size(); ++i) {
                    otherItems[i] = inputRowItems[OtherInputIndexes[i]];
                }
                auto& output = AwaitingQueue.emplace_back();
                MakeOutputRow(key, other, minKeyListLength, output, nullsInKey);
                for (ui32 subKeyIdx = 0; subKeyIdx != minKeyListLength; ++subKeyIdx) {
                    NUdf::TUnboxedValue* subKeyItems;
                    NUdf::TUnboxedValue subKey = HolderFactory.CreateDirectArrayHolder(LookupInputIndexes.size(), subKeyItems);
                    bool nullsInSubKey = false;
                    for (ui32 columnIdx = 0; columnIdx != LookupInputIndexes.size(); ++columnIdx) {
                        auto& key = subKeyItems[columnIdx] = keyItems[columnIdx].GetElement(subKeyIdx);
                        if (!key) {
                            nullsInSubKey = true;
                            break;
                        }
                    }

                    if (nullsInSubKey) {
                        // do nothing, right side is nulls
                        ++hits;
                    } else if (auto lookupPayload = LruCache->Get(subKey, now)) {
                        // found key in LRU
                        FillOutputRow(output, subKeyIdx, subKey, *lookupPayload);
                        ++hits;
                    } else if (KeysForLookup->size() < MaxKeysInRequest) {
                        // we can add key to KeysForLookup
                        auto [it, inserted] = KeysForLookup->emplace(std::move(subKey), NUdf::TUnboxedValue{});
                        output.MissingKeysAndIndexes.emplace_back(it->first,   // deduplicated
                            subKeyIdx);
                        if (inserted) {
                            ++miss;
                        } else {
                            ++hits;
                        }
                    } else {
                        if (auto it = KeysForLookup->find(subKey); it != KeysForLookup->end()) {
                            subKey = it->first;   // deduplicate
                            if (!LastRequestedIncomplete) {
                                // delay Incomplete transition until first key not in KeysForLookup
                                ++hits;
                            }
                        } else if (!LastRequestedIncomplete) {
                            LastRequestedIncomplete.emplace(TIncompleteState{
                                .RequestedPosition = static_cast<ui32>(output.MissingKeysAndIndexes.size()),
                                .ProcessedPosition = 0,
                            });
                        }
                        output.MissingKeysAndIndexes.emplace_back(std::move(subKey), subKeyIdx);
                    }
                }
                if (output.MissingKeysAndIndexes.empty()) {
                    ReadyQueue.PushRow(output.OutputRowItems, outputColumns);
                    AwaitingQueue.pop_back();
                } else {
                    if (AwaitingQueue.size() == 1) {
                        // look ahead at most MaxDelayedRows after first missing
                        rowLimit = row + MaxDelayedRows;
                    }
                }
                ++row;
            }
            CheckPendingWatermark();
            if (Batches && (!KeysForLookup->empty() || ReadyQueue.RowCount())) {
                Batches->Inc();
            }
            DrainReadyQueue(batch);
        }
        PopReadyWatermark(watermark);
        if (keysForLookupWasEmpty) {
            if (KeysForLookup->empty()) {
                PushReadyWatermark();
            } else {
                Send(LookupSourceId, new IDqAsyncLookupSource::TEvLookupRequest(KeysForLookup));
            }
        }
        auto deltaTime = GetCpuTimeDelta(startCycleCount);
        CpuTime += deltaTime;
        if (CpuTimeUs) {
            CpuTimeUs->Add(deltaTime.MicroSeconds());
            LruHits->Add(hits);
            LruMiss->Add(miss);
        }
        finished = IsFinished();
        if (batch.empty()) {
            // Use non-zero value to signal presence of pending request
            // (value is NOT used for used space accounting)
            return !AwaitingQueue.empty();
        } else {
            // Attempt to estimate actual byte size;
            // May be over-estimated for shared strings;
            // May be under-estimated for complex types;
            auto usedSpace = batch.RowCount() * MinimumRowSize + PayloadExtraSize;
            PayloadExtraSize = 0;
            return usedSpace;
        }
    }

    bool IsFinished() const {
        return NUdf::EFetchStatus::Finish == InputFlowFetchStatus && AwaitingQueue.empty();
    }

private:
    struct TAwaitingRow {
        NUdf::TUnboxedValue OutputRow;
        NUdf::TUnboxedValue* OutputRowItems;
        NUdf::TUnboxedValue InputOther;
        std::vector<NUdf::TUnboxedValue*> OutputListItems;
        std::vector<std::pair<NUdf::TUnboxedValue, ui32>> MissingKeysAndIndexes;
        ui64 PayloadExtraSize = 0;
    };

    using TAwaitingQueue = std::deque<TAwaitingRow, NKikimr::NMiniKQL::TMKQLAllocator<TAwaitingRow>>;

    struct TIncompleteState {
        ui32 RequestedPosition;
        ui32 ProcessedPosition;
    };

    void MakeOutputRow(NUdf::TUnboxedValue& lookupKey, NUdf::TUnboxedValue& inputOther, ui32 listLength, TAwaitingRow& output, bool nullsInKey) {
        NUdf::TUnboxedValue* outputRowItems;
        NUdf::TUnboxedValue outputRow = HolderFactory.CreateDirectArrayHolder(OutputRowColumnOrder.size(), outputRowItems);
        output.OutputRow = outputRow;
        output.OutputRowItems = outputRowItems;
        if (listLength > 0) {
            Y_DEBUG_ABORT_UNLESS(!nullsInKey);
            output.OutputListItems.resize(OutputRowColumnOrder.size());
        }
        for (size_t i = 0; i != OutputRowColumnOrder.size(); ++i) {
            const auto& [source, index] = OutputRowColumnOrder[i];
            switch (source) {
                case EOutputRowItemSource::InputKey:
                    outputRowItems[i] = lookupKey.GetElement(index);
                    break;
                case EOutputRowItemSource::InputOther:
                    outputRowItems[i] = inputOther.GetElement(index);
                    break;
                case EOutputRowItemSource::LookupKey:
                case EOutputRowItemSource::LookupOther:
                    if (!nullsInKey) {
                        NUdf::TUnboxedValue* rightRowItems;
                        outputRowItems[i] = HolderFactory.CreateDirectArrayHolder(listLength, rightRowItems);
                        if (listLength > 0) {
                            output.OutputListItems[i] = rightRowItems;
                        }
                    }
                    continue;   // Size accounted separetaly (header size is always added, boxed/string accounted in FillOutputRow)
                case EOutputRowItemSource::None:
                    Y_ABORT();
                    break;
            }
            if (outputRowItems[i].IsString()) {
                output.PayloadExtraSize += outputRowItems[i].AsStringRef().size();
            } else if (outputRowItems[i].IsBoxed()) {
                output.PayloadExtraSize += TDqDataSerializer::EstimateSize(outputRowItems[i], OutputRowType->GetElementType(i));
            }
        }
    }

    void FillOutputRow(TAwaitingRow& output, ui32 subRowIdx, const NUdf::TUnboxedValue& lookupSubKey, NUdf::TUnboxedValue& lookupPayload) {
        if (!lookupPayload) {
            return;
        }
        std::vector<NUdf::TUnboxedValue*>& outputListItems = output.OutputListItems;
        for (size_t i = 0; i != OutputRowColumnOrder.size(); ++i) {
            const auto& [source, index] = OutputRowColumnOrder[i];
            switch (source) {
                case EOutputRowItemSource::InputKey:
                    continue;
                case EOutputRowItemSource::InputOther:
                    continue;
                case EOutputRowItemSource::LookupKey:
                    outputListItems[i][subRowIdx] = lookupSubKey.GetElement(index);
                    // (Complex|String) right-side keys share space with left-side keys
                    break;
                case EOutputRowItemSource::LookupOther: {
                    auto& item = outputListItems[i][subRowIdx] = lookupPayload.GetElement(index);
                    if (item.IsString()) {
                        output.PayloadExtraSize += item.AsStringRef().size();
                    } else if (item.IsBoxed()) {
                        output.PayloadExtraSize += TDqDataSerializer::EstimateSize(item, LookupPayloadType->GetMemberType(index));
                    }
                } break;
                case EOutputRowItemSource::None:
                    Y_ABORT();
                    break;
            }
        }
    }

    TAwaitingQueue AwaitingQueue;
    ui32 RightOutputColumns;
    std::optional<TIncompleteState> LastRequestedIncomplete;
};

class TInputTransformStreamMultiLookupWide: public TInputTransformStreamMultiLookupBase {
    using TBase = TInputTransformStreamMultiLookupBase;

public:
    using TBase::TBase;

protected:
    NUdf::EFetchStatus FetchWideInputValue(NUdf::TUnboxedValue* inputRowItems) override {
        return InputFlow.WideFetch(inputRowItems, InputRowType->GetElementsCount());
    }

    void PushOutputValue(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, NUdf::TUnboxedValue* outputRowItems) override {
        batch.PushRow(outputRowItems, OutputRowType->GetElementsCount());
    }
};

class TInputTransformStreamMultiLookupNarrow: public TInputTransformStreamMultiLookupBase {
    using TBase = TInputTransformStreamMultiLookupBase;

public:
    using TBase::TBase;

protected:
    NUdf::EFetchStatus FetchWideInputValue(NUdf::TUnboxedValue* inputRowItems) override {
        NUdf::TUnboxedValue row;
        auto result = InputFlow.Fetch(row);
        if (NUdf::EFetchStatus::Ok == result) {
            for (size_t i = 0; i != row.GetListLength(); ++i) {
                inputRowItems[i] = row.GetElement(i);
            }
        }
        return result;
    }

    void PushOutputValue(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, NUdf::TUnboxedValue* outputRowItems) override {
        NUdf::TUnboxedValue* narrowOutputRowItems;
        NUdf::TUnboxedValue narrowOutputRow = HolderFactory.CreateDirectArrayHolder(OutputRowType->GetElementsCount(), narrowOutputRowItems);
        for (size_t i = 0; i != OutputRowType->GetElementsCount(); ++i) {
            narrowOutputRowItems[i] = std::move(outputRowItems[i]);
        }
        batch.emplace_back(std::move(narrowOutputRow));
    }
};

std::
    pair<const NMiniKQL::TStructType*,   //lookup key, may contain several columns
        const NMiniKQL::TStructType*   //lookup result(payload) the rest columns
        >
    SplitLookupTableColumns(
        const NMiniKQL::TStructType* rowType, const THashMap<TStringBuf, size_t>& keyColumns, const NMiniKQL::TTypeEnvironment& typeEnv) {
    NKikimr::NMiniKQL::TStructTypeBuilder key{ typeEnv };
    NKikimr::NMiniKQL::TStructTypeBuilder payload{ typeEnv };
    for (ui32 i = 0; i != rowType->GetMembersCount(); ++i) {
        if (keyColumns.find(rowType->GetMemberName(i)) != keyColumns.end()) {
            key.Add(rowType->GetMemberName(i), rowType->GetMemberType(i));
        } else {
            payload.Add(rowType->GetMemberName(i), rowType->GetMemberType(i));
        }
    }
    return { key.Build(), payload.Build()};
}

const NMiniKQL::TType* DeserializeType(TStringBuf s, const NMiniKQL::TTypeEnvironment& env) {
    const auto node = NMiniKQL::DeserializeNode(s, env);
    return static_cast<const NMiniKQL::TType*>(node);
}

const NMiniKQL::TStructType* DeserializeStructType(TStringBuf s, const NMiniKQL::TTypeEnvironment& env) {
    const auto type = DeserializeType(s, env);
    MKQL_ENSURE(type->IsStruct(), "Expected struct type");
    return static_cast<const NMiniKQL::TStructType*>(type);
}

std::tuple<const NMiniKQL::TMultiType*, const NMiniKQL::TMultiType*, bool> DeserializeAsMulti(
    TStringBuf input, TStringBuf output, const NMiniKQL::TTypeEnvironment& env) {
    const auto inputType = DeserializeType(input, env);
    const auto outputType = DeserializeType(output, env);
    Y_ABORT_UNLESS(inputType->IsMulti() == outputType->IsMulti());
    if (inputType->IsMulti()) {
        return { static_cast<const NMiniKQL::TMultiType*>(inputType), static_cast<const NMiniKQL::TMultiType*>(outputType), true };
    } else {
        Y_ABORT_UNLESS(inputType->IsStruct() && outputType->IsStruct());
        const auto inputStruct = static_cast<const NMiniKQL::TStructType*>(inputType);
        std::vector<const NMiniKQL::TType*> inputItems(inputStruct->GetMembersCount());
        for (size_t i = 0; i != inputItems.size(); ++i) {
            inputItems[i] = inputStruct->GetMemberType(i);
        }
        const auto outputStruct = static_cast<const NMiniKQL::TStructType*>(outputType);
        std::vector<const NMiniKQL::TType*> outputItems(outputStruct->GetMembersCount());
        for (size_t i = 0; i != outputItems.size(); ++i) {
            outputItems[i] = outputStruct->GetMemberType(i);
        }

        return { NMiniKQL::TMultiType::Create(inputItems.size(), const_cast<NMiniKQL::TType* const*>(inputItems.data()), env),
            NMiniKQL::TMultiType::Create(outputItems.size(), const_cast<NMiniKQL::TType* const*>(outputItems.data()), env), false };
    }
}

std::pair<TOutputRowColumnOrder, TVector<size_t>> CategorizeOutputRowItems(const NMiniKQL::TStructType* type, TStringBuf leftLabel,
    TStringBuf rightLabel, const auto& rightNames, const THashMap<TStringBuf, size_t>& leftJoinColumns,
    const THashMap<TStringBuf, size_t>& lookupKeyColumns, const THashMap<TStringBuf, size_t>& lookupPayloadColumns,
    const THashMap<TStringBuf, size_t>& inputColumns)
{
    TOutputRowColumnOrder result(type->GetMembersCount());
    TVector<size_t> otherInputIndexes;
    for (ui32 i = 0; i != type->GetMembersCount(); ++i) {
        const auto prefixedName = type->GetMemberName(i);
        if (prefixedName.starts_with(leftLabel) && prefixedName.length() > leftLabel.length() && prefixedName[leftLabel.length()] == '.') {
            const auto name = prefixedName.SubStr(leftLabel.length() + 1);   //skip prefix and dot
            if (auto j = leftJoinColumns.FindPtr(name)) {
                result[i] = { EOutputRowItemSource::InputKey, lookupKeyColumns.at(rightNames[*j]) };
            } else {
                result[i] = { EOutputRowItemSource::InputOther, otherInputIndexes.size() };
                otherInputIndexes.push_back(inputColumns.at(name));
            }
        } else if (prefixedName.starts_with(rightLabel) && prefixedName.length() > rightLabel.length() &&
                   prefixedName[rightLabel.length()] == '.') {
            const auto name = prefixedName.SubStr(rightLabel.length() + 1);   //skip prefix and dot
            if (auto j = lookupKeyColumns.FindPtr(name)) {
                result[i] = { EOutputRowItemSource::LookupKey, *j };
            } else {
                result[i] = { EOutputRowItemSource::LookupOther, lookupPayloadColumns.at(name) };
            }
        } else if (leftLabel.empty()) {
            const auto name = prefixedName;
            if (auto j = leftJoinColumns.FindPtr(name)) {
                result[i] = { EOutputRowItemSource::InputKey, lookupKeyColumns.at(rightNames[*j]) };
            } else if (auto k = inputColumns.FindPtr(name)) {
                result[i] = { EOutputRowItemSource::InputOther, otherInputIndexes.size() };
                otherInputIndexes.push_back(*k);
            } else {
                Y_ABORT();
            }
        } else {
            Y_ABORT();
        }
    }
    return { std::move(result), std::move(otherInputIndexes) };
}

template <typename TIndex, typename TGetter>
THashMap<TStringBuf, size_t> GetNameToIndex(TIndex size, TGetter&& getter) {
    THashMap<TStringBuf, size_t> result;
    for (TIndex i = 0; i != size; ++i) {
        result[getter(i)] = i;
    }
    return result;
}

THashMap<TStringBuf, size_t> GetNameToIndex(const ::google::protobuf::RepeatedPtrField<TProtoStringType>& names) {
    // the map keys are views: return the proto strings by reference, not as temporaries
    return GetNameToIndex(names.size(), [&names](auto idx) -> const TProtoStringType& {
        return names[idx];
    });
}

THashMap<TStringBuf, size_t> GetNameToIndex(const NMiniKQL::TStructType* type) {
    return GetNameToIndex(type->GetMembersCount(), [type](auto idx) {
        return type->GetMemberName(idx);
    });
}

template <typename TIndex, typename TGetter>
TVector<size_t> GetJoinColumnIndexes(TIndex size, TGetter&& getter, const THashMap<TStringBuf, size_t>& joinColumns) {
    TVector<size_t> result;
    result.reserve(size);
    for (TIndex i = 0; i != size; ++i) {
        if (auto p = joinColumns.FindPtr(getter(i))) {
            result.push_back(*p);
        }
    }
    return result;
}

[[maybe_unused]]
TVector<size_t> GetJoinColumnIndexes(
    const ::google::protobuf::RepeatedPtrField<TProtoStringType>& names, const THashMap<TStringBuf, size_t>& joinColumns) {
    return GetJoinColumnIndexes(names.size(), [&names](auto idx) -> const TProtoStringType& {
        return names[idx];
    }, joinColumns);
}

TVector<size_t> GetJoinColumnIndexes(const NMiniKQL::TStructType* type, const THashMap<TStringBuf, size_t>& joinColumns) {
    return GetJoinColumnIndexes(type->GetMembersCount(), [type](auto idx) {
        return type->GetMemberName(idx);
    }, joinColumns);
}

}   // namespace

std::pair<IDqComputeActorAsyncInput*, NActors::IActor*> CreateInputTransformStreamLookup(
    IDqAsyncIoFactory* factory, NDqProto::TDqInputTransformLookupSettings&& settings, IDqAsyncIoFactory::TInputTransformArguments&& args)
{
    const auto narrowInputRowType = DeserializeStructType(settings.GetNarrowInputRowType(), args.TypeEnv);
    const auto narrowOutputRowType = DeserializeStructType(settings.GetNarrowOutputRowType(), args.TypeEnv);

    const auto& transform = args.InputDesc.transform();
    const auto [inputRowType, outputRowType, isWide] = DeserializeAsMulti(transform.GetInputType(), transform.GetOutputType(), args.TypeEnv);

    const auto rightRowType = DeserializeStructType(settings.GetRightSource().GetSerializedRowType(), args.TypeEnv);

    auto inputColumns = GetNameToIndex(narrowInputRowType);
    auto leftJoinColumns = GetNameToIndex(settings.GetLeftJoinKeyNames());
    auto rightJoinColumns = GetNameToIndex(settings.GetRightJoinKeyNames());

    auto rightJoinColumnIndexes = GetJoinColumnIndexes(rightRowType, rightJoinColumns);
    Y_ABORT_UNLESS(rightJoinColumnIndexes.size() == rightJoinColumns.size());

    auto&& [lookupKeyType, lookupPayloadType] = SplitLookupTableColumns(rightRowType, rightJoinColumns, args.TypeEnv);

    auto lookupKeyColumns = GetNameToIndex(lookupKeyType);
    auto lookupPayloadColumns = GetNameToIndex(lookupPayloadType);

    auto lookupKeyInputIndexes = GetJoinColumnIndexes(lookupKeyType->GetMembersCount(),
        [&leftJoinKeyNames = settings.GetLeftJoinKeyNames(), &rightJoinColumns, &lookupKeyType = lookupKeyType](auto idx) {
            return leftJoinKeyNames[rightJoinColumns.at(lookupKeyType->GetMemberName(idx))];
        }, inputColumns);

    auto&& [outputColumnsOrder, otherInputIndexes] = CategorizeOutputRowItems(narrowOutputRowType, settings.GetLeftLabel(),
        settings.GetRightLabel(), settings.GetRightJoinKeyNames(), leftJoinColumns, lookupKeyColumns, lookupPayloadColumns, inputColumns);
    if (settings.GetIsMultiget()) {
        auto actor = isWide ? (TInputTransformStreamMultiLookupBase*)new TInputTransformStreamMultiLookupWide(std::move(args), factory,
                                  std::move(settings), std::move(lookupKeyInputIndexes), std::move(otherInputIndexes), inputRowType,
                                  lookupKeyType, lookupPayloadType, outputRowType, std::move(outputColumnsOrder))
                            : (TInputTransformStreamMultiLookupBase*)new TInputTransformStreamMultiLookupNarrow(std::move(args), factory,
                                  std::move(settings), std::move(lookupKeyInputIndexes), std::move(otherInputIndexes), inputRowType,
                                  lookupKeyType, lookupPayloadType, outputRowType, std::move(outputColumnsOrder));
        return { actor, actor };
    }
    auto actor = isWide ? (TInputTransformStreamLookupBase*)new TInputTransformStreamLookupWide(std::move(args), factory, std::move(settings),
                              std::move(lookupKeyInputIndexes), std::move(otherInputIndexes), inputRowType, lookupKeyType, lookupPayloadType,
                              outputRowType, std::move(outputColumnsOrder))
                        : (TInputTransformStreamLookupBase*)new TInputTransformStreamLookupNarrow(std::move(args), factory, std::move(settings),
                              std::move(lookupKeyInputIndexes), std::move(otherInputIndexes), inputRowType, lookupKeyType, lookupPayloadType,
                              outputRowType, std::move(outputColumnsOrder));
    return { actor, actor };
}

}   // namespace NYql::NDq
