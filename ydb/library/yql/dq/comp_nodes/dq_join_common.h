#pragma once
#include "dq_hash_join_table.h"
#include "dq_block_hash_join_settings.h"
#include "dq_join_filters.h"
#include "dq_mark_join.h"
#include "dq_rh_hash.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <iterator>
#include <numeric>
#include <string>
#include <unordered_map>
#include <vector>
#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/alloc.h>
#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/layout_converter_common.h>
#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/spilled_storage.h>
#include <yql/essentials/minikql/comp_nodes/mkql_counters.h>
#include <yql/essentials/minikql/computation/mkql_block_reader.h>
#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_program_builder.h>
#include <yql/essentials/minikql/mkql_rh_hash_utils.h>
#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/minikql/mkql_type_helper.h>
#include <util/str_stl.h>

namespace NKikimr::NMiniKQL {

constexpr bool PadsWithNulls(EJoinKind kind, ESide preserved, ESide side) {
    return kind == EJoinKind::Full || (kind == EJoinKind::Left && side != preserved);
}

// Preserved identifies the logical left input after the build-side swap. Full preserves both inputs.
struct TPhysicalJoin {
    EJoinKind Kind;
    ESide Preserved;
    // empty equality keys turn the hash lookup into a cartesian scan
    bool IsGrid;
    bool Mark = false;

    constexpr bool PreservesRows(ESide side) const {
        return Kind == EJoinKind::Full || (side == Preserved && (Kind == EJoinKind::Left || LeftSemiOrOnly(Kind)));
    }

    constexpr bool OutputsPreservedSideOnly() const {
        return LeftSemiOrOnly(Kind) && !Mark;
    }
};

inline constexpr int MarkValuesCount = 3;

struct TColumnsMetadata {
    TMKQLVector<ui32> KeyColumns;
    TMKQLVector<TType*> ColumnTypes;
};

struct TJoinMetadata {
    TColumnsMetadata Build;
    TColumnsMetadata Probe;
    TKeyTypes KeyTypes;
};

void EnsureNoPgTypes(TType* type);

void EnsureNoResourceKeys(const TVector<TType*>& columnTypes, const TVector<ui32>& keyColumns);

TKeyTypes KeyTypesFromColumns(const TMKQLVector<TType*>& types, const TMKQLVector<ui32>& keyIndexes);

template <EJoinKind Kind> struct TRenamedOutput {
    TRenamedOutput(TDqUserRenames renames, const TMKQLVector<TType*>& leftColumnTypes,
                   const TMKQLVector<TType*>& rightColumnTypes)
        : OutputBuffer()
        , NullTuples(std::max(leftColumnTypes.size(), rightColumnTypes.size()), NYql::NUdf::TUnboxedValuePod{})
        , Renames(std::move(renames))
    {}

    int TupleSize() const {
        return Renames.size();
    }

    int SizeTuples() const {
        MKQL_ENSURE(OutputBuffer.size() % TupleSize() == 0, "buffer contains tuple parts??");
        return OutputBuffer.size() / TupleSize();
    }

    TMKQLVector<NUdf::TUnboxedValue> OutputBuffer;

    auto MakeConsumeFn() {
        return [&] {
            if constexpr (SemiOrOnlyJoin(Kind)) {
                return [&](NJoinTable::TTuple tuple) {
                    MKQL_ENSURE(tuple != nullptr, "null output row in semi/only join?");
                    for (int index = 0; index < std::ssize(Renames); ++index) {
                        auto thisRename = Renames[index];
                        OutputBuffer.push_back(tuple[thisRename.Index]);
                    }
                };
            } else {
                return [&](NJoinTable::TTuple probe, NJoinTable::TTuple build) {
                    if (!probe) { // todo: remove nullptr checks for some join types.
                        probe = NullTuples.data();
                    }

                    if (!build) {
                        build = NullTuples.data();
                    }
                    for (int index = 0; index < std::ssize(Renames); ++index) {
                        auto thisRename = Renames[index];
                        if (thisRename.Side == EJoinSide::kLeft) {
                            OutputBuffer.push_back(probe[thisRename.Index]);
                        } else {
                            OutputBuffer.push_back(build[thisRename.Index]);
                        }
                    }
                };
            }
        }();
    }

  private:
    const TMKQLVector<NYql::NUdf::TUnboxedValue> NullTuples;
    const TDqUserRenames Renames;
};

// Some joins produce concatenation of 2 tuples, some produce one tuple(effectively)
template <typename Fun, typename Tuple>
concept JoinMatchFun = std::invocable<Fun, NJoinTable::TTuple> || std::invocable<Fun, TSides<Tuple>>;


template <typename Source, EJoinKind Kind> class TJoin : public TComputationValue<TJoin<Source, Kind>> {
    using TBase = TComputationValue<TJoin>;

  public:
    TJoin(TMemoryUsageInfo* memInfo, Source probe, Source build, TJoinMetadata meta, NUdf::TLoggerPtr logger,
          TString componentName)
        : TBase(memInfo)
        , Meta_(meta)
        , Logger_(logger)
        , LogComponent_(logger->RegisterComponent(componentName))
        , Build_(std::move(build))
        , Probe_(std::move(probe))
        , Table_(BuildSize(), TWideUnboxedEqual{Meta_.KeyTypes}, TWideUnboxedHasher{Meta_.KeyTypes},
                 NJoinTable::NeedToTrackUnusedRightTuples(Kind))
    {
        MKQL_ENSURE(BuildSize() == ProbeSize(), "unimplemented");
        MKQL_ENSURE(Kind != EJoinKind::Cross, "Unsupported join kind");
        UDF_LOG(Logger_, LogComponent_, NUdf::ELogLevel::Debug, "TScalarHashJoinState created");
    }

    const TJoinMetadata& Meta() const {
        return Meta_;
    }

    int ProbeSize() const {
        return Probe_.UserDataSize();
    }

    int BuildSize() const {
        return Build_.UserDataSize();
    }

    EFetchResult MatchRows(TComputationContext& ctx, auto consumeOneOrTwoTuples) {
        while (!Build_.Finished()) {
            auto res = Build_.ForEachRow(ctx, [&](auto tuple) { Table_.Add({tuple, tuple + Build_.UserDataSize()}); });
            switch (res) {
            case NYql::NUdf::EFetchStatus::Finish: {
                Table_.Build();
                break;
            }
            case NYql::NUdf::EFetchStatus::Yield: {
                return EFetchResult::Yield;
            }
            case NYql::NUdf::EFetchStatus::Ok: {
                break;
            }
            default:
                MKQL_ENSURE(false, "unreachable");
            }
        }
        if (!Probe_.Finished()) {
            auto result = Probe_.ForEachRow(ctx, [&](NJoinTable::TTuple probeTuple) {
                bool found = false;
                Table_.Lookup(probeTuple, [&](NJoinTable::TTuple matchedBuildTuple) {
                    if constexpr (ContainsRowsFromInnerJoin(Kind)) {
                        consumeOneOrTwoTuples(probeTuple, matchedBuildTuple);
                    }
                    found = true;
                });
                if (!found) {
                    if constexpr (Kind == EJoinKind::Exclusion || Kind == EJoinKind::Left || Kind == EJoinKind::Full) {
                        consumeOneOrTwoTuples(probeTuple, nullptr);
                    }
                    if constexpr (Kind == EJoinKind::LeftOnly) {
                        consumeOneOrTwoTuples(probeTuple);
                    }
                }
                if constexpr (Kind == EJoinKind::LeftSemi) {
                    if (found) {
                        consumeOneOrTwoTuples(probeTuple);
                    }
                }
            });
            switch (result) {
            case NYql::NUdf::EFetchStatus::Finish: {
                int consumedTotal = 0;
                if (Table_.UnusedTrackingOn()) {
                    if constexpr (Kind == EJoinKind::RightSemi) {
                        for (auto& v : Table_.MapView()) {
                            if (v.second.Used) {
                                for (NJoinTable::TTuple used : v.second.Tuples) {

                                    ++consumedTotal;
                                    consumeOneOrTwoTuples(used);
                                }
                            }
                        }
                    }
                    Table_.ForEachUnused([&](NJoinTable::TTuple unused) {
                        if constexpr (Kind == EJoinKind::RightOnly) {
                            ++consumedTotal;
                            consumeOneOrTwoTuples(unused);
                        }
                        if constexpr (Kind == EJoinKind::Exclusion || Kind == EJoinKind::Right ||
                                      Kind == EJoinKind::Full) {
                            ++consumedTotal;
                            consumeOneOrTwoTuples(nullptr, unused);
                        }
                    });
                }
                return consumedTotal == 0 ? EFetchResult::Finish : EFetchResult::One;
            }
            case NYql::NUdf::EFetchStatus::Yield: {
                return EFetchResult::Yield;
            }
            case NYql::NUdf::EFetchStatus::Ok: {
                return EFetchResult::One;
            }
            default:
                MKQL_ENSURE(false, "unreachable");
            }
        }
        return EFetchResult::Finish;
    }

  private:
    const TJoinMetadata Meta_;
    const NUdf::TLoggerPtr Logger_;
    const NUdf::TLogComponentId LogComponent_;

    Source Build_;
    Source Probe_;
    NJoinTable::TStdJoinTable Table_;
};


enum class EIsInMemory : bool {
    Spilled,
    InMemory,
};

template <typename T> [[nodiscard]] T ExtractReadyFuture(NThreading::TFuture<T>&& future) {
    MKQL_ENSURE(future.IsReady(), "no blocking wait in comp nodes");
    return future.ExtractValueSync();
}



template<typename T>
concept JoinMatchFn = std::invocable<T, TSingleTuple> && std::invocable<T, TSides<TSingleTuple>>;

TPackResult GetPage(TFuturePage&& future);

using ProbeSpillingPage = std::optional<TPackResult>;

struct TSpilledBucket : public TSides<TMKQLVector<ISpiller::TKey>> {
    TMKQLVector<ISpiller::TKey> ProbeMatchKeys;
    THolder<NJoinTable::TNeumannJoinTable> ResidentBuild;
    size_t ProbeKeyPages = 0;
};

using PairOfSpilledBuckets = TSides<TBucket>;

bool AllFuturesReady(const auto& futures) {
    return std::ranges::all_of(futures, [&](const auto& future) { return future.IsReady(); });
}

struct TFutureTableData {
    size_t NextPage = 0;
    TMKQLVector<TFuturePage> Futures;
    NThreading::TFuture<void> All;
};

struct TPendingProbeMatchWrite {
    NThreading::TFuture<ISpiller::TKey> Write;
    size_t GridProbeIndex;
};

struct TTableAndSomeData {
    NJoinTable::TNeumannJoinTable Table;
    TMKQLDeque<TFuturePage> Futures;
    TMKQLDeque<TFuturePage> FutureMatchBits;
    TMKQLDeque<size_t> FutureGridProbeIndices;
    TMKQLVector<TPendingProbeMatchWrite> PendingMatchWrites;
    std::optional<TPackResult> CurrentProbePack;
    TMKQLBitMap CurrentMatchBits;
    ui32 ProbeResumeIndex = 0;
    size_t BuildCursor = 0;
    size_t PreservedResumeIndex = 0;
};

namespace NJoinPackedTuples {
template <typename Source> class TInMemoryHashJoin {
  public:
    using TTable = NJoinTable::TNeumannJoinTable;

    static constexpr bool FlushOnYield = false;

    TInMemoryHashJoin(TSides<Source> sources, TComputationContext& ctx, TString componentName,
                    TSides<const NPackedTuple::TTupleLayout*> layouts)
        : Logger_(ctx.MakeLogger())
        , LogComponent_(Logger_->RegisterComponent(componentName))
        , Sources_(std::move(sources))
        , Layouts_(layouts)
        , Table_(Layouts_.Build)
    {}

    EFetchResult MatchRows([[maybe_unused]] TComputationContext& ctx,
                           JoinMatchFun<TSingleTuple> auto consumeOneOrTwoTuples, auto isFull) {
        while (!Sources_.Build.Finished()) {
            FetchResult<IBlockLayoutConverter::TPackResult> var = Sources_.Build.FetchRow();
            switch (AsStatus(var)) {
            case NYql::NUdf::EFetchStatus::Finish: {
                Table_.BuildWith(Flatten(*Layouts_.Build, std::exchange(BuildChunks_, {})));
                break;
            }
            case NYql::NUdf::EFetchStatus::Yield: {
                return EFetchResult::Yield;
            }
            case NYql::NUdf::EFetchStatus::Ok: {
                BuildChunks_.push_back(std::move(GetPayload(var)));
                break;
            }
            default:
                MKQL_ENSURE(false, "unreachable");
            }
        }
        if (Table_.Empty()) {
            return EFetchResult::Finish;
        }

        auto lookupProbeRow = [&](TSingleTuple probeTuple) {
            return Table_.Lookup(probeTuple, BuildCursor_,
                                 [&](TSingleTuple buildTuple) {
                                     consumeOneOrTwoTuples(TSides<TSingleTuple>{.Build = buildTuple, .Probe = probeTuple});
                                 },
                                 isFull);
        };

        if (FetchedPack_.has_value()) {
            ui32 idx = 0;
            for (TSingleTuple probeTuple : *FetchedPack_) {
                if (idx++ < ResumeIndex_) {
                    continue;
                }
                if (!lookupProbeRow(probeTuple)) {
                    ResumeIndex_ = idx - 1;
                    return EFetchResult::One;
                }
                if (isFull()) {
                    ResumeIndex_ = idx;
                    return EFetchResult::One;
                }
            }
            FetchedPack_ = std::nullopt;
            ResumeIndex_ = 0;
        }

        if (!Sources_.Probe.Finished()) {
            FetchResult<IBlockLayoutConverter::TPackResult> var = Sources_.Probe.FetchRow();
            const NKikimr::NMiniKQL::EFetchResult resEnum = AsResult(var);

            if (resEnum == EFetchResult::One) {
                FetchedPack_ = std::move(GetPayload(var));
                ResumeIndex_ = 0;
                ui32 idx = 0;
                for (TSingleTuple probeTuple : *FetchedPack_) {
                    idx++;
                    if (!lookupProbeRow(probeTuple)) {
                        ResumeIndex_ = idx - 1;
                        return EFetchResult::One;
                    }
                    if (isFull()) {
                        ResumeIndex_ = idx;
                        return EFetchResult::One;
                    }
                }
                FetchedPack_ = std::nullopt;
            }

            return resEnum;
        }

        return EFetchResult::Finish;
    }

  private:
    const NUdf::TLoggerPtr Logger_;
    const NUdf::TLogComponentId LogComponent_;
    TSides<Source> Sources_;
    TSides<const NPackedTuple::TTupleLayout*> Layouts_;
    TTable Table_;
    TPackResult BuildData_;
    TMKQLVector<IBlockLayoutConverter::TPackResult> BuildChunks_;
    std::optional<IBlockLayoutConverter::TPackResult> FetchedPack_;
    ui32 ResumeIndex_ = 0;
    size_t BuildCursor_ = 0;
};

inline void ForEachBuildRow(const TPackResult& page, const NPackedTuple::TTupleLayout* layout,
                            bool dropNullKeys, auto addRow) {
    if (dropNullKeys) {
        for (TSingleTuple row : page) {
            if (!layout->HasNullKey(row.PackedData)) {
                addRow(row);
            }
        }
    } else {
        for (TSingleTuple row : page) {
            addRow(row);
        }
    }
}

// Keeps the first row of each key of an ANY input. The rows are split into hash buckets that spill
// like the build side of the join.
template <TSpillerSettings Settings> class TAnyRows {
    struct TRowRef {
        ui32 Page;
        ui32 Row;
    };
    struct TNeverEqual {
        bool operator()(TRowRef, TRowRef) const {
            return false;
        }
    };
    using TKeys = TDqRobinHoodHashSet<TRowRef, TNeverEqual, TMKQLAllocator<char>>;

    struct TFilter {
        std::optional<TKeys> Keys;
        THolder<TBucket> ProbeKeys;
        size_t PageBytes = 0;

        size_t ProbeBytes() const {
            if (!ProbeKeys) {
                return 0;
            }
            return PageBytes + ProbeKeys->BuildingPage.AllocatedBytes() + Keys->GetCapacity() * TKeys::GetCellSize();
        }
    };

  public:
    TAnyRows(const TSides<const NPackedTuple::TTupleLayout*>& layouts, ESide side)
        : Layout_(layouts.SelectSide(side))
        , Filters_(Settings.Buckets)
    {
        if (side == ESide::Probe) {
            KeyLayout_ = NPackedTuple::TTupleLayout::Create(Layout_->KeyColumns);
        }
    }

    bool Partition(auto& source, TBucketsSpiller<Settings>& input, bool canSpill, bool dropNullKeys) {
        for (;;) {
            if (canSpill) {
                const auto result = input.SpillWhile([] { return TlsAllocState->IsMemoryYellowZoneEnabled(); });
                for (int index = 0; index < Settings.Buckets; ++index) {
                    if (input.IsBucketSpilled(index)) {
                        Filters_[index].Keys.reset();
                    }
                }
                if (result == ESpillResult::Spilling) {
                    return false;
                }
            }
            FetchResult<TPackResult> page = source.FetchRow();
            switch (AsStatus(page)) {
            case NYql::NUdf::EFetchStatus::Yield:
                return false;
            case NYql::NUdf::EFetchStatus::Ok:
                ForEachBuildRow(GetPayload(page), Layout_, dropNullKeys, [&](TSingleTuple row) {
                    AddRow(input, row, canSpill);
                });
                break;
            case NYql::NUdf::EFetchStatus::Finish:
                return true;
            }
        }
    }

    const NPackedTuple::TTupleLayout* StoredLayout() const {
        return KeyLayout_ ? KeyLayout_.Get() : Layout_;
    }

    void RestoreProbeKeys(const TPackResult& page) {
        for (TSingleTuple row : page) {
            AcceptProbe(row, nullptr);
        }
    }

    void FilterProbePage(TPackResult& page, TProbeSpiller<Settings>* spiller = nullptr) {
        if (spiller && TlsAllocState->IsMemoryYellowZoneEnabled()) {
            auto largest = std::ranges::max_element(Filters_, {}, &TFilter::ProbeBytes);
            // Evicting a tiny filter can make us buffer a whole page of wide duplicates.
            if (largest->ProbeBytes() >= Settings.BucketSizeBytes) {
                DeferProbe(*spiller, static_cast<int>(largest - Filters_.begin()));
            }
        }
        const size_t width = Layout_->TotalRowSize;
        size_t kept = 0;
        for (TSingleTuple row : page) {
            if (AcceptProbe(row, spiller)) {
                ui8* dst = page.PackedTuples.data() + kept * width;
                if (dst != row.PackedData) {
                    std::memcpy(dst, row.PackedData, width);
                }
                ++kept;
            }
        }
        if (!kept) {
            page.Clear();
        } else {
            page.NTuples = kept;
            page.PackedTuples.resize(kept * width);
        }
    }

    void AddBuildPage(const TPackResult& page) {
        for (TSingleTuple row : page) {
            if (CanMatch(row)) {
                auto& keys = Filters_[Settings.BucketIndex(row)].Keys;
                if (!InsertKey(keys, Unique_, row)) {
                    continue;
                }
                keys->CheckGrow();
            }
            Unique_.BuildingPage.AppendTuple(row, Layout_);
            Unique_.DetatchBuildingPageIfLimitReached<Settings.BucketSizeBytes>();
        }
    }

    void ReleaseBuildPages(TMKQLVector<TPackResult>& pages) {
        Unique_.DetatchBuildingPage();
        std::ranges::move(Unique_.ReleaseInMemoryPages(), std::back_inserter(pages));
    }

  private:
    bool AcceptProbe(TSingleTuple row, TProbeSpiller<Settings>* spiller) {
        const int index = Settings.BucketIndex(row);
        if (spiller && (spiller->IsBucketSpilled(index) || spiller->IsProbeDeferred(index))) {
            spiller->AddRow({.Val = row, .Side = ESide::Probe, .BucketIndex = index});
            return false;
        }
        if (!CanMatch(row)) {
            return true;
        }

        auto& filter = Filters_[index];
        if (!filter.ProbeKeys) {
            filter.ProbeKeys = MakeHolder<TBucket>();
        }
        if (!InsertKey(filter.Keys, *filter.ProbeKeys, row)) {
            return false;
        }
        if (!spiller) {
            filter.Keys->CheckGrow();
        } else if (!TryGrow(*filter.Keys)) {
            DeferProbe(*spiller, index);
            spiller->AddRow({.Val = row, .Side = ESide::Probe, .BucketIndex = index});
            return false;
        }
        filter.ProbeKeys->BuildingPage.AppendTuple(row, KeyLayout_.Get());
        if (filter.ProbeKeys->template DetatchBuildingPageIfLimitReached<Settings.BucketSizeBytes>()) {
            filter.PageBytes += filter.ProbeKeys->InMemoryPages().back().AllocatedBytes();
            if (spiller && TlsAllocState->IsMemoryYellowZoneEnabled()) {
                DeferProbe(*spiller, index);
            }
        }
        return true;
    }

    void DeferProbe(TProbeSpiller<Settings>& spiller, int index) {
        auto& filter = Filters_[index];
        filter.Keys.reset();
        spiller.DeferProbe(index, std::move(filter.ProbeKeys));
        filter.PageBytes = 0;
    }

    static constexpr ui64 InitialKeysCapacity = 64;

    void AddRow(TBucketsSpiller<Settings>& input, TSingleTuple row, bool canSpill) {
        const int index = Settings.BucketIndex(row);
        TBucket& bucket = input.GetBuckets()[index];
        auto& keys = Filters_[index].Keys;
        if (!bucket.IsSpilled() && CanMatch(row)) {
            if (!InsertKey(keys, bucket, row)) {
                return;
            }
            if (!canSpill) {
                keys->CheckGrow();
            } else if (!TryGrow(*keys)) {
                keys.reset();
                bucket.SpilledPages.emplace();
            }
        }
        input.AddRow(row, index);
    }

    bool CanMatch(TSingleTuple row) const {
        return Layout_->KeysEqual(row.PackedData, row.OverflowBegin, row.PackedData, row.OverflowBegin);
    }

    bool InsertKey(std::optional<TKeys>& keys, const TBucket& bucket, TSingleTuple row) const {
        if (!keys) {
            keys.emplace(TNeverEqual{}, InitialKeysCapacity);
        }
        const TRowRef ref{static_cast<ui32>(bucket.InMemoryPages().size()), static_cast<ui32>(bucket.BuildingPage.NTuples)};
        bool isNew = false;
        keys->InsertWithEqual(ref, NPackedTuple::Hash(row.PackedData), isNew, [&](TRowRef stored, TRowRef) {
            const TSingleTuple first = Resolve(bucket, stored);
            return Layout_->KeysEqual(first.PackedData, first.OverflowBegin, row.PackedData, row.OverflowBegin);
        });
        return isNew;
    }

    TSingleTuple Resolve(const TBucket& bucket, TRowRef ref) const {
        const auto& pages = bucket.InMemoryPages();
        const TPackResult& page = ref.Page < pages.size() ? pages[ref.Page] : bucket.BuildingPage;
        return {page.PackedTuples.data() + ref.Row * StoredLayout()->TotalRowSize, page.Overflow.data()};
    }

    static bool TryGrow(TKeys& keys) {
        const ui64 capacity = keys.GetCapacity();
        if (!RHHashTableNeedsGrow(keys.GetSize(), capacity)) {
            return true;
        }
        const ui64 bytes = capacity * CalculateRHHashTableGrowFactor(capacity) * TKeys::GetCellSize();
        const ui64 limit = TlsAllocState->GetLimit();
        if (TlsAllocState->IsMemoryYellowZoneEnabled() || (limit != 0 && TlsAllocState->GetAllocated() + bytes > limit)) {
            return false;
        }
        try {
            keys.CheckGrow();
        } catch (const TMemoryLimitExceededException&) {
            return false;
        }
        return true;
    }

    const NPackedTuple::TTupleLayout* Layout_;
    TMKQLVector<TFilter> Filters_;
    THolder<NPackedTuple::TTupleLayout> KeyLayout_;
    TBucket Unique_;
};

constexpr size_t PrefetchBatchRows = 32;

template <typename Source, TSpillerSettings Settings, TPhysicalJoin Join> class THybridHashJoin {
    struct Logger {
        Logger(TComputationContext& ctx, TString name)
        : Logger_(ctx.MakeLogger())
        , LogComponent_(Logger_->RegisterComponent(name)) {}
        NUdf::TLoggerPtr Logger_;
        NUdf::TLogComponentId LogComponent_ ;

        void LogDebug(TStringRef msg) const {
            UDF_LOG(Logger_, LogComponent_, NYql::NUdf::ELogLevel::Debug, msg);
        }
    };

    using Self = THybridHashJoin<Source, Settings, Join>;

  public:
    using TTable = NJoinTable::TNeumannJoinTable;

    static constexpr bool FlushOnYield = false;

    static constexpr bool IsGrid = Join.IsGrid;

    // Row-preserving side is hashed, so its rows are emitted by scanning the table after the probe is done
    static constexpr bool PreservedRowsInBuildTable() {
        return Join.PreservesRows(ESide::Build);
    }

    static constexpr bool PreservedRowsInProbeStream() {
        return Join.PreservesRows(ESide::Probe);
    }

    // Keep the same per-row representation for keyed and grid joins. A keyed probe page is consumed
    // once, while a grid probe page carries these bits through all spilled build partitions.
    static constexpr bool TracksProbeMatches() {
        return PreservedRowsInProbeStream();
    }

    struct Init {};

    struct FetchingBuild {
        FetchingBuild(Self& self)
            : Build(std::move(self.Sources_).Build())
            , Spiller(self.Spiller_, self.Layouts_.Build, IsGrid ? EBucketAssign::RoundRobin : EBucketAssign::Hash)
        {
            self.Logger_.LogDebug("FetchingBuild stage started");
        }

        Source Build;
        TBucketsSpiller<Settings> Spiller;
        std::optional<TPackResult> Pack;
    };

    struct BuildingInMemoryTable {
        BuildingInMemoryTable(Self& self, TBucketsSpiller<Settings> spiller)
            : Spiller(std::move(spiller))
        {
            for(int index = 0; index < std::ssize(Spiller.GetBuckets()); ++index) {
                ProbeState.Buckets.push_back(TTable{self.Layouts_.Build, PreservedRowsInBuildTable()});
            }
            self.Logger_.LogDebug("BuildingInMemoryTable stage started");
        }

        TBucketsSpiller<Settings> Spiller;
        TProbeSpiller<Settings>::State ProbeState;
    };

    struct Probing {
        Probing(Self& self, TProbeSpiller<Settings>::State&& init)
            : Probe(std::move(self.Sources_).Probe())
            , Spiller(self.Spiller_, self.Layouts_.Probe, std::move(init), self.Any_.Build || self.Any_.Probe)
        {
            if (self.Any_.Probe) {
                self.AnyRows_.emplace(self.Layouts_, ESide::Probe);
            }
            using SpillerType = TProbeSpiller<Settings>;
            int inMemoryBuckets =
                std::accumulate(Spiller.GetState().Buckets.begin(), Spiller.GetState().Buckets.end(), 0,
                                [&](int im, const SpillerType::Bucket& bucket) { return im += !SpillerType::IsBucketSpilled(bucket); });
            int spilledBuckets =
                std::accumulate(Spiller.GetState().Buckets.begin(), Spiller.GetState().Buckets.end(), 0,
                                [&](int spilled, const SpillerType::Bucket& bucket) { return spilled += SpillerType::IsBucketSpilled(bucket); });

            if constexpr (IsGrid) {
                GridProbeBucket = Spiller.FirstSpilledBucket();
            }

            self.Logger_.LogDebug(Sprintf("Probing stage started, in memory buckets: %i, spilled buckets: %i",
                                          inMemoryBuckets, spilledBuckets));
        }

        Source Probe;
        TProbeSpiller<Settings> Spiller;
        std::optional<TPackResult> FetchedPack;
        ui32 ResumeIndex = 0;
        size_t BuildCursor = 0;
        // Cursor of the post-probe scan over preserved rows left in the in-memory tables
        int PreservedBucketIndex = 0;
        size_t PreservedResumeIndex = 0;
        bool ProbeRowMatched = false;
        // Grid only: build table the current probe row stopped at, and the bucket keeping the probe stream
        int GridBuildBucket = 0;
        std::optional<int> GridProbeBucket;
    };

    using DumpedBuckets = std::unordered_map<int, TSpilledBucket>;

    struct DumpRestOfPages {
        DumpRestOfPages(Self& self, std::unordered_map<int, TSpilledBucket>&& base,
                        TMKQLVector<TSpillingPage>&& pages)
            : AlreadyDumped(std::move(base))
            , Pages(std::move(pages))
        {
            const int pageCount = Pages.size();
            StartNextBatch(*self.Spiller_);
            self.Logger_.LogDebug(Sprintf("DumpRestOfPages stage started, page count: %i", pageCount));
        }

        void StartNextBatch(ISpiller& spiller) {
            MKQL_ENSURE(Futures.empty(), "previous spilling batch is not finished");
            MKQL_ENSURE(!Pages.empty(), "no pages to spill");

            const int batchSize = std::min<int>(Settings.SpillingPagesAtTime, Pages.size());
            Futures.reserve(batchSize);
            for (int index = 0; index < batchSize; ++index) {
                auto page = *GetBackOrNull(Pages);
                page.StartSpilling(spiller);
                Futures.push_back(std::move(page));
            }

            NThreading::TWaitGroup<NThreading::TWaitPolicy::TAll> wg;
            for (auto& page : Futures) {
                wg.Add(page.Write);
                if (page.MatchWrite) {
                    wg.Add(*page.MatchWrite);
                }
            }
            All = std::move(wg).Finish();
        }

        DumpedBuckets AlreadyDumped;
        TMKQLVector<TSpillingPage> Pages;
        TMKQLVector<TSpillingPage> Futures;
        NThreading::TFuture<void> All;
    };

    struct PairAndMetadata {
        TSpilledBucket Buckets;
        int BucketIndex;
        // Grid replays the probe stream for every build bucket, so only the last pass may drop the blobs
        bool IsLastPair = false;
        size_t GridProbeCursor = 0;
        std::variant<TFutureTableData, TTableAndSomeData> Table = TFutureTableData{};
    };

    struct JoinPairsOfPartitions {
        JoinPairsOfPartitions(Self& self, std::unordered_map<int, TSpilledBucket>&& pairs)
            : Pairs(std::move(pairs))
        {
            if constexpr (IsGrid) {
                size_t probePages = 0;
                for (const auto& [_, bucket] : Pairs) {
                    probePages += bucket.Probe.size();
                    if constexpr (TracksProbeMatches()) {
                        MKQL_ENSURE(bucket.Probe.size() == bucket.ProbeMatchKeys.size(),
                                    "probe pages and match keys are out of sync");
                    }
                }
                GridProbeKeys.reserve(probePages);
                if constexpr (TracksProbeMatches()) {
                    GridProbeMatchKeys.reserve(probePages);
                }
                // The probe stream sits in one bucket, but that bucket is joined like any other, so
                // move the keys out and share them with every pair.
                for (auto& [_, bucket] : Pairs) {
                    GridProbeKeys.insert(GridProbeKeys.end(), bucket.Probe.begin(), bucket.Probe.end());
                    TMKQLVector<ISpiller::TKey>().swap(bucket.Probe);
                    if constexpr (TracksProbeMatches()) {
                        GridProbeMatchKeys.insert(GridProbeMatchKeys.end(), bucket.ProbeMatchKeys.begin(),
                                                  bucket.ProbeMatchKeys.end());
                        TMKQLVector<ISpiller::TKey>().swap(bucket.ProbeMatchKeys);
                    }
                }
                if constexpr (TracksProbeMatches()) {
                    MKQL_ENSURE(GridProbeKeys.size() == GridProbeMatchKeys.size(),
                                "probe pages and match keys are out of sync");
                }
            }
            if (self.Any_.Probe) {
                for (const auto& [index, pair] : Pairs) {
                    if (pair.ResidentBuild) {
                        Deferred.push_back(index);
                    }
                }
            }
            self.Logger_.LogDebug(Sprintf("JoinPairsOfPartitions stage started, partitions count: %i",
                                          static_cast<int>(Pairs.size())));
        }

        std::unordered_map<int, TSpilledBucket> Pairs;
        TMKQLVector<int> Deferred;
        std::optional<PairAndMetadata> SelectedPair;
        TMKQLVector<ISpiller::TKey> GridProbeKeys;
        TMKQLVector<ISpiller::TKey> GridProbeMatchKeys;
    };

    class Sources {
      public:
        Sources(TSides<Source> data) {
            for(ESide side: EachSide) { 
                Data_.SelectSide(side).emplace(std::move(data.SelectSide(side))); 
            }
        }

        Source Build() && {
            MKQL_ENSURE(Data_.Build, "trying to clone Source");
            return std::move(*Data_.Build);
        }

        Source Probe() && {
            MKQL_ENSURE(Data_.Probe, "trying to clone Source");
            return std::move(*Data_.Probe);
        }

      private:
        TSides<std::optional<Source>> Data_;
    };

    THybridHashJoin(TSides<Source> sources, TComputationContext& ctx, TString componentName,
                    TSides<const NPackedTuple::TTupleLayout*> layouts, TSides<bool> any,
                    bool needsBuildKeyNullCheck, std::optional<TMarkJoinKeys> markKeys = std::nullopt)
        : Logger_(ctx, componentName)
        , Layouts_(layouts)
        , Any_(any)
        , DropNullKeyBuildRows_(!PreservedRowsInBuildTable() && !Join.Mark && needsBuildKeyNullCheck)
        , Spiller_(ctx.SpillerFactory ? ctx.SpillerFactory->CreateSpiller() : nullptr)
        , Sources_(std::move(sources))
    {
        MKQL_ENSURE(!IsGrid || (!Any_.Build && !Any_.Probe), "ANY join requires equality keys");
        MKQL_ENSURE(Join.Mark == markKeys.has_value(), "mark keys must be set only for a mark join");
        if constexpr (Join.Mark) {
            Mark_.emplace(Spiller_, layouts, std::move(*markKeys));
        }
    }

    struct Finish {};

    bool SkipsProbeRow(TSingleTuple tuple) {
        if constexpr (Join.Mark) {
            return Mark_->SkipsProbeRow(tuple);
        }
        return false;
    }

    void PrepareRows(TPackResult& pack, ESide side) {
        if constexpr (Join.Mark) {
            Mark_->Prepare(pack, side);
        }
    }

    void AddBuildTable(int bucket, const TTable& table) {
        if constexpr (Join.Mark) {
            Mark_->AddBuildTable(bucket, table);
        }
    }

    void ReleaseMarkGroups() {
        if constexpr (Join.Mark) {
            Mark_->ReleaseGroups();
        }
    }

    FetchResult<TPackResult> FetchBuild(FetchingBuild& state) {
        if (!Any_.Build) {
            return state.Build.FetchRow();
        }
        if (!AnyRows_) {
            AnyRows_.emplace(Layouts_, ESide::Build);
        }
        if (!AnyRows_->Partition(state.Build, state.Spiller, !!Spiller_, DropNullKeyBuildRows_)) {
            return Yield{};
        }
        AnyRows_.reset();
        return NMiniKQL::Finish{};
    }

    void StartBuildReads(TFutureTableData& data, const TMKQLVector<ISpiller::TKey>& pages) {
        const size_t end = Any_.Build
            ? std::min(pages.size(), data.NextPage + Settings.SpillingPagesAtTime)
            : pages.size();
        data.Futures.clear();
        while (data.NextPage < end) {
            data.Futures.push_back(Spiller_->Extract(pages[data.NextPage++]));
        }
        data.All = NThreading::WaitAll(data.Futures);
    }

    EFetchResult WaitWhileSpilling() {
        return EFetchResult::Yield;
    }

    TPackResult GetPage(TFuturePage&& future, const NPackedTuple::TTupleLayout* layout) {
        std::optional<NYql::TChunkedBuffer> buff = ExtractReadyFuture(std::move(future));
        MKQL_ENSURE(buff.has_value(), "corrupted extract key?");
        return Parse(std::move(*buff), layout);
    }

    void StartProbeReplay(PairAndMetadata& pair, TTable&& table) {
        pair.Table = TTableAndSomeData{.Table = std::move(table), .Futures = {}};
        if constexpr (TracksProbeMatches() && !IsGrid) {
            MKQL_ENSURE(pair.Buckets.ProbeMatchKeys.size() == (Any_.Probe ? 0 : pair.Buckets.Probe.size()),
                        "probe pages and match keys are out of sync");
        }
        if (Any_.Probe) {
            std::ranges::reverse(pair.Buckets.Probe);
            AnyRows_.emplace(Layouts_, ESide::Probe);
        }
    }

    // Joins one probe row with every in-memory build table, then stores it for the spilled ones.
    // Returns false when the output filled up: GridBuildBucket and BuildCursor point at the table and
    // the build row to continue this probe row from.
    bool MatchGridRowInMemory(Probing& state, TSingleTuple probeRow, auto lookupToTable, auto finishProbeRow,
                              auto isFull) {
        auto& buckets = state.Spiller.GetState().Buckets;
        for (; state.GridBuildBucket < std::ssize(buckets); ++state.GridBuildBucket) {
            TTable* table = std::get_if<TTable>(&buckets[state.GridBuildBucket]);
            if (!table || table->Empty()) {
                continue;
            }
            if (!lookupToTable(*table, probeRow, state.BuildCursor, state.ProbeRowMatched)) {
                return false;
            }
            if (isFull()) {
                ++state.GridBuildBucket;
                return false;
            }
        }
        state.GridBuildBucket = 0;
        if (state.GridProbeBucket) {
            if constexpr (TracksProbeMatches()) {
                state.Spiller.AddRow({.Val = probeRow, .Side = ESide::Probe, .BucketIndex = *state.GridProbeBucket},
                                     state.ProbeRowMatched);
            } else {
                state.Spiller.AddRow({.Val = probeRow, .Side = ESide::Probe, .BucketIndex = *state.GridProbeBucket});
            }
        } else {
            finishProbeRow(probeRow, state.ProbeRowMatched);
        }
        return true;
    }

    EFetchResult MatchRows(TComputationContext& ctx, auto consume, auto isFull,
                           TPackedTuplePairFilter* filter = nullptr,
                           TBlockPairFilter* blockFilter = nullptr) {
        if (blockFilter) {
            return MatchRowsImpl<false, true>(ctx, consume, isFull, nullptr, blockFilter);
        }
        return filter ? MatchRowsImpl<true, false>(ctx, consume, isFull, filter, nullptr)
                      : MatchRowsImpl<false, false>(ctx, consume, isFull, nullptr, nullptr);
    }

    template <bool HasFilter, bool HasBlockFilter>
    EFetchResult MatchRowsImpl([[maybe_unused]] TComputationContext& ctx, auto consume, auto isFull,
                               [[maybe_unused]] TPackedTuplePairFilter* filter,
                               [[maybe_unused]] TBlockPairFilter* blockFilter) {
        auto notEnoughMemory = [hasSpiller = !!Spiller_] {
            return hasSpiller && TlsAllocState->IsMemoryYellowZoneEnabled();
        };
        auto finishProbeRow = [&](TSingleTuple probeRow, bool found) {
            if constexpr (Join.Mark) {
                if (found) {
                    consume(probeRow, EMarkValue::True);
                } else if (const std::optional<EMarkValue> mark = Mark_->Unmatched(probeRow)) {
                    consume(probeRow, *mark);
                }
            } else if constexpr (PreservedRowsInProbeStream() && Join.Kind == EJoinKind::LeftSemi) {
                if (found) {
                    consume(probeRow, ESide::Probe);
                }
            } else if constexpr (PreservedRowsInProbeStream()) {
                if (!found) {
                    consume(probeRow, ESide::Probe);
                }
            }
        };
        auto lookupToTable = [&](TTable& table, TSingleTuple probeRow, size_t& buildCursor, bool& found) {
            if constexpr (Join.Mark) {
                if (!Mark_->NeedsLookup(probeRow)) {
                    return true;
                }
            }
            if constexpr (HasFilter) {
                filter->StartProbeRow(probeRow);
            }
            auto onMatch = [&](TSingleTuple tableMatch) {
                if constexpr (HasFilter) {
                    if (!filter->PairPasses(tableMatch)) {
                        return;
                    }
                }
                found = true;
                table.MarkUsed(tableMatch);
                if constexpr (Join.Kind == EJoinKind::Inner || Join.Kind == EJoinKind::Left ||
                              Join.Kind == EJoinKind::Full || Join.Kind == EJoinKind::Cross) {
                    consume(TSides<TSingleTuple>{.Build = tableMatch, .Probe = probeRow});
                }
            };
            if constexpr (IsGrid) {
                if (!table.ForEachFrom(buildCursor, onMatch, isFull)) {
                    return false;
                }
                buildCursor = 0;
            } else if constexpr (SemiOrOnlyJoin(Join.Kind) && !PreservedRowsInBuildTable()) {
                found = table.LookupAny(probeRow, [&](TSingleTuple tableMatch) {
                    if constexpr (HasFilter) {
                        return filter->PairPasses(tableMatch);
                    }
                    return true;
                });
            } else {
                if (!table.Lookup(probeRow, buildCursor, onMatch, isFull)) {
                    return false;
                }
            }
            return true;
        };
        struct TPendingCandidate {
            TSingleTuple ProbeRow;
            TSingleTuple BuildRow;
            TTable* Table;
            ui32 ProbeIdx;
        };
        struct TPendingProbe {
            TSingleTuple ProbeRow;
            bool Matched = false;
            bool Finished = false;
            bool EmitFinish = false;
            bool* ExternalMatched = nullptr;
            i32 MatchBitIndex = -1;
        };
        TVector<TPendingCandidate> pendingCandidates;
        TVector<TPendingProbe> pendingProbes;
        TVector<TBlockFilterPair> batchPairs;
        auto flushBlockBatch = [&](auto&& onMatchBit) {
            if constexpr (HasBlockFilter) {
                if (!pendingCandidates.empty()) {
                    batchPairs.clear();
                    batchPairs.reserve(pendingCandidates.size());
                    for (const auto& c : pendingCandidates) {
                        batchPairs.push_back({.Probe = c.ProbeRow, .Build = c.BuildRow});
                    }
                    const auto& mask = blockFilter->EvalBatch(batchPairs);
                    for (size_t i = 0; i < pendingCandidates.size(); ++i) {
                        if (!mask[i]) {
                            continue;
                        }
                        const auto& c = pendingCandidates[i];
                        auto& p = pendingProbes[c.ProbeIdx];
                        if constexpr (SemiOrOnlyJoin(Join.Kind) && !PreservedRowsInBuildTable()) {
                            p.Matched = true;
                        } else {
                            p.Matched = true;
                            c.Table->MarkUsed(c.BuildRow);
                            if constexpr (Join.Kind == EJoinKind::Inner || Join.Kind == EJoinKind::Left ||
                                          Join.Kind == EJoinKind::Full || Join.Kind == EJoinKind::Cross) {
                                consume(TSides<TSingleTuple>{.Build = c.BuildRow, .Probe = c.ProbeRow});
                            }
                        }
                    }
                    pendingCandidates.clear();
                }
                for (auto& p : pendingProbes) {
                    if (p.ExternalMatched) {
                        *p.ExternalMatched = p.Matched;
                    }
                    if (p.MatchBitIndex >= 0) {
                        onMatchBit(static_cast<ui32>(p.MatchBitIndex), p.Matched);
                    }
                    if (p.Finished && p.EmitFinish) {
                        finishProbeRow(p.ProbeRow, p.Matched);
                    }
                }
                pendingProbes.clear();
            }
        };
        auto noMatchBit = [](ui32, bool) {};
        if constexpr (Join.Mark) {
            if (notEnoughMemory() && Mark_->SpillWhile(notEnoughMemory) == ESpillResult::Spilling) {
                return WaitWhileSpilling();
            }
        }
        if (std::get_if<Init>(&State_)) {
            State_ = FetchingBuild{*this};
        } else if (auto* s = std::get_if<FetchingBuild>(&State_)) {
            FetchingBuild& state = *s;
            if (!state.Pack.has_value()) {
                FetchResult<TPackResult> var = FetchBuild(state);
                NYql::NUdf::EFetchStatus status = AsStatus(var);
                if (status == NYql::NUdf::EFetchStatus::Yield) {
                    return EFetchResult::Yield;
                } else if (status == NYql::NUdf::EFetchStatus::Ok) {
                    state.Pack = std::move(GetPayload(var));
                    PrepareRows(*state.Pack, ESide::Build);
                } else {
                    MKQL_ENSURE(status == NYql::NUdf::EFetchStatus::Finish, "unhandled status");
                    MKQL_ENSURE(state.Build.Finished(), "sanity check");
                    State_ = BuildingInMemoryTable{*this, std::move(state.Spiller)};
                }
            } else {
                ESpillResult res = state.Spiller.SpillWhile(notEnoughMemory);
                switch (res) {
                case Spilling:
                    return WaitWhileSpilling();
                case FinishedSpilling:
                    break;
                case DontHavePages:{
                    break;
                }
                }
                ForEachBuildRow(*state.Pack, Layouts_.Build, DropNullKeyBuildRows_, [&](TSingleTuple tuple) {
                    state.Spiller.AddRow(tuple);
                    if constexpr (Join.Mark) {
                        Mark_->AddBuildRow(tuple);
                    }
                });
                state.Pack = std::nullopt;
            }
        } else if (auto* s = std::get_if<BuildingInMemoryTable>(&State_)) {
            BuildingInMemoryTable& state = *s;
            ESpillResult res = state.Spiller.SpillWhile(notEnoughMemory);
            switch (res) {
                case Spilling:
                    return WaitWhileSpilling();
                case FinishedSpilling:
                    break;
                case DontHavePages:
                    break;
            }
            std::optional<int> smallestBucket = std::nullopt;
            for (int index = 0; index < std::ssize(state.Spiller.GetBuckets()); ++index) {
                TBucket& bucket = state.Spiller.GetBuckets()[index];
                bucket.DetatchBuildingPage();
                if (!bucket.Empty() && !bucket.IsSpilled()) {
                    if (!smallestBucket || state.Spiller.GetBuckets()[*smallestBucket].InMemoryPages().size() > bucket.InMemoryPages().size()) {
                        smallestBucket = index;
                    }
                }
            }
            if (!smallestBucket) {
                for(int index = 0; index < std::ssize(state.Spiller.GetBuckets()); ++index) {
                    TBucket& bucket = state.Spiller.GetBuckets()[index];
                    typename TProbeSpiller<Settings>::Bucket& probeBucket = state.ProbeState.Buckets[index];
                    if (!bucket.Empty()) {
                        TTable* table = std::get_if<TTable>(&probeBucket);
                        MKQL_ENSURE(table && table->Empty(), "sanity check");
                        MKQL_ENSURE(bucket.IsSpilled(), "only spilled buckets are left after building in-memory tables");
                        TSides<TBucket> thisBucket;
                        thisBucket.Build = std::move(bucket);
                        thisBucket.Probe.SpilledPages.emplace();
                        probeBucket = std::move(thisBucket);
                    }
                }
                State_ = Probing{*this, std::move(state.ProbeState)};
            } else {
                TTable* table = std::get_if<TTable>(&state.ProbeState.Buckets[*smallestBucket]);
                MKQL_ENSURE(table, "sanity check");
                TBucket& buildBucket = state.Spiller.GetBuckets()[*smallestBucket];

                table->BuildWith(Flatten(*Layouts_.Build, buildBucket.ReleaseInMemoryPages()));
                AddBuildTable(*smallestBucket, *table);
                MKQL_ENSURE(state.Spiller.GetBuckets()[*smallestBucket].Empty(), "this bucket should be empty now");
            }

        } else if (auto* s = std::get_if<Probing>(&State_)) {
            Probing& state = *s;
            if (!state.FetchedPack.has_value()) {
                auto var = state.Probe.FetchRow();
                NYql::NUdf::EFetchStatus status = AsStatus(var);
                if (status == NYql::NUdf::EFetchStatus::Yield) {
                    return EFetchResult::Yield;
                } else if (status == NYql::NUdf::EFetchStatus::Ok) {
                    state.FetchedPack = std::move(GetPayload(var));
                    if (AnyRows_) {
                        AnyRows_->FilterProbePage(*state.FetchedPack, Spiller_ ? &state.Spiller : nullptr);
                    }
                    PrepareRows(*state.FetchedPack, ESide::Probe);
                } else {
                    MKQL_ENSURE(status == NYql::NUdf::EFetchStatus::Finish, "unexpected enum");
                    AnyRows_.reset();
                    ReleaseMarkGroups();
                    if constexpr (PreservedRowsInBuildTable()) {
                        if (!EmitPreservedBuildRowsFromInMemoryBuckets(state.Spiller, state.PreservedBucketIndex,
                                                                       state.PreservedResumeIndex, consume, isFull)) {
                            return EFetchResult::One;
                        }
                    }
                    std::unordered_map<int, TSpilledBucket> alreadyDumped;
                    TMKQLVector<TSpillingPage> pages;
                    state.Spiller.FlushBuildingPages();
                    for (int index = 0; index < std::ssize(state.Spiller.GetState().Buckets); ++index) {
                        if (state.Spiller.IsBucketSpilled(index)) {
                            TSides<TBucket>& thisPair =
                                *std::get_if<TSides<TBucket>>(&state.Spiller.GetState().Buckets[index]);
                            for (ESide side : EachSide) {
                                TBucket& bucket = thisPair.SelectSide(side);
                                alreadyDumped[index].SelectSide(side) = std::move(*bucket.SpilledPages);
                                bucket.SpilledPages = std::nullopt;
                            }
                            alreadyDumped[index].ProbeMatchKeys =
                                std::move(state.Spiller.GetState().ProbeMatchKeys[index]);
                        } else if (state.Spiller.IsProbeDeferred(index)) {
                            auto& pair = alreadyDumped[index];
                            auto& pending = state.Spiller.GetState().Deferred[index];
                            auto& table = std::get<TTable>(state.Spiller.GetState().Buckets[index]);
                            pair.ResidentBuild = MakeHolder<TTable>(std::move(table));
                            pair.Probe = std::move(*pending.Rows->SpilledPages);
                            pair.ProbeKeyPages = pending.KeyPages;
                        }
                    }
                    for (auto& page : state.Spiller.GetState().InMemoryPages) {
                        pages.push_back(std::move(page));
                    }
                    state.Spiller.GetState().InMemoryPages.clear();
                    state.Spiller.GetState().InMemoryPages.shrink_to_fit();
                    if (pages.empty()) {
                        if (alreadyDumped.empty()) {
                            State_ = Finish{};
                        } else {
                            State_ = JoinPairsOfPartitions{*this, std::move(alreadyDumped)};
                        }
                    } else {

                        MKQL_ENSURE(!alreadyDumped.empty(), "0 dumped buckets but have some parts in memory?");
                        State_ = DumpRestOfPages{*this, std::move(alreadyDumped), std::move(pages)};
                    }
                }
            } else {
                switch (state.Spiller.SpillWhile(notEnoughMemory)) {
                case Spilling:
                    return WaitWhileSpilling();
                case FinishedSpilling:
                    break;
                case DontHavePages: {
                    break;
                }
                default:
                    MKQL_ENSURE(false, "unhandled ESpillResult case");
                }
                ui32 idx = 0;
                const TPackResult& fetchedPack = *state.FetchedPack;
                const size_t packWidth = fetchedPack.NTuples ? fetchedPack.PackedTuples.size() / fetchedPack.NTuples : 0;
                std::array<const TTable*, PrefetchBatchRows> batchTables;
                ui32 batchEnd = 0;
                auto prefetchBatch = [&](ui32 first) {
                    const ui32 count = std::min<ui32>(PrefetchBatchRows, fetchedPack.NTuples - first);
                    const ui8* rows[PrefetchBatchRows];
                    for (ui32 i = 0; i < count; ++i) {
                        const TSingleTuple ahead{fetchedPack.PackedTuples.data() + packWidth * (first + i),
                                                 fetchedPack.Overflow.data()};
                        rows[i] = ahead.PackedData;
                        batchTables[i] = std::get_if<TTable>(&state.Spiller.GetState().Buckets[Settings.BucketIndex(ahead)]);
                        if (batchTables[i]) {
                            batchTables[i]->PrefetchDirectory(rows[i]);
                        }
                    }
                    for (ui32 i = 0; i < count; ++i) {
                        if (batchTables[i]) {
                            batchTables[i]->PrefetchBuffer(rows[i]);
                        }
                    }
                    for (ui32 i = 0; i < count; ++i) {
                        if (batchTables[i]) {
                            batchTables[i]->PrefetchTuple(rows[i]);
                        }
                    }
                    batchEnd = first + count;
                };
                for (TSingleTuple tuple : fetchedPack) {
                    if (idx++ < state.ResumeIndex) {
                        continue;
                    }
                    if constexpr (!IsGrid) {
                        if (idx > batchEnd) {
                            prefetchBatch(idx - 1);
                        }
                    }
                    if constexpr (HasBlockFilter) {
                        if constexpr (IsGrid) {
                            auto& buckets = state.Spiller.GetState().Buckets;
                            const bool hasSpilledGrid = state.GridProbeBucket.has_value();
                            ui32 probeIdx = static_cast<ui32>(pendingProbes.size());
                            pendingProbes.push_back({.ProbeRow = tuple,
                                                     .Matched = state.ProbeRowMatched,
                                                     .Finished = false,
                                                     .EmitFinish = !hasSpilledGrid});
                            for (; state.GridBuildBucket < std::ssize(buckets); ++state.GridBuildBucket) {
                                TTable* table = std::get_if<TTable>(&buckets[state.GridBuildBucket]);
                                if (!table || table->Empty()) {
                                    continue;
                                }
                                if constexpr (Join.Mark) {
                                    if (!Mark_->NeedsLookup(tuple)) {
                                        continue;
                                    }
                                }
                                while (true) {
                                    auto collect = [&](TSingleTuple buildMatch) {
                                        pendingCandidates.push_back(
                                            {.ProbeRow = tuple, .BuildRow = buildMatch, .Table = table, .ProbeIdx = probeIdx});
                                    };
                                    auto batchFull = [&]() { return pendingCandidates.size() >= BlockFilterBatchSize; };
                                    if (table->ForEachFrom(state.BuildCursor, collect, batchFull)) {
                                        state.BuildCursor = 0;
                                        break;
                                    }
                                    pendingProbes[probeIdx].ExternalMatched = &state.ProbeRowMatched;
                                    flushBlockBatch(noMatchBit);
                                    if (isFull()) {
                                        state.ResumeIndex = idx - 1;
                                        return EFetchResult::One;
                                    }
                                    probeIdx = static_cast<ui32>(pendingProbes.size());
                                    pendingProbes.push_back({.ProbeRow = tuple,
                                                             .Matched = state.ProbeRowMatched,
                                                             .Finished = false,
                                                             .EmitFinish = !hasSpilledGrid});
                                }
                            }
                            state.GridBuildBucket = 0;
                            if (hasSpilledGrid) {
                                if constexpr (TracksProbeMatches()) {
                                    pendingProbes[probeIdx].ExternalMatched = &state.ProbeRowMatched;
                                    flushBlockBatch(noMatchBit);
                                    state.Spiller.AddRow(
                                        {.Val = tuple, .Side = ESide::Probe, .BucketIndex = *state.GridProbeBucket},
                                        state.ProbeRowMatched);
                                } else {
                                    pendingProbes[probeIdx].Finished = true;
                                    state.Spiller.AddRow(
                                        {.Val = tuple, .Side = ESide::Probe, .BucketIndex = *state.GridProbeBucket});
                                }
                            } else {
                                pendingProbes[probeIdx].Finished = true;
                            }
                            state.ProbeRowMatched = false;
                        } else if (SkipsProbeRow(tuple)) {
                            pendingProbes.push_back(
                                {.ProbeRow = tuple, .Matched = false, .Finished = true, .EmitFinish = true});
                        } else {
                            int bucketIndex = Settings.BucketIndex(tuple);
                            bool thisBucketSpilled = state.Spiller.IsBucketSpilled(bucketIndex);
                            if (thisBucketSpilled) {
                                if constexpr (TracksProbeMatches()) {
                                    state.Spiller.AddRow(
                                        {.Val = tuple, .Side = ESide::Probe, .BucketIndex = bucketIndex},
                                        state.ProbeRowMatched);
                                } else {
                                    state.Spiller.AddRow(
                                        {.Val = tuple, .Side = ESide::Probe, .BucketIndex = bucketIndex});
                                }
                            } else {
                                TTable* thisTable = std::get_if<TTable>(&state.Spiller.GetState().Buckets[bucketIndex]);
                                MKQL_ENSURE(thisTable, "sanity check");
                                bool needsLookup = true;
                                if constexpr (Join.Mark) {
                                    needsLookup = Mark_->NeedsLookup(tuple);
                                }
                                if (!needsLookup) {
                                    pendingProbes.push_back(
                                        {.ProbeRow = tuple, .Matched = false, .Finished = true, .EmitFinish = true});
                                } else {
                                    while (true) {
                                        const ui32 probeIdx = static_cast<ui32>(pendingProbes.size());
                                        pendingProbes.push_back({.ProbeRow = tuple,
                                                                 .Matched = state.ProbeRowMatched,
                                                                 .Finished = false,
                                                                 .EmitFinish = true});
                                        auto collect = [&](TSingleTuple buildMatch) {
                                            pendingCandidates.push_back({.ProbeRow = tuple,
                                                                         .BuildRow = buildMatch,
                                                                         .Table = thisTable,
                                                                         .ProbeIdx = probeIdx});
                                        };
                                        auto batchFull = [&]() {
                                            return pendingCandidates.size() >= BlockFilterBatchSize;
                                        };
                                        if (thisTable->Lookup(tuple, state.BuildCursor, collect, batchFull)) {
                                            pendingProbes[probeIdx].Finished = true;
                                            state.ProbeRowMatched = false;
                                            break;
                                        }
                                        pendingProbes[probeIdx].ExternalMatched = &state.ProbeRowMatched;
                                        flushBlockBatch(noMatchBit);
                                        if constexpr (SemiOrOnlyJoin(Join.Kind) && !PreservedRowsInBuildTable()) {
                                            if (state.ProbeRowMatched) {
                                                state.BuildCursor = 0;
                                                finishProbeRow(tuple, true);
                                                state.ProbeRowMatched = false;
                                                break;
                                            }
                                        }
                                        if (isFull()) {
                                            state.ResumeIndex = idx - 1;
                                            return EFetchResult::One;
                                        }
                                    }
                                }
                            }
                            state.ProbeRowMatched = false;
                        }
                        if (pendingProbes.size() >= BlockFilterBatchSize || isFull()) {
                            flushBlockBatch(noMatchBit);
                            if (isFull()) {
                                state.ResumeIndex = idx;
                                return EFetchResult::One;
                            }
                        }
                    } else {
                        if constexpr (IsGrid) {
                            if (!MatchGridRowInMemory(state, tuple, lookupToTable, finishProbeRow, isFull)) {
                                state.ResumeIndex = idx - 1;
                                return EFetchResult::One;
                            }
                        } else if (SkipsProbeRow(tuple)) {
                            finishProbeRow(tuple, false);
                        } else {
                            int bucketIndex = Settings.BucketIndex(tuple);
                            bool thisBucketSpilled = state.Spiller.IsBucketSpilled(bucketIndex);
                            if (thisBucketSpilled) {
                                if constexpr (TracksProbeMatches()) {
                                    state.Spiller.AddRow(
                                        {.Val = tuple, .Side = ESide::Probe, .BucketIndex = bucketIndex},
                                        state.ProbeRowMatched);
                                } else {
                                    state.Spiller.AddRow(
                                        {.Val = tuple, .Side = ESide::Probe, .BucketIndex = bucketIndex});
                                }
                            } else {
                                TTable* thisTable = std::get_if<TTable>(&state.Spiller.GetState().Buckets[bucketIndex]);
                                MKQL_ENSURE(thisTable, "sanity check");
                                if (!lookupToTable(*thisTable, tuple, state.BuildCursor, state.ProbeRowMatched)) {
                                    state.ResumeIndex = idx - 1;
                                    return EFetchResult::One;
                                }
                                finishProbeRow(tuple, state.ProbeRowMatched);
                            }
                        }
                        state.ProbeRowMatched = false;
                        if (isFull()) {
                            state.ResumeIndex = idx;
                            return EFetchResult::One;
                        }
                    }
                }
                flushBlockBatch(noMatchBit);
                state.FetchedPack = std::nullopt;
                state.ResumeIndex = 0;
            }
        } else if (auto* s = std::get_if<DumpRestOfPages>(&State_)) {
            DumpRestOfPages& state = *s;
            if (state.All.IsReady()) {
                for (auto& page : state.Futures) {
                    auto it = state.AlreadyDumped.find(page.BucketIndex);
                    MKQL_ENSURE(it != state.AlreadyDumped.end(), "bucket with this index is processed already");
                    const ISpiller::TKey key = ExtractReadyFuture(std::move(page.Write));
                    it->second.SelectSide(page.Side).push_back(key);
                    if (page.MatchWrite) {
                        MKQL_ENSURE(page.Side == ESide::Probe, "build page has probe match state");
                        it->second.ProbeMatchKeys.push_back(ExtractReadyFuture(std::move(*page.MatchWrite)));
                    }
                }
                state.Futures.clear();
                if (state.Pages.empty()) {
                    State_ = JoinPairsOfPartitions{*this, std::move(state.AlreadyDumped)};
                } else {
                    state.StartNextBatch(*Spiller_);
                }

            } else {
                return WaitWhileSpilling();
            }
        } else if (auto* s = std::get_if<JoinPairsOfPartitions>(&State_)) {
            // TODO: Implement repartitioning logic here to handle cases where a single partition is too large and may cause out-of-memory (OOM) errors.
            JoinPairsOfPartitions& state = *s;
            if (!state.SelectedPair.has_value()) {
                if (!state.Pairs.empty()) {
                    auto bucket = state.Deferred.empty() ? state.Pairs.extract(state.Pairs.begin())
                                                         : state.Pairs.extract(*GetBackOrNull(state.Deferred));
                    state.SelectedPair =
                        PairAndMetadata{.Buckets = std::move(bucket.mapped()), .BucketIndex = bucket.key(),
                                        .IsLastPair = state.Pairs.empty()};
                    if constexpr (IsGrid) {
                        state.SelectedPair->GridProbeCursor = state.GridProbeKeys.size();
                    }
                    auto& pair = *state.SelectedPair;
                    if (pair.Buckets.ResidentBuild) {
                        StartProbeReplay(pair, std::move(*pair.Buckets.ResidentBuild));
                    } else {
                        if (Any_.Build) {
                            AnyRows_.emplace(Layouts_, ESide::Build);
                        }
                        StartBuildReads(std::get<TFutureTableData>(pair.Table), pair.Buckets.Build);
                    }
                } else {
                    State_ = Finish{};
                }
            } else {
                TMKQLVector<ISpiller::TKey>& currentProbe = state.SelectedPair->Buckets.Probe;
                TMKQLVector<ISpiller::TKey>& currentMatchKeys = state.SelectedPair->Buckets.ProbeMatchKeys;
                if (auto* tdata = std::get_if<TFutureTableData>(&state.SelectedPair->Table)) {
                    if (tdata->All.IsReady()) {
                        TMKQLVector<TPackResult> vec;
                        if (Any_.Build) {
                            for (auto& future : tdata->Futures) {
                                AnyRows_->AddBuildPage(GetPage(std::move(future), Layouts_.Build));
                            }
                            if (tdata->NextPage < state.SelectedPair->Buckets.Build.size()) {
                                StartBuildReads(*tdata, state.SelectedPair->Buckets.Build);
                                return EFetchResult::One;
                            }
                            AnyRows_->ReleaseBuildPages(vec);
                            AnyRows_.reset();
                        } else {
                            for (auto& future : tdata->Futures) {
                                vec.push_back(GetPage(std::move(future), Layouts_.Build));
                            }
                        }
                        NJoinTable::TNeumannJoinTable table{Layouts_.Build, PreservedRowsInBuildTable()};
                        table.BuildWith(Flatten(*Layouts_.Build, vec));
                        AddBuildTable(state.SelectedPair->BucketIndex, table);
                        StartProbeReplay(*state.SelectedPair, std::move(table));
                    } else {
                        return WaitWhileSpilling();
                    }
                } else {
                    auto* table = std::get_if<TTableAndSomeData>(&state.SelectedPair->Table);
                    MKQL_ENSURE(table, "sanity check");
                    const bool keepProbeBlobs = IsGrid && !state.SelectedPair->IsLastPair;
                    const bool lastProbePass = !IsGrid || state.SelectedPair->IsLastPair;
                    constexpr int MinFuturesInBuffer = 10;
                    if constexpr (TracksProbeMatches() && IsGrid) {
                        for (auto it = table->PendingMatchWrites.begin();
                             it != table->PendingMatchWrites.end();) {
                            if (it->Write.IsReady()) {
                                state.GridProbeMatchKeys[it->GridProbeIndex] =
                                    ExtractReadyFuture(std::move(it->Write));
                                it = table->PendingMatchWrites.erase(it);
                            } else {
                                ++it;
                            }
                        }
                        if (table->PendingMatchWrites.size() >= Settings.SpillingPagesAtTime) {
                            return WaitWhileSpilling();
                        }
                    }
                    const auto probePagesLeft = [&]() {
                        if constexpr (IsGrid) {
                            return state.SelectedPair->GridProbeCursor;
                        } else {
                            return currentProbe.size();
                        }
                    };
                    while (table->Futures.size() < MinFuturesInBuffer && probePagesLeft() != 0) {
                        ISpiller::TKey key;
                        std::optional<ISpiller::TKey> matchKey;
                        if constexpr (IsGrid) {
                            const size_t pageIndex = --state.SelectedPair->GridProbeCursor;
                            key = state.GridProbeKeys[pageIndex];
                            if constexpr (TracksProbeMatches()) {
                                matchKey = state.GridProbeMatchKeys[pageIndex];
                                table->FutureGridProbeIndices.push_back(pageIndex);
                            }
                        } else {
                            key = *GetBackOrNull(currentProbe);
                            if constexpr (TracksProbeMatches()) {
                                matchKey = GetBackOrNull(currentMatchKeys);
                            }
                        }
                        table->Futures.push_back(keepProbeBlobs ? Spiller_->Get(key) : Spiller_->Extract(key));
                        if constexpr (TracksProbeMatches()) {
                            if (matchKey) {
                                table->FutureMatchBits.push_back(Spiller_->Extract(*matchKey));
                            }
                        }
                    }
                    if (table->CurrentProbePack.has_value()) {
                        ui32 idx = 0;
                        for (TSingleTuple probeTuple : *table->CurrentProbePack) {
                            if (idx++ < table->ProbeResumeIndex) {
                                continue;
                            }
                            bool matched = false;
                            if constexpr (TracksProbeMatches()) {
                                MKQL_ENSURE(!table->CurrentMatchBits.Empty(),
                                            "missing current probe page match state");
                                matched = table->CurrentMatchBits.Get(idx - 1);
                            }
                            if constexpr (HasBlockFilter) {
                                auto setMatchBit = [&](ui32 bitIdx, bool value) {
                                    if constexpr (TracksProbeMatches()) {
                                        table->CurrentMatchBits.Set(bitIdx, value);
                                    }
                                };
                                bool needsLookup = true;
                                if constexpr (Join.Mark) {
                                    needsLookup = Mark_->NeedsLookup(probeTuple);
                                }
                                const i32 matchBitIdx = TracksProbeMatches() ? static_cast<i32>(idx - 1) : -1;
                                if (!needsLookup) {
                                    pendingProbes.push_back({.ProbeRow = probeTuple,
                                                             .Matched = matched,
                                                             .Finished = true,
                                                             .EmitFinish = lastProbePass,
                                                             .MatchBitIndex = matchBitIdx});
                                } else {
                                    while (true) {
                                        const ui32 probeIdx = static_cast<ui32>(pendingProbes.size());
                                        pendingProbes.push_back({.ProbeRow = probeTuple,
                                                                 .Matched = matched,
                                                                 .Finished = false,
                                                                 .EmitFinish = lastProbePass,
                                                                 .MatchBitIndex = matchBitIdx});
                                        auto collect = [&](TSingleTuple buildMatch) {
                                            pendingCandidates.push_back({.ProbeRow = probeTuple,
                                                                         .BuildRow = buildMatch,
                                                                         .Table = &table->Table,
                                                                         .ProbeIdx = probeIdx});
                                        };
                                        auto batchFull = [&]() {
                                            return pendingCandidates.size() >= BlockFilterBatchSize;
                                        };
                                        bool done = false;
                                        if constexpr (IsGrid) {
                                            done = table->Table.ForEachFrom(table->BuildCursor, collect, batchFull);
                                            if (done) {
                                                table->BuildCursor = 0;
                                            }
                                        } else {
                                            done = table->Table.Lookup(probeTuple, table->BuildCursor, collect, batchFull);
                                        }
                                        if (done) {
                                            pendingProbes[probeIdx].Finished = true;
                                            break;
                                        }
                                        pendingProbes[probeIdx].ExternalMatched = &matched;
                                        flushBlockBatch(setMatchBit);
                                        if constexpr (SemiOrOnlyJoin(Join.Kind) && !PreservedRowsInBuildTable()) {
                                            if (matched) {
                                                table->BuildCursor = 0;
                                                if (lastProbePass) {
                                                    finishProbeRow(probeTuple, true);
                                                }
                                                break;
                                            }
                                        }
                                        if (isFull()) {
                                            table->ProbeResumeIndex = idx - 1;
                                            return EFetchResult::One;
                                        }
                                    }
                                }
                                if (pendingProbes.size() >= BlockFilterBatchSize || isFull()) {
                                    flushBlockBatch(setMatchBit);
                                    if (isFull()) {
                                        table->ProbeResumeIndex = idx;
                                        return EFetchResult::One;
                                    }
                                }
                            } else {
                                if (!lookupToTable(table->Table, probeTuple, table->BuildCursor, matched)) {
                                    if constexpr (TracksProbeMatches()) {
                                        table->CurrentMatchBits.Set(idx - 1, matched);
                                    }
                                    table->ProbeResumeIndex = idx - 1;
                                    return EFetchResult::One;
                                }
                                if (lastProbePass) {
                                    finishProbeRow(probeTuple, matched);
                                }
                                if constexpr (TracksProbeMatches()) {
                                    table->CurrentMatchBits.Set(idx - 1, matched);
                                }
                                if (isFull()) {
                                    table->ProbeResumeIndex = idx;
                                    return EFetchResult::One;
                                }
                            }
                        }
                        if constexpr (HasBlockFilter) {
                            flushBlockBatch([&](ui32 bitIdx, bool value) {
                                if constexpr (TracksProbeMatches()) {
                                    table->CurrentMatchBits.Set(bitIdx, value);
                                }
                            });
                        }
                        if constexpr (TracksProbeMatches()) {
                            MKQL_ENSURE(!table->CurrentMatchBits.Empty(),
                                        "missing current probe page match state");
                            if (!lastProbePass) {
                                MKQL_ENSURE(IsGrid, "only grid joins replay probe match state");
                                MKQL_ENSURE(!table->FutureGridProbeIndices.empty(),
                                            "missing current grid probe page index");
                                table->PendingMatchWrites.push_back(
                                    {.Write = Spill(*Spiller_, table->CurrentMatchBits),
                                     .GridProbeIndex = table->FutureGridProbeIndices.front()});
                            }
                            table->CurrentMatchBits.Reset();
                            if constexpr (IsGrid) {
                                table->FutureGridProbeIndices.pop_front();
                            }
                        }
                        table->CurrentProbePack = std::nullopt;
                        table->ProbeResumeIndex = 0;
                    } else if (table->Futures.empty()) {
                        MKQL_ENSURE(probePagesLeft() == 0, "sanity check");
                        if constexpr (TracksProbeMatches()) {
                            MKQL_ENSURE(table->FutureMatchBits.empty(), "unconsumed probe match reads");
                            if constexpr (!IsGrid) {
                                MKQL_ENSURE(currentMatchKeys.empty(), "unconsumed probe match keys");
                            } else {
                                MKQL_ENSURE(table->FutureGridProbeIndices.empty(),
                                            "unconsumed grid probe page indices");
                                if (!table->PendingMatchWrites.empty()) {
                                    return WaitWhileSpilling();
                                }
                            }
                        }
                        if constexpr (PreservedRowsInBuildTable()) {
                            if (!EmitPreservedBuildRows(table->Table, table->PreservedResumeIndex, consume, isFull)) {
                                return EFetchResult::One;
                            }
                        }
                        AnyRows_.reset();
                        ReleaseMarkGroups();
                        state.SelectedPair = std::nullopt;
                    } else {
                        const bool matchBitsReady = [&]() {
                            if constexpr (TracksProbeMatches()) {
                                return table->FutureMatchBits.empty() ? Any_.Probe
                                                                     : table->FutureMatchBits.front().IsReady();
                            } else {
                                return true;
                            }
                        }();
                        if (table->Futures.front().IsReady() && matchBitsReady) {
                            auto& keyPages = state.SelectedPair->Buckets.ProbeKeyPages;
                            if (keyPages) {
                                AnyRows_->RestoreProbeKeys(GetPage(*GetFrontOrNull(table->Futures), AnyRows_->StoredLayout()));
                                --keyPages;
                                return EFetchResult::One;
                            }
                            table->CurrentProbePack = GetPage(*GetFrontOrNull(table->Futures), Layouts_.Probe);
                            if (AnyRows_) {
                                AnyRows_->FilterProbePage(*table->CurrentProbePack);
                                if (table->CurrentProbePack->Empty()) {
                                    table->CurrentProbePack.reset();
                                    return EFetchResult::One;
                                }
                                if constexpr (TracksProbeMatches()) {
                                    table->CurrentMatchBits.Reserve(table->CurrentProbePack->NTuples);
                                }
                            } else if constexpr (TracksProbeMatches()) {
                                std::optional<NYql::TChunkedBuffer> buffer =
                                    ExtractReadyFuture(std::move(*GetFrontOrNull(table->FutureMatchBits)));
                                MKQL_ENSURE(buffer, "missing queued probe page match state");
                                Parse(std::move(*buffer), table->CurrentMatchBits);
                                MKQL_ENSURE(table->CurrentMatchBits.Size() >=
                                                static_cast<size_t>(table->CurrentProbePack->NTuples),
                                            "probe page and match bitmap sizes differ");
                            }
                            table->ProbeResumeIndex = 0;
                        } else {
                            return WaitWhileSpilling();
                        }
                    }
                }
            }
        } else if (std::get_if<Finish>(&State_)) {
            if constexpr (Join.Mark) {
                return Mark_->Refine([&](TSingleTuple row, EMarkValue mark) { consume(row, mark); }, isFull,
                                     notEnoughMemory);
            }
            return EFetchResult::Finish;
        } else {
            MKQL_ENSURE(false, "unreachable");
        }

        return EFetchResult::One;
    }

    // Both emit helpers return false when they stopped on a full output; the caller must return
    // control to the batch loop and call MatchRows again to pick the scan up where it left off.
    bool EmitPreservedBuildRows(TTable& table, size_t& resumeIndex, auto consume, auto isFull) {
        return table.ForEachWhereUsed(Join.Kind == EJoinKind::LeftSemi, resumeIndex,
                                      [&](TSingleTuple row) { consume(row, ESide::Build); }, isFull);
    }

    template <typename TSpiller>
    bool EmitPreservedBuildRowsFromInMemoryBuckets(TSpiller& spiller, int& bucketIndex, size_t& resumeIndex,
                                                   auto consume, auto isFull) {
        for (; bucketIndex < std::ssize(spiller.GetState().Buckets); ++bucketIndex) {
            if (spiller.IsBucketSpilled(bucketIndex) || spiller.IsProbeDeferred(bucketIndex)) {
                continue;
            }
            TTable* table = std::get_if<TTable>(&spiller.GetState().Buckets[bucketIndex]);
            if (!table || table->Empty()) {
                continue;
            }
            if (!EmitPreservedBuildRows(*table, resumeIndex, consume, isFull)) {
                return false;
            }
            resumeIndex = 0;
        }
        return true;
    }

  private:
    const Logger Logger_;
    TSides<const NPackedTuple::TTupleLayout*> Layouts_;
    const TSides<bool> Any_;
    const bool DropNullKeyBuildRows_;
    std::optional<TAnyRows<Settings>> AnyRows_;
    ISpiller::TPtr Spiller_;
    Sources Sources_;
    std::optional<TMarkJoin<Settings>> Mark_;
    std::variant<Init, FetchingBuild, BuildingInMemoryTable, Probing, DumpRestOfPages, JoinPairsOfPartitions, Finish>
        State_ = Init{};
};
} // namespace NJoinPackedTuples

struct TParsedHashJoinArgs {
    EJoinKind Kind;
    TSides<TVector<ui32>> KeyColumns;
    TDqUserRenames UserRenames;
};

inline TBlockHashJoinSettings ParseHashJoinSettingsTuple(TRuntimeNode node) {
    TBlockHashJoinSettings settings;
    const auto* settingsTuple = AS_VALUE(TTupleLiteral, node);
    if (settingsTuple->GetValuesCount() >= 1) {
        settings.BuildSide =
            static_cast<EBuildSide>(AS_VALUE(TDataLiteral, settingsTuple->GetValue(0))->AsValue().Get<ui32>());
    }
    if (settingsTuple->GetValuesCount() >= 2) {
        const auto* keys = AS_VALUE(TTupleLiteral, settingsTuple->GetValue(1));
        settings.EqualNullsKeys.reserve(keys->GetValuesCount());
        for (ui32 i = 0; i < keys->GetValuesCount(); ++i) {
            settings.EqualNullsKeys.push_back(AS_VALUE(TDataLiteral, keys->GetValue(i))->AsValue().Get<ui32>());
        }
    }
    if (settingsTuple->GetValuesCount() >= 3) {
        settings.Mark = AS_VALUE(TDataLiteral, settingsTuple->GetValue(2))->AsValue().Get<bool>();
    }
    if (settingsTuple->GetValuesCount() >= 4) {
        const auto* keys = AS_VALUE(TTupleLiteral, settingsTuple->GetValue(3));
        settings.MarkKeys.reserve(keys->GetValuesCount());
        for (ui32 i = 0; i < keys->GetValuesCount(); ++i) {
            settings.MarkKeys.push_back(AS_VALUE(TDataLiteral, keys->GetValue(i))->AsValue().Get<ui32>());
        }
    }
    if (settingsTuple->GetValuesCount() >= 5) {
        settings.Any = GetAnyJoinSettings(AS_VALUE(TDataLiteral, settingsTuple->GetValue(4))->AsValue().Get<ui32>());
    }
    return settings;
}

inline TParsedHashJoinArgs ParseCommonHashJoinArgs(TCallable& callable) {
    TParsedHashJoinArgs res;
    res.Kind = GetJoinKind(AS_VALUE(TDataLiteral, callable.GetInput(2))->AsValue().Get<ui32>());

    const auto parseKeys = [](TRuntimeNode node) {
        TVector<ui32> keys;
        const auto tuple = AS_VALUE(TTupleLiteral, node);
        for (ui32 i = 0; i < tuple->GetValuesCount(); ++i) {
            keys.push_back(AS_VALUE(TDataLiteral, tuple->GetValue(i))->AsValue().Get<ui32>());
        }
        return keys;
    };
    res.KeyColumns.Probe = parseKeys(callable.GetInput(3));
    res.KeyColumns.Build = parseKeys(callable.GetInput(4));
    MKQL_ENSURE(res.KeyColumns.Build.size() == res.KeyColumns.Probe.size(), "Key columns mismatch");
    if (res.Kind == EJoinKind::Cross) {
        MKQL_ENSURE(res.KeyColumns.Build.empty(), "Specifying key columns is not allowed for cross join");
    } else if (res.Kind == EJoinKind::Inner && res.KeyColumns.Build.empty()) {
        // A keyless inner join has exactly cross-join semantics. Canonicalize it
        // so block and scalar execution use the same physical specialization.
        res.Kind = EJoinKind::Cross;
    }

    res.UserRenames = FromGraceFormat(TGraceJoinRenames::FromRuntimeNodes(callable.GetInput(5), callable.GetInput(6)));
    return res;
}

inline TDqRenames<ESide> BuildImplRenames(const TDqUserRenames& userRenames) {
    TDqRenames<ESide> renames;
    for (auto rename : userRenames) {
        const ESide side = rename.Side == EJoinSide::kLeft ? ESide::Probe : ESide::Build;
        renames.push_back({.Index = rename.Index, .Side = side});
    }
    return renames;
}

template <bool IsGrid, template <TPhysicalJoin> class Wrapper, typename TResult, EJoinKind Kind, typename... Args>
TResult* DispatchHashJoinByPreservedSide(ESide preservedSide, Args&&... args) {
    switch (preservedSide) {
    case ESide::Probe:
        return new Wrapper<TPhysicalJoin{Kind, ESide::Probe, IsGrid}>(std::forward<Args>(args)...);
    case ESide::Build:
        return new Wrapper<TPhysicalJoin{Kind, ESide::Build, IsGrid}>(std::forward<Args>(args)...);
    }
    Y_UNREACHABLE();
}

template <template <TPhysicalJoin> class Wrapper, typename TResult, EJoinKind Kind, typename... Args>
TResult* DispatchHashJoinByMode(ESide preservedSide, bool isGrid, Args&&... args) {
    if (isGrid) {
        return DispatchHashJoinByPreservedSide<true, Wrapper, TResult, Kind>(preservedSide,
                                                                            std::forward<Args>(args)...);
    }
    return DispatchHashJoinByPreservedSide<false, Wrapper, TResult, Kind>(preservedSide,
                                                                         std::forward<Args>(args)...);
}

template <template <TPhysicalJoin> class Wrapper, typename TResult, typename... Args>
TResult* DispatchHashJoinByKind(EJoinKind kind, ESide preservedSide, bool isGrid, TStringBuf unsupportedMessage,
                                Args&&... args) {
    using enum EJoinKind;
    switch (kind) {
    case Inner:
        return DispatchHashJoinByMode<Wrapper, TResult, Inner>(preservedSide, isGrid,
                                                               std::forward<Args>(args)...);
    case LeftOnly:
        return DispatchHashJoinByMode<Wrapper, TResult, LeftOnly>(preservedSide, isGrid,
                                                                  std::forward<Args>(args)...);
    case LeftSemi:
        return DispatchHashJoinByMode<Wrapper, TResult, LeftSemi>(preservedSide, isGrid,
                                                                  std::forward<Args>(args)...);
    case Left:
        return DispatchHashJoinByMode<Wrapper, TResult, Left>(preservedSide, isGrid,
                                                              std::forward<Args>(args)...);
    case Full:
        return DispatchHashJoinByMode<Wrapper, TResult, Full>(preservedSide, isGrid,
                                                              std::forward<Args>(args)...);
    case Cross:
        return DispatchHashJoinByMode<Wrapper, TResult, Cross>(preservedSide, isGrid,
                                                               std::forward<Args>(args)...);
    default:
        break;
    }
    MKQL_ENSURE(false, unsupportedMessage);
    Y_UNREACHABLE();
}

inline void ResetMarkRenames(TDqRenames<ESide>& renames) {
    for (auto& rename : renames) {
        if (rename.Side == ESide::Build) {
            rename.Index = 0;
        }
    }
}

template <template <TPhysicalJoin> class Wrapper, typename TResult, typename... Args>
TResult* DispatchMarkHashJoin(Args&&... args) {
    return new Wrapper<TPhysicalJoin{EJoinKind::LeftSemi, ESide::Probe, false, true}>(std::forward<Args>(args)...);
}

inline void ValidateMarkJoin(const TBlockHashJoinSettings& settings, EJoinKind kind, size_t keyCount,
                             const TJoinFilters& filters) {
    MKQL_ENSURE(kind == EJoinKind::LeftSemi, "mark join must be encoded as LeftSemi");
    MKQL_ENSURE(!settings.LeftIsBuild(), "mark join requires the right side to be the build side");
    MKQL_ENSURE(keyCount > 0, "mark join requires join keys");
    MKQL_ENSURE(!filters, "mark join does not support join filters");
    MKQL_ENSURE(settings.Any == EAnyJoinSettings::None, "mark join does not support ANY");
    MKQL_ENSURE(settings.MarkKeys.size() <= MaxMarkKeys, "too many mark keys");
    for (ui32 key : settings.MarkKeys) {
        MKQL_ENSURE(key < keyCount, "mark key index is out of range");
        MKQL_ENSURE(std::count(settings.MarkKeys.begin(), settings.MarkKeys.end(), key) == 1,
                    "mark key index is duplicated");
        MKQL_ENSURE(std::find(settings.EqualNullsKeys.begin(), settings.EqualNullsKeys.end(), key) ==
                        settings.EqualNullsKeys.end(),
                    "mark key must not use EqualNulls");
    }
}

inline TVector<ui32> HashJoinEqualNullsKeys(const TBlockHashJoinSettings& settings) {
    TVector<ui32> keys = settings.EqualNullsKeys;
    if (settings.Mark) {
        keys.insert(keys.end(), settings.MarkKeys.begin(), settings.MarkKeys.end());
    }
    return keys;
}

inline bool NeedsBuildKeyNullCheck(const TVector<TType*>& types, const TVector<ui32>& keyColumns,
                                   const TVector<ui32>& equalNullsKeys) {
    for (ui32 i = 0; i < keyColumns.size(); ++i) {
        if (std::ranges::find(equalNullsKeys, i) != equalNullsKeys.end()) {
            continue;
        }
        if (!SkipTaggedType(types[keyColumns[i]])->IsData()) {
            return true;
        }
    }
    return false;
}

inline bool IsNullableKeyType(TType* type) {
    type = SkipTaggedType(type);
    return type->IsOptional() || type->IsNull();
}

template <typename TConverter>
TMarkJoinKeys MakeMarkJoinKeys(const TBlockHashJoinSettings& settings, TSides<TConverter*> converters,
                               const TSides<TVector<TType*>>& userTypes) {
    TMarkJoinKeys keys;
    for (ui32 index = 0; index < settings.MarkKeys.size(); ++index) {
        const ui32 inputColumn = settings.MarkKeys[index];
        TSides<ui32> packedColumns;
        for (ESide side : EachSide) {
            const auto& innerColumns = converters.SelectSide(side)->GetInnerColumns(inputColumn);
            MKQL_ENSURE(innerColumns.size() == 1, "mark key must be a single packed column");
            const auto* layout = converters.SelectSide(side)->GetTupleLayout();
            const auto it = std::find_if(layout->KeyColumns.begin(), layout->KeyColumns.end(),
                                         [&](const auto& column) { return column.OriginalColumnIndex == innerColumns.front(); });
            MKQL_ENSURE(it != layout->KeyColumns.end(), "mark key is not a packed key column");
            packedColumns.SelectSide(side) = std::distance(layout->KeyColumns.begin(), it);
        }
        MKQL_ENSURE(packedColumns.Build == packedColumns.Probe,
                    "mark key is packed differently on build and probe sides");
        keys.Columns.push_back(packedColumns.Build);
        if (IsNullableKeyType(userTypes.Probe[inputColumn])) {
            keys.ProbeNullable |= 1u << index;
        }
        if (IsNullableKeyType(userTypes.Build[inputColumn])) {
            keys.BuildNullable |= 1u << index;
        }
    }
    return keys;
}

template <typename TInputTypes, typename TKeyCols>
void ApplyLeftBuildSwap(bool leftIsBuild, TSides<TInputTypes>& inputTypes, TSides<TKeyCols>& keyColumns,
                        TDqRenames<ESide>& renames) {
    if (!leftIsBuild) {
        return;
    }
    std::swap(inputTypes.Build, inputTypes.Probe);
    std::swap(keyColumns.Build, keyColumns.Probe);
    for (auto& rename : renames) {
        rename.Side = OtherSide(rename.Side);
    }
}

inline ESide PreservedSideForLeftBuild(bool leftIsBuild) {
    return leftIsBuild ? ESide::Build : ESide::Probe;
}

template <typename T>
TSides<T> SidesForLeftBuild(bool leftIsBuild, T left, T right) {
    if (leftIsBuild) {
        return {.Build = std::move(left), .Probe = std::move(right)};
    }
    return {.Build = std::move(right), .Probe = std::move(left)};
}

inline TJoinFilters ParseJoinFiltersForBuildSide(const TComputationNodeFactoryContext& ctx, TCallable& callable,
                                                 ui32 firstInput, bool leftIsBuild) {
    TJoinFilters filters = ParseJoinFilters(ctx, callable, firstInput);
    if (leftIsBuild) {
        filters.SwapSides();
    }
    return filters;
}

inline TVector<ui32> EqualNullsInputColumns(const TVector<ui32>& equalNullsKeys, const TVector<ui32>& keyColumns) {
    TVector<ui32> columns;
    columns.reserve(equalNullsKeys.size());
    for (ui32 joinKeyIdx : equalNullsKeys) {
        MKQL_ENSURE(joinKeyIdx < keyColumns.size(), "EqualNulls key index is out of range");
        columns.push_back(keyColumns[joinKeyIdx]);
    }
    return columns;
}

template <typename TKeyCols, typename TInputTypes>
void ApplyKeyColumnPermutation(TSides<TKeyCols>& keyColumns, TSides<TInputTypes>& inputTypes, int trailingColumns,
                               TDqRenames<ESide>& renames, TSides<TVector<int>>& outColumnPermutation) {
    for (ESide side : EachSide) {
        auto& keyCols = keyColumns.SelectSide(side);
        auto& types = inputTypes.SelectSide(side);
        const int numDataCols = std::ssize(types) - trailingColumns;
        const int numKeys = std::ssize(keyCols);

        bool needsReorder = false;
        for (int i = 0; i < numKeys; ++i) {
            if (static_cast<int>(keyCols[i]) != i) {
                needsReorder = true;
                break;
            }
        }
        if (!needsReorder) {
            continue;
        }

        TVector<int> perm(numDataCols);
        std::iota(perm.begin(), perm.end(), 0);
        for (int i = 0; i < numKeys; ++i) {
            const int keyColumn = static_cast<int>(keyCols[i]);
            MKQL_ENSURE(keyColumn >= 0 && keyColumn < numDataCols,
                        Sprintf("key column index %i on %s side is out of range [0, %i)", keyColumn, AsString(side),
                                numDataCols));
            auto it = std::find(perm.begin() + i, perm.end(), keyColumn);
            MKQL_ENSURE(it != perm.end(),
                        Sprintf("key column index %i on %s side is duplicated or could not be placed", keyColumn,
                                AsString(side)));
            std::swap(perm[i], *it);
        }

        outColumnPermutation.SelectSide(side) = perm;

        using TElem = std::decay_t<decltype(types[0])>;
        const TVector<TElem> orig(types.begin(), types.begin() + numDataCols);
        for (int i = 0; i < numDataCols; ++i) {
            types[i] = orig[perm[i]];
        }

        TVector<int> inv(numDataCols);
        for (int i = 0; i < numDataCols; ++i) {
            inv[perm[i]] = i;
        }
        for (auto& rename : renames) {
            if (rename.Side == side) {
                rename.Index = inv[rename.Index];
            }
        }

        for (int i = 0; i < numKeys; ++i) {
            keyCols[i] = i;
        }
    }
}

inline TSides<TVector<TType*>> MakeHashJoinUserTypes(const TSides<TVector<TType*>>& itemTypes, EJoinKind kind,
                                                    ESide preserved, const TTypeEnvironment& env) {
    TSides<TVector<TType*>> userTypes;
    for (ESide side : EachSide) {
        for (TType* thisType : itemTypes.SelectSide(side)) {
            if (PadsWithNulls(kind, preserved, side) && !thisType->IsOptional() && !thisType->IsNull()) {
                userTypes.SelectSide(side).push_back(TOptionalType::Create(thisType, env));
            } else {
                userTypes.SelectSide(side).push_back(thisType);
            }
        }
    }
    return userTypes;
}

template <TPhysicalJoin Join, typename Converter>
struct TPackedTupleOutputBase : NNonCopyable::TMoveOnly {
    struct Empty {};
    static constexpr bool Outer = Join.Kind == EJoinKind::Left || Join.Kind == EJoinKind::Full;
    using TNullRows = std::conditional_t<Outer, TSides<TPackResult>, Empty>;
    using MarksIfNeeded = std::conditional_t<Join.Mark, TPackResult, Empty>;

    TPackedTupleOutputBase(const TDqRenames<ESide>* renames, TSides<Converter*> converters)
        : Renames_(renames)
        , Converters_(converters)
    {}

    int Columns() const {
        return Renames_->size();
    }

    i64 SizeTuples() const {
        AssertSizeIsSane();
        return Output_.SelectSide(Join.Preserved).NTuples;
    }

    i64 SizeBytes() const {
        return Output_.Build.AllocatedBytes() + Output_.Probe.AllocatedBytes();
    }

    void InitNullRows(const TSides<TVector<TType*>>& types, auto pack) {
        if constexpr (Outer) {
            for (const auto side : EachSide) {
                if (!PadsWithNulls(Join.Kind, Join.Preserved, side)) {
                    continue;
                }
                const auto& columns = types.SelectSide(side);
                auto& row = Nulls_.SelectSide(side);
                auto* converter = Converters_.SelectSide(side);
                if (columns.empty()) {
                    // A keyless input can have only a row count, with no columns to pack.
                    row.PackedTuples.resize(converter->GetTupleLayout()->TotalRowSize, 0);
                    row.NTuples = 1;
                    continue;
                }
                for (auto* type : columns) {
                    MKQL_ENSURE(type->IsOptional() || type->IsNull(), "Expected an optional or null outer join column");
                }
                pack(converter, columns, row);
            }
        }
    }

    auto MakeConsumeFn() {
        struct ConsumeFn {
            TPackedTupleOutputBase& Self;

            void operator()(TSides<TSingleTuple> tuples) {
                for (ESide side : EachSide) {
                    Self.Output_.SelectSide(side).AppendTuple(tuples.SelectSide(side),
                                                              Self.Converters_.SelectSide(side)->GetTupleLayout());
                }
            }

            void operator()(TSingleTuple tuple, ESide side) {
                if constexpr (Outer) {
                    const auto& nulls = Self.Nulls_.SelectSide(OtherSide(side));
                    TSides<TSingleTuple> row;
                    row.SelectSide(side) = tuple;
                    row.SelectSide(OtherSide(side)) = {.PackedData = nulls.PackedTuples.data(),
                                                       .OverflowBegin = nulls.Overflow.data()};
                    (*this)(row);
                } else if constexpr (Join.OutputsPreservedSideOnly()) {
                    Self.Output_.SelectSide(Join.Preserved)
                        .AppendTuple(tuple, Self.Converters_.SelectSide(Join.Preserved)->GetTupleLayout());
                }
            }

            void operator()(TSingleTuple tuple, EMarkValue mark) {
                if constexpr (Join.Mark) {
                    const auto* layout = Self.Converters_.Build->GetTupleLayout();
                    const TSingleTuple value{
                        .PackedData = Self.Marks_.PackedTuples.data() + layout->TotalRowSize * static_cast<ui32>(mark),
                        .OverflowBegin = Self.Marks_.Overflow.data()};
                    (*this)(TSides<TSingleTuple>{.Build = value, .Probe = tuple});
                } else {
                    Y_UNUSED(tuple, mark);
                    MKQL_ENSURE(false, "mark value in a join without a mark");
                }
            }
        };
        return ConsumeFn{*this};
    }

protected:
    void AssertSizeIsSane() const {
        if constexpr (Join.OutputsPreservedSideOnly()) {
            MKQL_ENSURE(Output_.SelectSide(OtherSide(Join.Preserved)).NTuples == 0,
                        "Left Only and Left Semi join types shouldn't collect any tuples on the non-output side");
        } else {
            MKQL_ENSURE(Output_.Build.NTuples == Output_.Probe.NTuples,
                        "Join output must have the same number of rows on both sides");
        }
    }

    const TDqRenames<ESide>* Renames_;
    TSides<Converter*> Converters_;
    TSides<TPackResult> Output_;
    TNullRows Nulls_;
    MarksIfNeeded Marks_;
};

template <typename JoinType, typename OutputType, typename FlushSink>
EFetchResult RunPackedHashJoinBatch(TComputationContext& ctx, JoinType& join, OutputType& output, FlushSink&& onFlush,
                                    TPackedTuplePairFilter* filter = nullptr,
                                    TBlockPairFilter* blockFilter = nullptr) {
    auto outputIsFull = [&]() { return output.SizeBytes() >= static_cast<i64>(MaxBlockSizeInBytes); };
    while (!outputIsFull()) {
        switch (join.MatchRows(ctx, output.MakeConsumeFn(), outputIsFull, filter, blockFilter)) {
        case EFetchResult::Finish:
            if (output.SizeTuples() == 0) {
                return EFetchResult::Finish;
            }
            onFlush(output.Flush());
            return EFetchResult::One;
        case EFetchResult::Yield:
            if constexpr (JoinType::FlushOnYield) {
                if (output.SizeTuples() > 0) {
                    onFlush(output.Flush());
                    return EFetchResult::One;
                }
            }
            return EFetchResult::Yield;
        case EFetchResult::One:
            break;
        default:
            MKQL_ENSURE(false, "unexpected fetch result");
        }
    }
    onFlush(output.Flush());
    return EFetchResult::One;
}

inline NYql::NUdf::TCounter MakeJoinOutputRowsCounter(TComputationContext& ctx) {
    if (!ctx.CountersProvider) {
        return {};
    }
    // id will be assigned externally in future versions
    const TString id = TString(Operator_Join) + "0";
    return ctx.CountersProvider->GetCounter(id, Counter_OutputRows, /*deriv=*/false);
}

} // namespace NKikimr::NMiniKQL
