#pragma once

#include <deque>
#include <utility>
#include <util/generic/array_ref.h>
#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/layout_converter_common.h>
#include <yql/essentials/minikql/mkql_alloc.h>
#include "better_mkql_ensure.h"
namespace NKikimr::NMiniKQL {



template <typename T> using TMKQLDeque = std::deque<T, TMKQLAllocator<T>>;

using TFuturePage = NThreading::TFuture<std::optional<NYql::TChunkedBuffer>>;

enum class ESide { Probe, Build };

const char* AsString(ESide side);

constexpr ESide OtherSide(ESide side) {
    return side == ESide::Build ? ESide::Probe : ESide::Build;
}

template <typename T> struct TSides {
    T Build;
    T Probe;

    T& SelectSide(ESide side) {
        return side == ESide::Build ? Build : Probe;
    }

    const T& SelectSide(ESide side) const {
        return side == ESide::Build ? Build : Probe;
    }
};


/*
  usage:
  instead of copy pasting code and changing "build" to "probe", use TSides and ForEachSide to call same code twice.
  example:

void f(int buildSize, int probeSize, bool buildRequired, bool probeRequired){
    use(buildSize + (buildRequired ? 0 : transform(buildSize)));
    use(probeSize + (probeRequired ? 0 : transform(probeSize)));
}

vs

void f(TSides<int> sizes, TSides<bool> required) {
    for(ESide side: EachSide){
        use(sizes.SelectSide(side) + (required.SelectSide(side) ? 0 : transform(sizes.SelectSide(side))));    
    }
}

*/

inline std::array<ESide,2> EachSide = {ESide::Build, ESide::Probe};

template <typename Container> std::optional<typename Container::value_type> GetFrontOrNull(Container& cont) {
    if (cont.empty()) {
        return std::nullopt;
    } else {
        std::optional<typename Container::value_type> ret = std::move(*cont.begin());
        cont.erase(cont.begin());
        return ret;
    }
}

template <typename Container> std::optional<typename Container::value_type> GetBackOrNull(Container& cont) {
    if (cont.empty()) {
        return std::nullopt;
    } else {
        auto it = cont.end();
        --it;
        std::optional<typename Container::value_type> ret = std::move(*it);
        cont.erase(it);
        return ret;
    }
}

struct TBucket {
    TBucket() = default;

    TBucket(TBucket&& other) {
        *this = std::move(other);
    }

    TBucket& operator=(TBucket&& other) {
        if (this != &other) {
            BuildingPage = std::move(other.BuildingPage);
            SpilledPages = std::move(other.SpilledPages);
            InMemoryPages_ = std::move(other.InMemoryPages_);
            FirstInMemoryPage_ = std::exchange(other.FirstInMemoryPage_, 0);
        }
        return *this;
    }

    bool IsSpilled() const {
        return SpilledPages.has_value();
    }

    bool Empty() const {
        bool inMemoryPagesEmpty = true;
        for (const auto& page : InMemoryPages()) {
            inMemoryPagesEmpty &= page.Empty();
        }
        return inMemoryPagesEmpty && (!SpilledPages.has_value() || SpilledPages->empty()) && BuildingPage.Empty();
    }

    TPackResult BuildingPage;
    std::optional<TMKQLVector<ISpiller::TKey>> SpilledPages;
    TArrayRef<const TPackResult> InMemoryPages() const {
        return TArrayRef<const TPackResult>(InMemoryPages_).subspan(FirstInMemoryPage_);
    }
    // Spill the oldest page first, so that spilled pages always precede the ones left in memory.
    std::optional<TPackResult> ReleaseAtMostOnePage() {
        if (FirstInMemoryPage_ == InMemoryPages_.size()) {
            return std::nullopt;
        }
        TPackResult page = std::move(InMemoryPages_[FirstInMemoryPage_++]);
        // Move at most as many descriptors as have been released since the last compaction.
        if (FirstInMemoryPage_ >= InMemoryPages_.size() - FirstInMemoryPage_) {
            CompactInMemoryPages();
        }
        return page;
    }
    TMKQLVector<TPackResult> ReleaseInMemoryPages() {
        CompactInMemoryPages();
        return std::exchange(InMemoryPages_, {});
    }

    bool DetatchBuildingPage() {
        return DetatchBuildingPageIfLimitReached<0>();
    }

    TMKQLVector<TPackResult> DetatchPages() {
        return ReleaseInMemoryPages();
    }


    template <int SizeLimit> bool DetatchBuildingPageIfLimitReached() {
        if (BuildingPage.AllocatedBytes() > SizeLimit) {
            // MKQL_ENSURE(condition, message)
            InMemoryPages_.push_back(std::move(BuildingPage));
            InMemoryPages_.back().PackedTuples.shrink_to_fit();
            InMemoryPages_.back().Overflow.shrink_to_fit();
            BuildingPage.NTuples = 0;
            return true;
        }
        return false;
    }
private:
    void CompactInMemoryPages() {
        if (FirstInMemoryPage_) {
            InMemoryPages_.erase(InMemoryPages_.begin(), InMemoryPages_.begin() + FirstInMemoryPage_);
            FirstInMemoryPage_ = 0;
        }
    }

    TMKQLVector<TPackResult> InMemoryPages_;
    size_t FirstInMemoryPage_ = 0;
};

using TBuckets = TMKQLVector<TBucket>;
using TPairOfBuckets = TMKQLVector<TSides<TBucket>>;
bool IsBucketSpilled(const TSides<TBucket>& bucket);

constexpr ui32 Log2Buckets = 6;

enum class PageSpillingAlready {
    InMemoryYet,
    SpillingInProcess,

};

template <typename Value> struct TValueAndLocation {
    Value Val;
    ESide Side;
    int BucketIndex;
};



} // namespace NKikimr::NMiniKQL
