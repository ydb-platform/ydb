#pragma once

#include <array>
#include <bit>
#include <numeric>
#include <utility>

#include "hash_join_utils/spilled_storage.h"

namespace NKikimr::NMiniKQL::NJoinPackedTuples {

// Filter an ANY input before joining it. Both inputs use the same path, including
// when the build fits in memory and the join itself has no spilled buckets.
template <TSpillerSettings Settings>
class TAnyJoin {
    using TLayout = NPackedTuple::TTupleLayout;
    static constexpr int RadixBits = 3;

    struct TEntry {
        TEntry* Next;
        ui32 Hash;
        ui32 Page;
        ui32 Row;
    };

    // Linear hashing. Both deques grow in blocks and existing entries stay
    // in place. Each new bucket splits just one chain of the previous round.
    struct TIndex {
        TMKQLDeque<TEntry*> Buckets{nullptr};
        TMKQLDeque<TEntry> Entries;

        TEntry*& Bucket(ui32 hash) {
            const size_t mask = std::bit_ceil(Buckets.size()) - 1;
            const size_t id = hash & mask;
            // Until this bucket splits, its parent still holds both chains.
            return Buckets[id < Buckets.size() ? id : (id & (mask >> 1))];
        }

        void Add(ui32 hash, ui32 page, ui32 row) {
            if (Entries.size() == Buckets.size()) {
                const size_t size = Buckets.size();
                const size_t parent = size - std::bit_floor(size);
                Buckets.push_back(nullptr);
                auto* chain = std::exchange(Buckets[parent], nullptr);
                while (chain) {
                    auto* entry = chain;
                    chain = entry->Next;
                    entry->Next = std::exchange(Bucket(entry->Hash), entry);
                }
            }
            auto& head = Bucket(hash);
            head = &Entries.emplace_back(TEntry{head, hash, page, row});
        }
    };

    struct TBlob {
        ISpiller::TKey Key;
        bool KeysOnly;
    };

    struct TPartition {
        TMKQLDeque<TBlob> Pages;
        int Shift = 0;
    };

    struct TBucketWriter {
        TPartition Partition;
        TPackResult Page;
        bool KeysOnly = false;
    };

    struct TWrite {
        NThreading::TFuture<ISpiller::TKey> Future;
        TBucketWriter* Bucket;
        bool KeysOnly;
    };

    struct TSplit {
        explicit TSplit(const TLayout* layout)
            : Filter(layout)
        {}

        NJoinTable::TNeumannJoinTable Filter;
        std::array<TBucketWriter, 1 << RadixBits> Buckets;
        TMKQLDeque<TWrite> Writes;
    };

  public:
    TAnyJoin(ISpiller::TPtr spiller, const TLayout* layout)
        : Spiller_(std::move(spiller))
        , Layout_(layout)
        , KeyLayout_(TLayout::Create(layout->KeyColumns))
    {
        KeyLayout_->EqualNullsKeyMask = layout->EqualNullsKeyMask;
        KeyLayout_->HasEqualNullsKeys = layout->HasEqualNullsKeys;
    }

    FetchResult<TPackResult> FetchRow(auto& source) {
        for (;;) {
            if (Split_ && !DrainWrites()) {
                return Yield{};
            }
            if (!Input_) {
                auto next = Current_ ? ReadPage() : source.FetchRow();
                if (std::holds_alternative<Yield>(next)) {
                    return Yield{};
                }
                if (std::holds_alternative<Finish>(next)) {
                    if (!FinishPartition()) {
                        return Yield{};
                    }
                    if (Pending_.empty()) {
                        return Finish{};
                    }
                    Current_ = std::move(Pending_.back());
                    Pending_.pop_back();
                    continue;
                }
                Input_.emplace(std::move(GetPayload(next)));
                Cursor_ = 0;
            }

            // Already emitted keys must reach each child before any candidate rows.
            if (Split_ && !Keys_.empty()) {
                if (!PartitionPage(Keys_.back(), true, KeyCursor_)) {
                    return Yield{};
                }
                Keys_.pop_back();
                KeyCursor_ = 0;
                continue;
            }

            if (Split_) {
                if (!PartitionPage(*Input_, KeysOnly_, Cursor_)) {
                    return Yield{};
                }
                Input_.reset();
                continue;
            }

            TPackResult output;
            const auto* layout = KeysOnly_ ? KeyLayout_.Get() : Layout_;
            while (Cursor_ < Input_->NTuples) {
                if (Spiller_ && TlsAllocState->IsMemoryYellowZoneEnabled() && !Keys_.empty() && PageFull(Keys_.front())) {
                    StartSplit();
                    break;
                }
                const auto row = Row(*Input_, Cursor_++, layout);
                if (Insert(row) && !KeysOnly_) {
                    output.AppendTuple(row, Layout_);
                }
            }
            if (Cursor_ == Input_->NTuples) {
                Input_.reset();
            }
            if (!output.Empty()) {
                return One<TPackResult>{std::move(output)};
            }
        }
    }

  private:
    static TSingleTuple Row(const TPackResult& page, size_t index, const TLayout* layout) {
        return {page.PackedTuples.data() + index * layout->TotalRowSize, page.Overflow.data()};
    }

    ui32 PartitionHash(TSingleTuple row) const {
        // The lower bits of a replayed partition are already fixed.
        return std::rotr(NPackedTuple::Hash(row.PackedData), Current_ ? Current_->Shift : 0);
    }

    bool Equal(TSingleTuple lhs, TSingleTuple rhs) const {
        return Layout_->KeysEqual(lhs.PackedData, lhs.OverflowBegin, rhs.PackedData, rhs.OverflowBegin);
    }

    static bool PageFull(const TPackResult& page) {
        constexpr i64 indexBytes = sizeof(TEntry) + sizeof(TEntry*);
        return page.AllocatedBytes() + page.NTuples * indexBytes >= Settings.BucketSizeBytes;
    }

    bool Insert(TSingleTuple row) {
        // NULL keys that cannot match remain individually unmatched.
        if (!Equal(row, row)) {
            return true;
        }
        if (!Index_) {
            Index_.emplace();
        }
        const ui32 hash = PartitionHash(row);
        for (auto* entry = Index_->Bucket(hash); entry; entry = entry->Next) {
            if (entry->Hash == hash && Equal(Row(Keys_[entry->Page], entry->Row, KeyLayout_.Get()), row)) {
                return false;
            }
        }
        if (Keys_.empty() || PageFull(Keys_.back())) {
            Keys_.emplace_back();
        }
        Index_->Add(hash, static_cast<ui32>(Keys_.size() - 1), static_cast<ui32>(Keys_.back().NTuples));
        Keys_.back().AppendTuple(row, KeyLayout_.Get());
        return true;
    }

    void StartSplit() {
        // Retire one page on each pass, even if all keys have the same hash.
        // Its matches can be dropped immediately. Repartition the remaining
        // history and input together, releasing the growing index up front.
        Index_.reset();
        Split_ = MakeHolder<TSplit>(KeyLayout_.Get());
        Split_->Filter.BuildWith(std::move(Keys_.front()));
        Keys_.pop_front();
    }

    void Flush(TBucketWriter& bucket) {
        if (!bucket.Page.Empty()) {
            Split_->Writes.push_back({Spill(*Spiller_, std::move(bucket.Page)), &bucket, bucket.KeysOnly});
            bucket.Page.Clear();
        }
    }

    // Commit pages in input order even if the spill writes complete out of order.
    bool DrainWrites(bool all = false) {
        auto& writes = Split_->Writes;
        while (!writes.empty()) {
            auto& write = writes.front();
            if (!write.Future.IsReady()) {
                return !all && writes.size() < Settings.SpillingPagesAtTime;
            }
            write.Bucket->Partition.Pages.push_back({write.Future.ExtractValueSync(), write.KeysOnly});
            writes.pop_front();
        }
        return true;
    }

    bool PartitionPage(const TPackResult& page, bool keysOnly, i64& cursor) {
        const auto* layout = keysOnly ? KeyLayout_.Get() : Layout_;
        while (cursor < page.NTuples) {
            const auto row = Row(page, cursor, layout);
            if (!keysOnly && Split_->Filter.LookupAny(row, [](TSingleTuple) { return true; })) {
                ++cursor;
                continue;
            }
            auto& bucket = Split_->Buckets[PartitionHash(row) & (Split_->Buckets.size() - 1)];
            if (bucket.KeysOnly != keysOnly) {
                Flush(bucket);
                bucket.KeysOnly = keysOnly;
                if (!DrainWrites()) {
                    return false;
                }
            }
            bucket.Page.AppendTuple(row, layout);
            ++cursor;
            if (bucket.Page.AllocatedBytes() >= Settings.BucketSizeBytes) {
                Flush(bucket);
                if (!DrainWrites()) {
                    return false;
                }
            }
        }
        return true;
    }

    bool FinishPartition() {
        if (Split_) {
            for (auto& bucket : Split_->Buckets) {
                Flush(bucket);
                if (!DrainWrites()) {
                    return false;
                }
            }
            if (!DrainWrites(/*all=*/true)) {
                return false;
            }
            for (auto& bucket : Split_->Buckets) {
                if (!bucket.Partition.Pages.empty()) {
                    bucket.Partition.Shift = (Current_ ? Current_->Shift : 0) + RadixBits;
                    Pending_.push_back(std::move(bucket.Partition));
                }
            }
            Split_.Reset();
        }
        Index_.reset();
        Keys_.clear();
        return true;
    }

    FetchResult<TPackResult> ReadPage() {
        if (Current_->Pages.empty()) {
            return Finish{};
        }
        const auto& blob = Current_->Pages.front();
        if (!Read_) {
            Read_ = Spiller_->Extract(blob.Key);
        }
        if (!Read_->IsReady()) {
            return Yield{};
        }
        auto data = Read_->ExtractValueSync();
        MKQL_ENSURE(data, "missing ANY join page");
        Read_.reset();
        KeysOnly_ = blob.KeysOnly;
        Current_->Pages.pop_front();
        return One<TPackResult>{Parse(std::move(*data), KeysOnly_ ? KeyLayout_.Get() : Layout_)};
    }

    ISpiller::TPtr Spiller_;
    const TLayout* Layout_;
    THolder<TLayout> KeyLayout_;
    TMKQLDeque<TPackResult> Keys_;
    std::optional<TIndex> Index_;
    THolder<TSplit> Split_;
    TMKQLVector<TPartition> Pending_;
    std::optional<TPartition> Current_;
    std::optional<TFuturePage> Read_;
    std::optional<TPackResult> Input_;
    bool KeysOnly_ = false;
    i64 Cursor_ = 0;
    i64 KeyCursor_ = 0;
};

} // namespace NKikimr::NMiniKQL::NJoinPackedTuples
