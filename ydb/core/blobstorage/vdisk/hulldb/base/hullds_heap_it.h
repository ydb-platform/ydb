#pragma once

#include "blobstorage_hulldefs.h"

#include <algorithm>
#include <optional>
#include <variant>
#include <vector>

namespace NKikimr {

    template <bool Forward, class TIter>
    void AdvanceHullIterator(TIter& iter) {
        if constexpr (Forward) {
            iter.Next();
        } else {
            iter.Prev();
        }
    }

    // Sources own their cursor positions. Heap entries index them so copying a scan creates independent cursors.
    template <class TKey, bool Forward, class... TSources>
    class THeapIterator {
        struct THeapItem {
            TKey Key;
            size_t Source;

            friend bool operator<(const THeapItem& x, const THeapItem& y) {
                if (x.Key == y.Key) {
                    return x.Source > y.Source;
                }
                if constexpr (Forward) {
                    return y.Key < x.Key;
                } else {
                    return x.Key < y.Key;
                }
            }
        };

        std::vector<std::variant<TSources...>> Sources;
        std::vector<THeapItem> Heap;

        template <class TSeek>
        void SeekEach(TSeek seek) {
            Heap.clear();
            Heap.reserve(Sources.size());
            for (size_t i = 0; i < Sources.size(); ++i) {
                std::visit([&](auto& it) {
                    seek(it);
                    if (it.Valid()) {
                        Heap.push_back({it.GetCurKey(), i});
                    }
                }, Sources[i]);
            }
            std::make_heap(Heap.begin(), Heap.end());
        }

        template <class TMerger>
        void Move(TMerger merger) {
            Y_DEBUG_ABORT_UNLESS(Valid());
            const TKey key = GetCurKey();
            do {
                std::pop_heap(Heap.begin(), Heap.end());
                auto& item = Heap.back();
                const bool valid = std::visit([&](auto& it) {
                    if constexpr (std::is_same_v<TMerger, std::nullptr_t>) {
                        AdvanceHullIterator<Forward>(it);
                    } else {
                        it.template PutToMergerAndAdvance<Forward>(merger);
                    }
                    if (!it.Valid()) {
                        return false;
                    }
                    item.Key = it.GetCurKey();
                    return true;
                }, Sources[item.Source]);
                if (valid) {
                    std::push_heap(Heap.begin(), Heap.end());
                } else {
                    Heap.pop_back();
                }
            } while (Valid() && GetCurKey() == key);
        }

    public:
        static constexpr bool IsForward = Forward;

        THeapIterator() = default;

        template <class TSnapshot>
        THeapIterator(const THullCtxPtr& hullCtx, const TSnapshot* snapshot) {
            if (snapshot) {
                snapshot->AddToHeap(hullCtx, *this);
            }
        }

        template <class TIter>
        size_t Add(TIter&& iter) {
            Sources.emplace_back(std::forward<TIter>(iter));
            return Sources.size() - 1;
        }

        // A streaming source that ran out of records can rejoin the heap when its next batch arrives.
        void ActivateSource(size_t source) {
            std::visit([&](const auto& it) {
                Y_DEBUG_ABORT_UNLESS(it.Valid());
                Heap.push_back({it.GetCurKey(), source});
            }, Sources.at(source));
            std::push_heap(Heap.begin(), Heap.end());
        }

        bool Valid() const { return !Heap.empty(); }

        TKey GetCurKey() const {
            Y_DEBUG_ABORT_UNLESS(Valid());
            return Heap.front().Key;
        }

        template <class TMerger>
        void PutToMergerAndAdvance(TMerger* merger) {
            Move(merger);
        }

        // A point lookup consumes only this key, in the same source order as a forward scan.
        // Seek again before starting a scan.
        template <class TMerger>
        bool PutExactToMerger(const TKey& key, TMerger* merger) requires Forward {
            Heap.clear();
            bool found = false;
            for (auto& source : Sources) {
                std::visit([&](auto& it) {
                    if constexpr (requires { it.PutExactToMerger(key, merger); }) {
                        found |= it.PutExactToMerger(key, merger);
                    } else {
                        it.Seek(key);
                        while (it.Valid() && it.GetCurKey() == key) {
                            it.template PutToMergerAndAdvance<true>(merger);
                            found = true;
                        }
                    }
                }, source);
            }
            return found;
        }

        void Next() requires Forward { Move(nullptr); }
        void Prev() requires (!Forward) { Move(nullptr); }

        void Seek(const TKey& key) {
            SeekEach([&](auto& it) {
                if constexpr (!Forward && requires { it.SeekForPrev(key); }) {
                    it.SeekForPrev(key);
                } else {
                    it.Seek(key);
                    if constexpr (!Forward) {
                        if (!it.Valid() || key < it.GetCurKey()) {
                            it.Prev();
                        }
                    }
                }
            });
        }

        void SeekToFirst() requires Forward {
            SeekEach([](auto& it) { it.SeekToFirst(); });
        }

        void SeekToLast() requires (!Forward) {
            SeekEach([](auto& it) { it.SeekToLast(); });
        }

        template <class TMerger, class TCallback>
        void Walk(std::optional<TKey> key, TMerger* merger, TCallback&& callback) {
            if (key) {
                Seek(*key);
            }
            while (Valid()) {
                const TKey curKey = GetCurKey();
                PutToMergerAndAdvance(merger);
                merger->Finish();
                const bool proceed = callback(curKey, merger);
                merger->Clear();
                if (!proceed) {
                    break;
                }
            }
        }

        void DumpAll(IOutputStream& str) const {
            for (const auto& source : Sources) {
                std::visit([&](const auto& it) { it.DumpAll(str); }, source);
            }
        }
    };

} // NKikimr
