/**
 * Non-metric Space Library
 *
 * Main developers: Bilegsaikhan Naidan, Leonid Boytsov, Yury Malkov, Ben Frederickson, David Novak
 *
 * For the complete list of contributors and further details see:
 * https://github.com/nmslib/nmslib
 *
 * Copyright (c) 2013-2018
 *
 * This code is released under the
 * Apache License Version 2.0 http://www.apache.org/licenses/.
 *
 */
/*
*
* A Hierarchical Navigable Small World (HNSW) approach.
*
* The main publication is (available on arxiv: http://arxiv.org/abs/1603.09320):
* "Efficient and robust approximate nearest neighbor search using Hierarchical Navigable Small World graphs" by Yu. A. Malkov, D. A. Yashunin
* This code was contributed by Yu. A. Malkov. It also was used in tests from the paper.
*
*
*/

#include "method/hnsw.h"
#include "method/hnsw_distfunc_opt_impl_inline.h"
#include "knnquery.h"
#include "ported_boost_progress.h"
#include "rangequery.h"

#include "portable_prefetch.h"
#include "space.h"

#include "sort_arr_bi.h"

#include <new>

#define MERGE_BUFFER_ALGO_SWITCH_THRESHOLD 100

#include <algorithm> // std::min
#include <limits>
#include <vector>

//#define DIST_CALC
namespace similarity {


    template <typename dist_t>
    void
    Hnsw<dist_t>::SearchOld(KNNQuery<dist_t> *query, bool normalize, size_t ef)
    {
        // A filtered caller may request more candidates than the configured
        // efSearch. Widen this query only; the index is shared by readers.
        float *pVectq = (float *)((char *)query->QueryObject()->data());
        TMP_RES_ARRAY(TmpRes);
        size_t qty = query->QueryObject()->datalength() >> 2;

        // Normalization must not modify the caller's query object, which may be
        // reused or inspected after the search, so normalize a private copy.
        vector<float> normalizedQueryVect;
        if (normalize) {
            normalizedQueryVect.assign(pVectq, pVectq + qty);
            pVectq = normalizedQueryVect.data();
            NormalizeVect(pVectq, qty);
        }

        VisitedList *vl = visitedlistpool->getFreeVisitedList();
        vl_type *massVisited = vl->mass;
        vl_type currentV = vl->curV;

        int maxlevel1 = maxlevel_;
        int curNodeNum = enterpointId_;
        dist_t curdist = (fstdistfunc_(
            pVectq, (float *)(data_level0_memory_ + enterpointId_ * memoryPerObject_ + offsetData_ + 16), qty, TmpRes));

        for (int i = maxlevel1; i > 0; i--) {
            bool changed = true;
            while (changed) {
                changed = false;
                int *data = (int *)(linkLists_[curNodeNum] + (maxM_ + 1) * (i - 1) * sizeof(int));
                int size = *data;
                for (int j = 1; j <= size; j++) {
                    PREFETCH(data_level0_memory_ + (*(data + j)) * memoryPerObject_ + offsetData_, _MM_HINT_T0);
                }
#ifdef DIST_CALC
                query->distance_computations_ += size;
#endif

                for (int j = 1; j <= size; j++) {
                    int tnum = *(data + j);

                    dist_t d = (fstdistfunc_(
                        pVectq, (float *)(data_level0_memory_ + tnum * memoryPerObject_ + offsetData_ + 16), qty, TmpRes));
                    if (d < curdist) {
                        curdist = d;
                        curNodeNum = tnum;
                        changed = true;
                    }
                }
            }
        }

        priority_queue<EvaluatedMSWNodeInt<dist_t>> candidateQueuei; // the set of elements which we can use to evaluate

        priority_queue<EvaluatedMSWNodeInt<dist_t>> closestDistQueuei; // The set of closest found elements
        // EvaluatedMSWNodeInt<dist_t> evi(curdist, curNodeNum);
        candidateQueuei.emplace(-curdist, curNodeNum);

        closestDistQueuei.emplace(curdist, curNodeNum);

        // query->CheckAndAddToResult(curdist, new Object(data_level0_memory_ + (curNodeNum)*memoryPerObject_ + offsetData_));
        query->CheckAndAddToResult(curdist, data_rearranged_[curNodeNum]);
        massVisited[curNodeNum] = currentV;

        while (!candidateQueuei.empty()) {
            EvaluatedMSWNodeInt<dist_t> currEv = candidateQueuei.top(); // This one was already compared to the query

            dist_t lowerBound = closestDistQueuei.top().getDistance();
            if ((-currEv.getDistance()) > lowerBound) {
                break;
            }

            candidateQueuei.pop();
            curNodeNum = currEv.element;
            int *data = (int *)(data_level0_memory_ + curNodeNum * memoryPerObject_ + offsetLevel0_);
            int size = *data;
            PREFETCH((char *)(massVisited + *(data + 1)), _MM_HINT_T0);
            PREFETCH((char *)(massVisited + *(data + 1) + 64), _MM_HINT_T0);
            PREFETCH(data_level0_memory_ + (*(data + 1)) * memoryPerObject_ + offsetData_, _MM_HINT_T0);
            PREFETCH((char *)(data + 2), _MM_HINT_T0);

            for (int j = 1; j <= size; j++) {
                int tnum = *(data + j);
                PREFETCH((char *)(massVisited + *(data + j + 1)), _MM_HINT_T0);
                PREFETCH(data_level0_memory_ + (*(data + j + 1)) * memoryPerObject_ + offsetData_, _MM_HINT_T0);
                if (!(massVisited[tnum] == currentV)) {
#ifdef DIST_CALC
                    query->distance_computations_++;
#endif
                    massVisited[tnum] = currentV;
                    char *currObj1 = (data_level0_memory_ + tnum * memoryPerObject_ + offsetData_);
                    dist_t d = (fstdistfunc_(pVectq, (float *)(currObj1 + 16), qty, TmpRes));
                    if (closestDistQueuei.top().getDistance() > d || closestDistQueuei.size() < ef) {
                        candidateQueuei.emplace(-d, tnum);
                        PREFETCH(data_level0_memory_ + candidateQueuei.top().element * memoryPerObject_ + offsetLevel0_,
                                     _MM_HINT_T0);
                        // query->CheckAndAddToResult(d, new Object(currObj1));
                        query->CheckAndAddToResult(d, data_rearranged_[tnum]);
                        closestDistQueuei.emplace(d, tnum);

                        if (closestDistQueuei.size() > ef) {
                            closestDistQueuei.pop();
                        }
                    }
                }
            }
        }
        visitedlistpool->releaseVisitedList(vl);
    }

    template <typename dist_t>
    void
    Hnsw<dist_t>::SearchV1Merge(KNNQuery<dist_t>* query, bool normalize, size_t ef) const
    {
        // A filtered caller may request more candidates than the configured
        // efSearch. Widen this query only; the index is shared by readers.
        float *pVectq = (float *)((char *)query->QueryObject()->data());
        TMP_RES_ARRAY(TmpRes);
        size_t qty = query->QueryObject()->datalength() >> 2;

        // Normalization must not modify the caller's query object, which may be
        // reused or inspected after the search, so normalize a private copy.
        vector<float> normalizedQueryVect;
        if (normalize) {
            normalizedQueryVect.assign(pVectq, pVectq + qty);
            pVectq = normalizedQueryVect.data();
            NormalizeVect(pVectq, qty);
        }

        const auto vectorFor = [&](int node) {
            return data_level0_memory_ + size_t(node) * memoryPerObject_ + offsetData_ + 16;
        };
        const auto distance = [&](int node) -> dist_t {
            return fstdistfunc_(pVectq, reinterpret_cast<const float*>(vectorFor(node)), qty, TmpRes);
        };
        [[maybe_unused]] const auto computed = SearchV1MergeImpl(query->GetK(), ef, qty, qty * sizeof(float),
            vectorFor, distance, [&](int node, dist_t score) {
                query->CheckAndAddToResult(score, data_rearranged_[node]);
            });
#ifdef DIST_CALC
        query->distance_computations_ += computed;
#endif
    }

    template <typename dist_t>
    bool Hnsw<dist_t>::SearchByteL2(KNNQuery<dist_t>* query, size_t ef, std::vector<ByteL2Result>* byteResults) const {
        const auto storage = std::atomic_load(&byteL2Storage_);
        if (!storage) {
            return false;
        }
        const auto* object = query->QueryObject();
        const auto qty = byteL2Dimension_;
        if (object->datalength() != qty * sizeof(float)) {
            return false;
        }

        alignas(32) uint8_t smallQuery[256];
        std::vector<uint8_t> largeQuery;
        uint8_t* packed = smallQuery;
        if (qty > sizeof(smallQuery)) {
            try {
                largeQuery.resize(qty);
            } catch (const std::bad_alloc&) {
                return false;
            }
            packed = largeQuery.data();
        }
        if (!EncodeLosslessL2Bytes(reinterpret_cast<const float*>(object->data()), packed, qty)) {
            return false;
        }

        const auto vectorFor = [&](int node) {
            return storage->Data.data() + size_t(node) * qty;
        };
        const auto distance = [&](int node) {
            return byteL2DistFunc_(packed, vectorFor(node), qty);
        };
        [[maybe_unused]] const auto computed = SearchV1MergeImpl(query->GetK(), ef, qty, qty,
            vectorFor, distance, [&](int node, uint32_t score) {
                const auto* candidate = data_rearranged_[node];
                if (byteResults) {
                    byteResults->emplace_back(candidate->id(), score);
                } else {
                    query->CheckAndAddToResult(static_cast<dist_t>(score), candidate);
                }
            });
#ifdef DIST_CALC
        query->distance_computations_ += computed;
#endif
        return true;
    }

    template <typename dist_t>
    template <typename TVectorFor, typename TDistance, typename TAddResult>
    size_t Hnsw<dist_t>::SearchV1MergeImpl(size_t k, size_t ef, size_t dimension, size_t vectorBytes,
                                         TVectorFor vectorFor, TDistance distance, TAddResult addResult) const {
        using TDistanceValue = decltype(distance(0));
        size_t computed = 0;

        const auto releaseVisitedList = [this](VisitedList* list) {
            visitedlistpool->releaseVisitedList(list);
        };
        const std::unique_ptr<VisitedList, decltype(releaseVisitedList)> vl(
            visitedlistpool->getFreeVisitedList(), releaseVisitedList);
        vl_type *massVisited = vl->mass;
        vl_type currentV = vl->curV;

        int maxlevel1 = maxlevel_;
        int curNodeNum = enterpointId_;
        auto curdist = distance(enterpointId_);

        for (int i = maxlevel1; i > 0; i--) {
            bool changed = true;
            while (changed) {
                changed = false;
                int *data = (int *)(linkLists_[curNodeNum] + (maxM_ + 1) * (i - 1) * sizeof(int));
                int size = *data;
                for (int j = 1; j <= size; j++) {
                    PREFETCH(reinterpret_cast<const char*>(vectorFor(data[j])), _MM_HINT_T0);
                }
#ifdef DIST_CALC
                computed += size;
#endif

                for (int j = 1; j <= size; j++) {
                    int tnum = *(data + j);

                    const auto d = distance(tnum);
                    if (d < curdist) {
                        curdist = d;
                        curNodeNum = tnum;
                        changed = true;
                    }
                }
            }
        }

        SortArrBI<TDistanceValue, int> sortedArr(ef);
        sortedArr.push_unsorted_grow(curdist, curNodeNum);

        int_fast32_t currElem = 0;

        typedef typename SortArrBI<TDistanceValue, int>::Item QueueItem;
        vector<QueueItem> &queueData = sortedArr.get_data();
        vector<QueueItem> itemBuff(1 + max(maxM_, maxM0_));

        // Wide vectors span many cache lines. Fetch a bounded number of future
        // neighbors before calculating their distances, without warming vectors
        // that this search has already visited.
        const bool prefetchWideVectors = dimension >= 128;
        constexpr int PrefetchAhead = 4;
        const size_t prefetchBytes = std::min(vectorBytes, size_t{256});
        const auto prefetchVector = [&](int node) {
            const auto* vector = reinterpret_cast<const char*>(vectorFor(node));
            for (size_t offset = 0; offset < prefetchBytes; offset += 64) {
                PREFETCH(vector + offset, _MM_HINT_T0);
            }
            // Cover the end of the bounded prefix even for unaligned vectors.
            if (prefetchBytes) {
                PREFETCH(vector + prefetchBytes - 1, _MM_HINT_T0);
            }
        };

        massVisited[curNodeNum] = currentV;

        while (currElem < min(sortedArr.size(), ef)) {
            auto &e = queueData[currElem];
            CHECK(!e.used);
            e.used = true;
            curNodeNum = e.data;
            ++currElem;

            size_t itemQty = 0;
            const auto topKey = sortedArr.top_key();

            int *data = (int *)(data_level0_memory_ + curNodeNum * memoryPerObject_ + offsetLevel0_);
            int size = *data;
            if (prefetchWideVectors) {
                for (int j = 1; j <= size; ++j) {
                    PREFETCH(reinterpret_cast<const char*>(massVisited + data[j]), _MM_HINT_T0);
                }
                for (int j = 1; j <= std::min(size, PrefetchAhead); ++j) {
                    if (massVisited[data[j]] != currentV) {
                        prefetchVector(data[j]);
                    }
                }
            } else if (size) {
                PREFETCH(reinterpret_cast<const char*>(massVisited + data[1]), _MM_HINT_T0);
                PREFETCH(reinterpret_cast<const char*>(vectorFor(data[1])), _MM_HINT_T0);
            }

            for (int j = 1; j <= size; j++) {
                int tnum = *(data + j);
                const int future = j + (prefetchWideVectors ? PrefetchAhead : 1);
                if (future <= size) {
                    const int nextNode = data[future];
                    if (prefetchWideVectors) {
                        if (massVisited[nextNode] != currentV) {
                            prefetchVector(nextNode);
                        }
                    } else {
                        PREFETCH(reinterpret_cast<const char*>(massVisited + nextNode), _MM_HINT_T0);
                        PREFETCH(reinterpret_cast<const char*>(vectorFor(nextNode)), _MM_HINT_T0);
                    }
                }
                if (!(massVisited[tnum] == currentV)) {
#ifdef DIST_CALC
                    ++computed;
#endif
                    massVisited[tnum] = currentV;
                    const auto d = distance(tnum);

                    if (d < topKey || sortedArr.size() < ef) {
                        CHECK_MSG(itemBuff.size() > itemQty,
                                  "Perhaps a bug: buffer size is not enough " + 
                                  ConvertToString(itemQty) + " >= " + ConvertToString(itemBuff.size()));
                        itemBuff[itemQty++] = QueueItem(d, tnum);
                    }
                }
            }

            if (itemQty) {
                PREFETCH(const_cast<const char *>(reinterpret_cast<char *>(&itemBuff[0])), _MM_HINT_T0);
                std::sort(itemBuff.begin(), itemBuff.begin() + itemQty);

                size_t insIndex = 0;
                if (itemQty > MERGE_BUFFER_ALGO_SWITCH_THRESHOLD) {
                    insIndex = sortedArr.merge_with_sorted_items(&itemBuff[0], itemQty);

                    if (insIndex < currElem) {
                        currElem = insIndex;
                    }
                } else {
                    for (size_t ii = 0; ii < itemQty; ++ii) {
                        size_t insIndex = sortedArr.push_or_replace_non_empty_exp(itemBuff[ii].key, itemBuff[ii].data);
                        if (insIndex < currElem) {
                            currElem = insIndex;
                        }
                    }
                }
                // because itemQty > 1, there would be at least item in sortedArr
                PREFETCH(data_level0_memory_ + sortedArr.top_item().data * memoryPerObject_ + offsetLevel0_, _MM_HINT_T0);
            }
            // To ensure that we either reach the end of the unexplored queue or currElem points to the first unused element
            while (currElem < sortedArr.size() && queueData[currElem].used == true)
                ++currElem;
        }

        for (size_t i = 0; i < k && i < sortedArr.size(); ++i) {
            addResult(queueData[i].data, queueData[i].key);
        }
        return computed;
    }

    template class Hnsw<float>;
    template class Hnsw<int>;
}
