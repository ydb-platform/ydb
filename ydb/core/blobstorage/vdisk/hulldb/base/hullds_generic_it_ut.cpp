#include "hullds_heap_it.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_ut.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/deque.h>
#include <util/stream/null.h>

// change to Cerr if you want logging
#define STR Cnull

using namespace NKikimr;

Y_UNIT_TEST_SUITE(THullDsGenericNWayIt) {

    struct TBatchIterator {
        TDeque<int>& Batch;

        bool Valid() const { return !Batch.empty(); }
        int GetCurKey() const { return Batch.front(); }

        template <bool Forward, class TMerger>
        void PutToMergerAndAdvance(TMerger* merger) {
            static_assert(Forward);
            merger->push_back(GetCurKey());
            Batch.pop_front();
        }
    };

    Y_UNIT_TEST(RefilledSourceRejoinsAtItsNextKey) {
        TDeque<int> first{1, 3};
        TDeque<int> second{1};
        THeapIterator<int, true, TBatchIterator> it;
        const auto a = it.Add(TBatchIterator{first});
        const auto b = it.Add(TBatchIterator{second});
        it.ActivateSource(a);
        it.ActivateSource(b);
        TVector<int> records;
        it.PutToMergerAndAdvance(&records);
        UNIT_ASSERT_VALUES_EQUAL(records, (TVector<int>{1, 1}));
        UNIT_ASSERT_VALUES_EQUAL(it.GetCurKey(), 3);

        second.push_back(2);
        it.ActivateSource(b);
        it.PutToMergerAndAdvance(&records);
        it.PutToMergerAndAdvance(&records);
        UNIT_ASSERT(!it.Valid());

        first.push_back(4);
        it.ActivateSource(a);
        it.PutToMergerAndAdvance(&records);
        UNIT_ASSERT_VALUES_EQUAL(records, (TVector<int>{1, 1, 2, 3, 4}));
        UNIT_ASSERT(!it.Valid());
    }

    Y_UNIT_TEST(ForwardIteration) {
        TIntContainer ds1(TVector<int>{1, 4, 5, 7, 8, 10});
        TIntContainer ds2(TVector<int>{2, 4, 5, 6, 8, 9, 10, 11, 15});
        TIntContainer ds3(TVector<int>{4, 6, 8, 9});

        TVector<int> allData;
        THeapIterator<int, true, TVectorIt> it;
        for (auto* data : {&ds1, &ds2, &ds3}) {
            it.Add(TVectorIt(nullptr, data));
        }
        // full iteration
        it.SeekToFirst();
        while (it.Valid()) {
            STR << it.GetCurKey() << " ";
            allData.push_back(it.GetCurKey());
            it.Next();
        }
        STR << "\n";
        UNIT_ASSERT_EQUAL(allData, TVector<int>({1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 15}));

        // selected Seeks
        it.Seek(-1);
        UNIT_ASSERT(it.Valid() && it.GetCurKey() == 1);
        it.Seek(1);
        UNIT_ASSERT(it.Valid() && it.GetCurKey() == 1);
        it.Seek(3);
        UNIT_ASSERT(it.Valid() && it.GetCurKey() == 4);
        it.Seek(10);
        UNIT_ASSERT(it.Valid() && it.GetCurKey() == 10);
        it.Seek(15);
        UNIT_ASSERT(it.Valid() && it.GetCurKey() == 15);
        it.Seek(20);
        UNIT_ASSERT(!it.Valid());

        // copy iterator
        it.Seek(10);
        auto it2 = it;
        UNIT_ASSERT(it2.Valid() && it2.GetCurKey() == 10);
        allData.clear();
        while (it2.Valid()) {
            allData.push_back(it2.GetCurKey());
            it2.Next();
        }
        UNIT_ASSERT_EQUAL(allData, TVector<int>({10, 11, 15}));
    }

    Y_UNIT_TEST(ForwardCopyAssignment) {
        using TIterator = THeapIterator<int, true, TVectorIt>;
        TIntContainer ds1(TVector<int>{1, 4, 7});
        TIntContainer ds2(TVector<int>{2, 4, 8});
        TIntContainer oldData(TVector<int>{100});
        TIterator assigned;
        assigned.Add(TVectorIt(nullptr, &oldData));
        assigned.SeekToFirst();

        {
            TIterator source;
            source.Add(TVectorIt(nullptr, &ds1));
            source.Add(TVectorIt(nullptr, &ds2));
            source.Seek(4);
            UNIT_ASSERT(&(assigned = source) == &assigned);
            UNIT_ASSERT(assigned.Valid() && assigned.GetCurKey() == 4);

            source.Next();
            UNIT_ASSERT(source.Valid() && source.GetCurKey() == 7);
            UNIT_ASSERT(assigned.Valid() && assigned.GetCurKey() == 4);

            const TIterator& self = assigned;
            UNIT_ASSERT(&(assigned = self) == &assigned);
            UNIT_ASSERT(assigned.Valid() && assigned.GetCurKey() == 4);
        }

        TVector<int> allData;
        while (assigned.Valid()) {
            allData.push_back(assigned.GetCurKey());
            assigned.Next();
        }
        UNIT_ASSERT_EQUAL(allData, TVector<int>({4, 7, 8}));

        assigned.SeekToFirst();
        const TIterator empty;
        UNIT_ASSERT(&(assigned = empty) == &assigned);
        UNIT_ASSERT(!assigned.Valid());
    }

    Y_UNIT_TEST(BackwardIteration) {
        TIntContainer ds1(TVector<int>{1, 4, 5, 7, 8, 10});
        TIntContainer ds2(TVector<int>{2, 4, 5, 6, 8, 9, 10, 11, 15});
        TIntContainer ds3(TVector<int>{4, 6, 8, 9});

        TVector<int> allData;
        THeapIterator<int, false, TVectorIt> it;
        for (auto* data : {&ds1, &ds2, &ds3}) {
            it.Add(TVectorIt(nullptr, data));
        }
        // full iteration
        it.Seek(17);
        while (it.Valid()) {
            STR << it.GetCurKey() << " ";
            allData.push_back(it.GetCurKey());
            it.Prev();
        }
        STR << "\n";
        UNIT_ASSERT_EQUAL(allData, TVector<int>({15, 11, 10, 9, 8, 7, 6, 5, 4, 2, 1}));

        // selected Seeks
        it.Seek(-1);
        UNIT_ASSERT(!it.Valid());
        it.Seek(1);
        UNIT_ASSERT(it.Valid() && it.GetCurKey() == 1);
        it.Seek(3);
        UNIT_ASSERT(it.Valid() && it.GetCurKey() == 2);
        it.Seek(10);
        UNIT_ASSERT(it.Valid() && it.GetCurKey() == 10);
        it.Seek(15);
        UNIT_ASSERT(it.Valid() && it.GetCurKey() == 15);
        it.Seek(20);
        UNIT_ASSERT(it.Valid() && it.GetCurKey() == 15);

        // copy iterator
        it.Seek(10);
        auto it2 = it;
        UNIT_ASSERT(it2.Valid() && it2.GetCurKey() == 10);
        allData.clear();
        while (it2.Valid()) {
            allData.push_back(it2.GetCurKey());
            it2.Prev();
        }
        UNIT_ASSERT_EQUAL(allData, TVector<int>({10, 9, 8, 7, 6, 5, 4, 2, 1}));
    }

    Y_UNIT_TEST(BackwardCopyAssignment) {
        using TIterator = THeapIterator<int, false, TVectorIt>;
        TIntContainer ds1(TVector<int>{1, 4, 7});
        TIntContainer ds2(TVector<int>{2, 4, 8});
        TIntContainer oldData(TVector<int>{100});
        TIterator assigned;
        assigned.Add(TVectorIt(nullptr, &oldData));
        assigned.Seek(100);

        {
            TIterator source;
            source.Add(TVectorIt(nullptr, &ds1));
            source.Add(TVectorIt(nullptr, &ds2));
            source.Seek(7);
            UNIT_ASSERT(&(assigned = source) == &assigned);
            UNIT_ASSERT(assigned.Valid() && assigned.GetCurKey() == 7);

            source.Prev();
            UNIT_ASSERT(source.Valid() && source.GetCurKey() == 4);
            UNIT_ASSERT(assigned.Valid() && assigned.GetCurKey() == 7);

            const TIterator& self = assigned;
            UNIT_ASSERT(&(assigned = self) == &assigned);
            UNIT_ASSERT(assigned.Valid() && assigned.GetCurKey() == 7);
        }

        TVector<int> allData;
        while (assigned.Valid()) {
            allData.push_back(assigned.GetCurKey());
            assigned.Prev();
        }
        UNIT_ASSERT_EQUAL(allData, TVector<int>({7, 4, 2, 1}));

        assigned.Seek(8);
        const TIterator empty;
        UNIT_ASSERT(&(assigned = empty) == &assigned);
        UNIT_ASSERT(!assigned.Valid());
    }
}


