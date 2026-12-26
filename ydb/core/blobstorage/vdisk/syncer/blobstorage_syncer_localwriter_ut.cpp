#include "blobstorage_syncer_localwriter.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_ut.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogformat.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgreader.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgwriter.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/stream/null.h>

#define STR Cnull

namespace NKikimr {

    Y_UNIT_TEST_SUITE(TEvLocalSyncDataTests) {

        struct TTest : public TEvLocalSyncData {
            using TEvLocalSyncData::Squeeze;
        };

        Y_UNIT_TEST(SqueezeBlocks1) {
            TFreshAppendixBlocks::TVec vec = {{1, 1}, {3, 4}, {1, 15}};
            TTest::Squeeze(vec);
            TFreshAppendixBlocks::TVec res = {{1, 15}, {3, 4}};
            UNIT_ASSERT(vec == res);
        }

        Y_UNIT_TEST(SqueezeBlocks2) {
            TFreshAppendixBlocks::TVec vec = {};
            TTest::Squeeze(vec);
            TFreshAppendixBlocks::TVec res = {};
            UNIT_ASSERT(vec == res);
        }

        Y_UNIT_TEST(SqueezeBlocks3) {
            TFreshAppendixBlocks::TVec vec = {{4, 7}, {4, 88}, {4, 15}, {4, 2}, {4, 77}};
            TTest::Squeeze(vec);
            TFreshAppendixBlocks::TVec res = {{4, 88}};
            UNIT_ASSERT(vec == res);
        }

        Y_UNIT_TEST(Prepare) {
            using namespace NSyncLog;
            TTestContexts contexts(8 << 20);
            const auto vctx = contexts.GetVCtx();
            const auto& gtype = vctx->Top->GType;

            TVector<TLogoBlobID> ids; // in the descending order, i.e. opposite to the one of the result
            for (ui32 step = 100; ids.size() < 3; --step) {
                UNIT_ASSERT(step);
                const TLogoBlobID id(1, 1, step, 0, 100, 0);
                if (TIngress::MustKnowAboutLogoBlob(vctx->Top.get(), vctx->ShortSelfVDisk, id)) {
                    ids.push_back(id);
                }
            }

            TNaiveFragmentWriter writer;
            char buf[MaxRecFullSize];
            const auto push = [&](ui32 size) {
                writer.Push(reinterpret_cast<const TRecordHdr*>(buf), size);
            };
            push(TSerializeRoutines::SetLogoBlob(gtype, buf, 10, ids[0], TIngress(1)));
            push(TSerializeRoutines::SetBlock(buf, 11, 7, 3, 0));
            push(TSerializeRoutines::SetLogoBlob(gtype, buf, 12, ids[1], TIngress(1)));
            push(TSerializeRoutines::SetLogoBlob(gtype, buf, 13, ids[0], TIngress(2)));
            push(TSerializeRoutines::SetBarrier(buf, 14, 7, 1, 2, 3, 4, 5, true, TBarrierIngress(6)));
            push(TSerializeRoutines::SetBlock(buf, 15, 8, 4, 12345));
            push(TSerializeRoutines::SetLogoBlob(gtype, buf, 16, ids[2], TIngress(4)));

            TEvLocalSyncData ev;
            writer.Finish(&ev.Data);
            ev.Prepare(vctx);

            UNIT_ASSERT(ev.Prepared);
            const auto& batch = *ev.Prepared;
            UNIT_ASSERT_VALUES_EQUAL(batch.Records, 7);
            UNIT_ASSERT_VALUES_EQUAL(batch.Records, TFragmentReader(ev.Data).ListRecords().size());

            UNIT_ASSERT(batch.LogoBlobs);
            TVector<std::pair<TLogoBlobID, ui64>> blobs;
            TFreshAppendixLogoBlobs::TIterator it(contexts.GetHullCtx(), batch.LogoBlobs.get());
            for (it.SeekToFirst(); it.Valid(); it.Next()) {
                blobs.emplace_back(it.GetCurKey().LogoBlobID(), it.GetMemRec().GetIngress().Raw());
            }
            const TVector<std::pair<TLogoBlobID, ui64>> expected{{ids[2], 4}, {ids[1], 1}, {ids[0], 1 | 2}};
            UNIT_ASSERT(blobs == expected);

            // the index is the LSN offset, so it has to count all the records, merged ones included
            UNIT_ASSERT_VALUES_EQUAL(batch.Others.size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(batch.Blocks, 2);
            UNIT_ASSERT_VALUES_EQUAL(batch.Barriers, 1);
            UNIT_ASSERT_VALUES_EQUAL(batch.Others[0].Index, 1);
            const auto& block = std::get<TFreshSyncBatch::TBlock>(batch.Others[0].Record);
            UNIT_ASSERT_VALUES_EQUAL(block.TabletId, 7);
            UNIT_ASSERT_VALUES_EQUAL(block.Generation, 3);
            UNIT_ASSERT_VALUES_EQUAL(block.IssuerGuid, 0);
            UNIT_ASSERT_VALUES_EQUAL(batch.Others[1].Index, 4);
            const auto& barrier = std::get<TFreshSyncBatch::TBarrier>(batch.Others[1].Record);
            UNIT_ASSERT(barrier.Key == TKeyBarrier(7, 1, 2, 3, true));
            UNIT_ASSERT_VALUES_EQUAL(barrier.MemRec.CollectGen, 4);
            UNIT_ASSERT_VALUES_EQUAL(barrier.MemRec.CollectStep, 5);
            UNIT_ASSERT_VALUES_EQUAL(batch.Others[2].Index, 5);
            UNIT_ASSERT_VALUES_EQUAL(std::get<TFreshSyncBatch::TBlock>(batch.Others[2].Record).IssuerGuid, 12345);
        }
    }

} // NKikimr
