#include "vdisk_costmodel.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

    Y_UNIT_TEST_SUITE(TVDiskCostModel) {
        const TCostModel Model(8'333, 128'000'000, 128'000'000, 524'288, 524'288, 524'288,
            TBlobStorageGroupType::ErasureNone);
        const TVDiskID VDiskId(1, 1, 0, 0, 0);
        // The huge threshold includes the 8-byte disk blob header.
        constexpr ui32 Sizes[] = {4'096, 524'279, 524'280, 524'288};

        Y_UNIT_TEST(VPatchDiffCost) {
            for (ui32 size : Sizes) {
                const TLogoBlobID original(1, 1, 1, 0, size, 0, 1);
                const TLogoBlobID patched(1, 1, 2, 0, size, 0, 1);
                const TEvBlobStorage::TEvVPatchDiff ev(original, patched, VDiskId, 0, TInstant::Max(), Nothing());
                UNIT_ASSERT_VALUES_EQUAL_C(Model.CalculateCost(ev), Model.GetCost(ev), "size# " << size);
                if (size == 4'096) {
                    UNIT_ASSERT_VALUES_EQUAL(Model.GetCost(ev), 16'730'000);
                }
            }
        }

        Y_UNIT_TEST(VPatchXorDiffCost) {
            const TLogoBlobID original(1, 1, 1, 0, 4'194'304, 0, 5);
            const TLogoBlobID patched(1, 1, 2, 0, 4'194'304, 0, 5);
            for (ui32 size : Sizes) {
                TEvBlobStorage::TEvVPatchXorDiff ev(original, patched, VDiskId, 1, TInstant::Max(), Nothing());
                ev.AddDiff(0, TRcBuf(TString(size / 2, 'a')));
                ev.AddDiff(size / 2, TRcBuf(TString(size - size / 2, 'b')));
                UNIT_ASSERT_VALUES_EQUAL_C(Model.CalculateCost(ev), Model.GetCost(ev), "size# " << size);
                if (size == 4'096) {
                    UNIT_ASSERT_VALUES_EQUAL(Model.GetCost(ev), 8'365'000);
                }
            }
        }

        Y_UNIT_TEST(AsyncVPutCost) {
            for (ui32 size : Sizes) {
                const TLogoBlobID id(1, 1, 1, 0, size, 0, 1);
                const TEvBlobStorage::TEvVPut ev(id, TRope(TString(size, 'a')), VDiskId, false, nullptr,
                    TInstant::Max(), NKikimrBlobStorage::AsyncBlob, false);
                bool logPut = false;
                UNIT_ASSERT_VALUES_EQUAL_C(Model.CalculateCost(ev), Model.GetCost(ev, &logPut), "size# " << size);
                UNIT_ASSERT_VALUES_EQUAL(logPut, size < 524'280);
            }
        }
    }

} // namespace NKikimr
