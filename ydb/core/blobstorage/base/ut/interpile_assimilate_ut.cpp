#include <ydb/core/blobstorage/base/blobstorage_events.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <algorithm>

namespace NKikimr {
namespace {

using TResult = TEvBlobStorage::TEvAssimilateResult;

std::unique_ptr<TEvInterpileAssimilateResult> PassThroughWire(const TEvInterpileAssimilateResult& ev) {
    auto res = NActors::MakeEventUnique<TEvInterpileAssimilateResult>();
    EXPECT_TRUE(res->Record.ParseFromString(ev.Record.SerializeAsString()));
    return res;
}

TEST(InterpileAssimilate, PageRoundTrip) {
    for (const bool reverse : {false, true}) {
        TResult page(NKikimrProto::OK);
        page.Blocks = {{1, 5}, {Max<ui64>(), Max<ui32>()}};
        page.Barriers = {
            {.TabletId = 1, .Channel = 0, .Soft = {1, 2, 3, 4}, .Hard = {5, 6, 7, 8}},
            {.TabletId = 1, .Channel = 255, .Soft = {1, 0, 0, 0}},
            {.TabletId = 2, .Channel = 3, .Hard = {0, 0, 0, 1}},
        };
        ui32 flags = 0;
        for (const ui64 tabletId : {ui64(1), ui64(2), ui64(72075186224037888), Max<ui64>()}) {
            for (const ui32 generation : {0u, 1u, Max<ui32>()}) {
                for (const ui32 step : {1u, 2u, 3u, Max<ui32>()}) {
                    for (const ui32 cookie : {0u, 1u, TLogoBlobID::MaxCookie}) {
                        ++flags;
                        page.Blobs.push_back({
                            .Id = TLogoBlobID(tabletId, generation, step, cookie % 3, 100 + cookie % 7, cookie),
                            .Keep = bool(flags & 1),
                            .DoNotKeep = bool(flags & 2),
                            .HasData = bool(flags & 4),
                        });
                    }
                }
            }
        }
        std::sort(page.Blobs.begin(), page.Blobs.end(), [&](const auto& x, const auto& y) {
            return reverse ? y.Id < x.Id : x.Id < y.Id;
        });

        const auto message = PassThroughWire(TEvInterpileAssimilateResult(page, reverse));
        const auto res = message->MakeResult(reverse);
        EXPECT_EQ(res->Print(true), page.Print(true));
        EXPECT_EQ(res->ReplyBytes, message->Record.ByteSizeLong());
    }
}

TEST(InterpileAssimilate, NeighbouringBlobsAreSmall) {
    TResult page(NKikimrProto::OK);
    constexpr ui32 numBlobs = 1000;
    for (ui32 step = numBlobs; step; --step) {
        page.Blobs.push_back({.Id = TLogoBlobID(72075186224037888, 1, step, 0, 100, 0)});
    }
    EXPECT_LT(TEvInterpileAssimilateResult(page, true).Record.ByteSizeLong(), numBlobs * 16);
}

TEST(InterpileAssimilate, ErrorRoundTrip) {
    const TResult page(NKikimrProto::RACE, "other generation");
    const auto message = PassThroughWire(TEvInterpileAssimilateResult(page, true));
    EXPECT_EQ(message->MakeResult(true)->Print(true), page.Print(true));
}

} // anonymous
} // NKikimr
