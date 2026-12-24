#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_mask.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/map.h>
#include <util/generic/vector.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

Y_UNIT_TEST_SUITE(THostMaskTest)
{
    Y_UNIT_TEST(ShouldSetGetResetAndCount)
    {
        THostMask mask;
        UNIT_ASSERT(mask.Empty());
        UNIT_ASSERT_VALUES_EQUAL(0u, mask.Count());

        mask.Set(0);
        mask.Set(3);
        mask.Set(31);

        UNIT_ASSERT(mask.Get(0));
        UNIT_ASSERT(!mask.Get(1));
        UNIT_ASSERT(mask.Get(3));
        UNIT_ASSERT(mask.Get(31));
        UNIT_ASSERT_VALUES_EQUAL(3u, mask.Count());

        mask.Reset(3);
        UNIT_ASSERT(!mask.Get(3));
        UNIT_ASSERT_VALUES_EQUAL(2u, mask.Count());
    }

    Y_UNIT_TEST(ShouldUpdate)
    {
        THostMask mask;

        // Update with true sets the bit.
        mask.Update(2, true);
        UNIT_ASSERT(mask.Get(2));
        UNIT_ASSERT_VALUES_EQUAL(1u, mask.Count());

        // Update with true again is idempotent.
        mask.Update(2, true);
        UNIT_ASSERT(mask.Get(2));
        UNIT_ASSERT_VALUES_EQUAL(1u, mask.Count());

        // Update with false resets the bit.
        mask.Update(2, false);
        UNIT_ASSERT(!mask.Get(2));
        UNIT_ASSERT(mask.Empty());

        // Update with false on an already unset bit is a no-op.
        mask.Update(5, false);
        UNIT_ASSERT(!mask.Get(5));
        UNIT_ASSERT(mask.Empty());

        // Update the highest valid host index.
        mask.Update(31, true);
        UNIT_ASSERT(mask.Get(31));
        UNIT_ASSERT_VALUES_EQUAL(1u, mask.Count());
    }

    Y_UNIT_TEST(ShouldMakeAll)
    {
        UNIT_ASSERT(THostMask::MakeAll(0).Empty());
        UNIT_ASSERT_VALUES_EQUAL(5u, THostMask::MakeAll(5).Count());
        UNIT_ASSERT_VALUES_EQUAL(32u, THostMask::MakeAll(32).Count());
    }

    Y_UNIT_TEST(ShouldMakeOne)
    {
        auto mask = THostMask::MakeOne(7);
        UNIT_ASSERT_VALUES_EQUAL(1u, mask.Count());
        UNIT_ASSERT(mask.Get(7));
    }

    Y_UNIT_TEST(ShouldMakeFromRoute)
    {
        // A route with distinct source and destination sets both bits.
        auto mask = THostMask::MakeFromRoute(
            THostRoute{.SourceHostIndex = 1, .DestinationHostIndex = 4});
        UNIT_ASSERT_VALUES_EQUAL(2u, mask.Count());
        UNIT_ASSERT(mask.Get(1));
        UNIT_ASSERT(mask.Get(4));
        UNIT_ASSERT(!mask.Get(0));

        // A route where source equals destination collapses to a single bit.
        auto sameHost = THostMask::MakeFromRoute(
            THostRoute{.SourceHostIndex = 2, .DestinationHostIndex = 2});
        UNIT_ASSERT_VALUES_EQUAL(1u, sameHost.Count());
        UNIT_ASSERT(sameHost.Get(2));
    }

    Y_UNIT_TEST(ShouldDoLogicalOps)
    {
        auto first = THostMask::MakeOne(0).Union(THostMask::MakeOne(1));
        auto second = THostMask::MakeOne(1).Union(THostMask::MakeOne(2));

        UNIT_ASSERT_VALUES_EQUAL(1u, first.LogicalAnd(second).Count());
        UNIT_ASSERT(first.LogicalAnd(second).Get(1));

        UNIT_ASSERT_VALUES_EQUAL(3u, first.Union(second).Count());
        UNIT_ASSERT_VALUES_EQUAL(1u, first.Exclude(second).Count());
        UNIT_ASSERT(first.Exclude(second).Get(0));
    }

    Y_UNIT_TEST(ShouldIterateAscending)
    {
        auto mask = THostMask::MakeOne(5).Union(
            THostMask::MakeOne(0).Union(THostMask::MakeOne(2)));

        TVector<THostIndex> seen;
        for (auto host: mask) {
            seen.push_back(host);
        }
        UNIT_ASSERT_VALUES_EQUAL(3u, seen.size());
        UNIT_ASSERT_VALUES_EQUAL(0u, seen[0]);
        UNIT_ASSERT_VALUES_EQUAL(2u, seen[1]);
        UNIT_ASSERT_VALUES_EQUAL(5u, seen[2]);
    }

    Y_UNIT_TEST(ShouldReturnFirst)
    {
        UNIT_ASSERT(!THostMask::MakeEmpty().First().has_value());
        UNIT_ASSERT_VALUES_EQUAL(
            3u,
            *THostMask::MakeOne(7).Union(THostMask::MakeOne(3)).First());
    }

    Y_UNIT_TEST(ShouldCompareHostRoutesLexicographically)
    {
        THostRoute first{.SourceHostIndex = 0, .DestinationHostIndex = 1};
        THostRoute second{.SourceHostIndex = 0, .DestinationHostIndex = 2};
        THostRoute third{.SourceHostIndex = 1, .DestinationHostIndex = 0};

        UNIT_ASSERT(first < second);
        UNIT_ASSERT(second < third);
        UNIT_ASSERT(first < third);
        UNIT_ASSERT(!(second < first));
    }

    Y_UNIT_TEST(ShouldOrderHostRoutesInTMap)
    {
        TMap<THostRoute, int> routes;
        routes[THostRoute{.SourceHostIndex = 1, .DestinationHostIndex = 0}] = 1;
        routes[THostRoute{.SourceHostIndex = 0, .DestinationHostIndex = 0}] = 2;
        routes[THostRoute{.SourceHostIndex = 0, .DestinationHostIndex = 5}] = 3;

        TVector<THostRoute> keys;
        for (const auto& [route, value]: routes) {
            keys.push_back(route);
            Y_UNUSED(value);
        }
        UNIT_ASSERT_VALUES_EQUAL(3u, keys.size());
        UNIT_ASSERT_VALUES_EQUAL(0u, keys[0].SourceHostIndex);
        UNIT_ASSERT_VALUES_EQUAL(0u, keys[0].DestinationHostIndex);
        UNIT_ASSERT_VALUES_EQUAL(0u, keys[1].SourceHostIndex);
        UNIT_ASSERT_VALUES_EQUAL(5u, keys[1].DestinationHostIndex);
        UNIT_ASSERT_VALUES_EQUAL(1u, keys[2].SourceHostIndex);
    }

    Y_UNIT_TEST(ShouldFilterWriteHostsState)
    {
        const auto h0 = THostMask::MakeOne(THostIndex{0});
        const auto h1 = THostMask::MakeOne(THostIndex{1});
        const auto h2 = THostMask::MakeOne(THostIndex{2});
        const auto h3 = THostMask::MakeOne(THostIndex{3});
        // Every mask has a host inside the filter and a host outside.
        const TWriteHostsState state{
            .Requested = h0.Union(h1).Union(h2).Union(h3),
            .WithCopy = h0.Union(h1).Union(h2),
            .Confirmed = h0.Union(h2),
            .Uncertain = h1.Union(h3)};

        const auto filtered = state.Filter(h1.Union(h2));
        UNIT_ASSERT_EQUAL(h1.Union(h2), filtered.Requested);
        UNIT_ASSERT_EQUAL(h1.Union(h2), filtered.WithCopy);
        UNIT_ASSERT_EQUAL(h2, filtered.Confirmed);
        UNIT_ASSERT_EQUAL(h1, filtered.Uncertain);
    }
}

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
