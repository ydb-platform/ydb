#include <ydb/core/mind/hive/tx__reassign_tablets.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NHive {
namespace {

class TTestHive : public THive {
public:
    using THive::THive;

    TLeaderTabletInfo& AddTablet(TTabletId id) {
        auto& tablet = Tablets.emplace(std::piecewise_construct,
            std::tuple(id), std::tuple(id, std::ref(*this))).first->second;
        tablet.Type = TTabletTypes::DataShard;
        tablet.State = ETabletState::ReadyToWork;
        tablet.TabletStorageInfo = new TTabletStorageInfo;
        for (ui32 channelId = 0; channelId < 3; ++channelId) {
            TTabletChannelInfo channel;
            channel.Channel = channelId;
            channel.StoragePool = channelId == 2 ? "other" : "pool";
            channel.History.emplace_back(1, 10 + channelId, TInstant::Seconds(id));
            tablet.TabletStorageInfo->Channels.push_back(std::move(channel));
        }
        return tablet;
    }
};

class TSelection : public TTxReassignTablets {
public:
    explicit TSelection(THive* hive)
        : TTxReassignTablets(TActorId(), hive, {})
    {}

    using TTxReassignTablets::Async;
    using TTxReassignTablets::ForcedGroupIds;
    using TTxReassignTablets::GroupId;
    using TTxReassignTablets::SelectOperations;
    using TTxReassignTablets::StoragePool;
    using TTxReassignTablets::TabletChannels;
    using TTxReassignTablets::TabletFilter;
    using TTxReassignTablets::TabletPercent;
};

struct TFixture {
    TIntrusivePtr<TTabletStorageInfo> Storage = [] {
        TIntrusivePtr<TTabletStorageInfo> storage = new TTabletStorageInfo;
        storage->TabletType = TTabletTypes::Hive;
        return storage;
    }();
    TTestHive Hive{Storage.Get(), TActorId()};
    TSelection Selection{&Hive};
};

std::vector<TTabletId> TabletIds(const std::vector<TReassignOperation>& operations) {
    std::vector<TTabletId> ids;
    for (const auto& operation : operations) {
        ids.push_back(operation.TabletId);
    }
    std::sort(ids.begin(), ids.end());
    return ids;
}

} // namespace

Y_UNIT_TEST_SUITE(TReassignTabletSelection) {
    Y_UNIT_TEST(EligibilityInBothSelectionModes) {
        TFixture f;
        auto& tablet = f.Hive.AddTablet(1);
        for (bool explicitId : {false, true}) {
            if (explicitId) {
                f.Selection.TabletFilter.TabletId = TTabletId(1);
            }
            for (auto state : {
                    ETabletState::ReadyToWork,
                    ETabletState::BlockStorage,
                    ETabletState::GroupAssignment,
                    ETabletState::Stopped,
                    ETabletState::Deleting,
            }) {
                tablet.State = state;
                const bool eligible = state == ETabletState::ReadyToWork
                    || state == ETabletState::BlockStorage || state == ETabletState::GroupAssignment;
                UNIT_ASSERT_VALUES_EQUAL(f.Selection.SelectOperations().size(), eligible ? 1 : 0);
            }
            tablet.State = ETabletState::ReadyToWork;
            tablet.BootMode = NKikimrHive::TABLET_BOOT_MODE_EXTERNAL;
            UNIT_ASSERT_VALUES_EQUAL(f.Selection.SelectOperations().size(), 1);
            tablet.SeizedByChild = true;
            UNIT_ASSERT(f.Selection.SelectOperations().empty());
            tablet.SeizedByChild = false;
        }
    }

    Y_UNIT_TEST(ExplicitIdHitAndMiss) {
        TFixture f;
        for (TTabletId id = 1; id <= 100; ++id) {
            f.Hive.AddTablet(id);
        }
        f.Selection.TabletFilter.TabletId = TTabletId(42);
        f.Selection.Async = true;
        auto operations = f.Selection.SelectOperations();
        UNIT_ASSERT_VALUES_EQUAL(operations.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(operations.front().TabletId, 42);
        UNIT_ASSERT(operations.front().TabletChannels == TVector<ui32>({0, 1, 2}));
        UNIT_ASSERT(operations.front().Async);

        f.Selection.TabletFilter.TabletId = TTabletId(101);
        UNIT_ASSERT(f.Selection.SelectOperations().empty());
    }

    Y_UNIT_TEST(ExplicitIdRespectsTabletFilters) {
        TFixture f;
        auto& tablet = f.Hive.AddTablet(1);
        f.Hive.AddTablet(2);
        f.Selection.TabletFilter.TabletId = TTabletId(1);
        f.Selection.TabletFilter.TabletType = TTabletTypes::Hive;
        UNIT_ASSERT(f.Selection.SelectOperations().empty());
        f.Selection.TabletFilter.TabletType = TTabletTypes::DataShard;
        UNIT_ASSERT_VALUES_EQUAL(f.Selection.SelectOperations().size(), 1);
        tablet.State = ETabletState::Deleting;
        UNIT_ASSERT(f.Selection.SelectOperations().empty());
    }

    Y_UNIT_TEST(AllTabletsAndMonostate) {
        TFixture f;
        f.Hive.AddTablet(1);
        f.Hive.AddTablet(2).Type = TTabletTypes::Hive;
        f.Hive.AddTablet(3).State = ETabletState::Deleting;
        f.Hive.AddTablet(4).TabletStorageInfo->Channels.clear();
        // Both the default all-tablets selector and monitoring's monostate
        // query must traverse the full collection and apply the same filters.
        for (bool monostate : {false, true}) {
            if (monostate) {
                f.Selection.TabletFilter.TabletId = std::monostate{};
            }
            f.Selection.TabletFilter.TabletType = TTabletTypes::TypeInvalid;
            UNIT_ASSERT(TabletIds(f.Selection.SelectOperations()) == std::vector<TTabletId>({1, 2}));
            f.Selection.TabletFilter.TabletType = TTabletTypes::DataShard;
            UNIT_ASSERT(TabletIds(f.Selection.SelectOperations()) == std::vector<TTabletId>({1}));
        }
    }

    Y_UNIT_TEST(ChannelFiltersInBothSelectionModes) {
        TFixture f;
        f.Hive.AddTablet(1);
        auto& other = f.Hive.AddTablet(2);
        other.TabletStorageInfo->Channels[1].History.clear();
        for (bool explicitId : {false, true}) {
            if (explicitId) {
                f.Selection.TabletFilter.TabletId = TTabletId(1);
            }
            f.Selection.StoragePool = "pool";
            f.Selection.GroupId = 11;
            f.Selection.TabletChannels = {2, 1};
            auto operations = f.Selection.SelectOperations();
            UNIT_ASSERT_VALUES_EQUAL(operations.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(operations.front().TabletId, 1);
            UNIT_ASSERT(operations.front().TabletChannels == TVector<ui32>({1}));

            f.Selection.GroupId = 12; // Group matches channel 2, but its pool differs.
            UNIT_ASSERT(f.Selection.SelectOperations().empty());
            f.Selection.GroupId = 11;
            f.Selection.TabletChannels = {0};
            UNIT_ASSERT(f.Selection.SelectOperations().empty());
            f.Selection.StoragePool = "missing";
            UNIT_ASSERT(f.Selection.SelectOperations().empty());
        }
    }

    Y_UNIT_TEST(ForcedGroupOrdering) {
        TFixture f;
        f.Hive.AddTablet(1);
        for (bool explicitId : {false, true}) {
            if (explicitId) {
                f.Selection.TabletFilter.TabletId = TTabletId(1);
            }
            f.Selection.TabletChannels = {2, 0, 1};
            f.Selection.ForcedGroupIds = {102, 100, 101};
            f.Selection.StoragePool.clear();
            auto operations = f.Selection.SelectOperations();
            UNIT_ASSERT_VALUES_EQUAL(operations.size(), 1);
            UNIT_ASSERT(operations.front().TabletChannels == TVector<ui32>({2, 0, 1}));
            UNIT_ASSERT(operations.front().ForcedGroups == TVector<ui32>({102, 100, 101}));

            f.Selection.StoragePool = "pool";
            operations = f.Selection.SelectOperations();
            UNIT_ASSERT_VALUES_EQUAL(operations.size(), 1);
            UNIT_ASSERT(operations.front().TabletChannels == TVector<ui32>({0, 1}));
            UNIT_ASSERT(operations.front().ForcedGroups == TVector<ui32>({100, 101}));
        }
    }

    Y_UNIT_TEST(PercentageAndTimestampOrdering) {
        TFixture f;
        f.Hive.AddTablet(1).ChannelProfileNewGroup.set(0);
        f.Hive.AddTablet(2);
        f.Hive.AddTablet(3);
        f.Hive.AddTablet(4);
        // Only selected channels contribute timestamps or pending assignments.
        f.Selection.TabletChannels = {1};
        f.Selection.TabletPercent = 50;
        UNIT_ASSERT(TabletIds(f.Selection.SelectOperations()) == std::vector<TTabletId>({1, 2}));
        f.Selection.TabletChannels.clear();
        UNIT_ASSERT(TabletIds(f.Selection.SelectOperations()) == std::vector<TTabletId>({2, 3}));
        f.Selection.TabletPercent = 0;
        UNIT_ASSERT(f.Selection.SelectOperations().empty());
        f.Selection.TabletFilter.TabletId = TTabletId(2);
        f.Selection.TabletPercent = 99; // A percentage of one is rounded down.
        UNIT_ASSERT(f.Selection.SelectOperations().empty());
        f.Selection.TabletPercent = 100;
        UNIT_ASSERT(TabletIds(f.Selection.SelectOperations()) == std::vector<TTabletId>({2}));
    }
}

} // namespace NKikimr::NHive
