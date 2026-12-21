#include <ydb/core/tx/replication/common/column_mapping/column_mapping.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication {

Y_UNIT_TEST_SUITE(CdcColumnMapping) {
    const TColumnSchema Source{7, {{9, "key", "Uint32"}, {5, "a", "String"}, {12, "b", "String"}}, {"key"}};
    const TColumnSchema Destination{2, {{3, "b", "String"}, {1, "key", "Uint32"}, {4, "a", "String"}}, {"key"}};

    TColumnMapping Build(const TColumnMapping* previous, const TColumnSchema& src, const TColumnSchema& dst) {
        auto result = BuildMapping(previous, src, dst);
        UNIT_ASSERT_C(std::holds_alternative<TColumnMapping>(result), std::get<TString>(result));
        return std::get<TColumnMapping>(std::move(result));
    }

    void Reject(const TColumnMapping* previous, const TColumnSchema& src, const TColumnSchema& dst) {
        UNIT_ASSERT(std::holds_alternative<TString>(BuildMapping(previous, src, dst)));
    }

    Y_UNIT_TEST(SwapSameTypeAndReplay) {
        const auto initial = Build(nullptr, Source, Destination);
        auto src = Source;
        auto dst = Destination;
        ++src.Version;
        ++dst.Version;
        std::swap(src.Columns[1].Id, src.Columns[2].Id);
        Reject(&initial, src, dst);
        std::swap(dst.Columns[0].Id, dst.Columns[2].Id);
        Reject(&initial, Source, dst);
        Reject(&initial, src, dst);

        src = Source;
        std::swap(src.Columns[1], src.Columns[2]);
        const auto replay = Build(&initial, src, Destination);
        UNIT_ASSERT_VALUES_EQUAL(replay.Values.at(5).Tag, 4);
        UNIT_ASSERT_VALUES_EQUAL(replay.Values.at(12).Tag, 3);
        UNIT_ASSERT_VALUES_EQUAL(replay.KeyTags.at(0), 9);
        UNIT_ASSERT(!replay.Values.contains(9));
    }

    Y_UNIT_TEST(RetiredTagsAndSparseIds) {
        auto src = Source;
        auto dst = Destination;
        const auto initial = Build(nullptr, src, dst);
        src.Columns.pop_back();
        dst.Columns.erase(dst.Columns.begin());
        Reject(&initial, src, dst);
        ++src.Version;
        ++dst.Version;
        const auto dropped = Build(&initial, src, dst);
        UNIT_ASSERT(!dropped.Values.contains(12));
        Reject(&dropped, Source, Destination);

        ++src.Version;
        ++dst.Version;
        src.Columns.push_back({12, "other", "String"});
        dst.Columns.push_back({5, "other", "String"});
        Reject(&dropped, src, dst);
        src.Columns.back().Id = 1000000000;
        dst.Columns.back().Id = 3;
        Reject(&dropped, src, dst);
        dst.Columns.back().Id = 5;
        const auto added = Build(&dropped, src, dst);
        UNIT_ASSERT_VALUES_EQUAL(added.Values.at(1000000000).Tag, 5);
        UNIT_ASSERT_VALUES_EQUAL(added.Values.at(5).Tag, 4);
    }

    Y_UNIT_TEST(InvalidSnapshots) {
        auto dst = Destination;
        dst.Columns[0].Id = dst.Columns[1].Id;
        Reject(nullptr, Source, dst);
        dst = Destination;
        dst.Columns[0].Type = "Utf8";
        Reject(nullptr, Source, dst);
        dst = Destination;
        dst.PrimaryKey = {"a"};
        Reject(nullptr, Source, dst);
        dst = Destination;
        dst.Columns[0].Name = "a";
        Reject(nullptr, Source, dst);
        auto src = Source;
        src.PrimaryKey.push_back("key");
        Reject(nullptr, src, Destination);
        src = Source;
        src.Columns[0].Id = 0;
        Reject(nullptr, src, Destination);
    }
}

}
