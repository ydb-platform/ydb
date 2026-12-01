#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/tx/columnshard/engines/predicate/filter.h>
#include <ydb/core/tx/sharding/hash_intervals.h>
#include <ydb/core/tx/sharding/hash_modulo.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap {
namespace {

const std::vector<TNameTypeInfo> PkColumns = {
    { "tenant_id", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64) },
    { "event_id", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64) },
};

std::shared_ptr<arrow::Schema> MakePkSchema() {
    return NArrow::MakeArrowSchema(PkColumns).ValueOrDie();
}

struct TRange {
    std::vector<std::optional<ui64>> From;
    std::vector<std::optional<ui64>> To;
    bool IncludeFrom = true;
    bool IncludeTo = true;
};

TString SerializeKey(const std::vector<std::optional<ui64>>& key) {
    std::vector<TCell> cells;
    for (const auto& value : key) {
        cells.emplace_back(value ? TCell::Make(*value) : TCell());
    }
    return TSerializedCellVec::Serialize(cells);
}

TPKRangesFilter MakeRanges(const std::vector<TRange>& ranges) {
    TRangesBuilder builder(PkColumns, MakePkSchema());
    for (const auto& range : ranges) {
        builder.AddRange(TSerializedTableRange(SerializeKey(range.From), SerializeKey(range.To), range.IncludeFrom, range.IncludeTo));
    }
    auto result = builder.Finish();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
    return result.DetachResult();
}

ui64 Hash(const ui64 value) {
    return NSharding::THashShardingImpl::CalcHash(value);
}

NSharding::NModulo::TGranuleSharding Modulo(const std::set<ui32>& mods, const std::vector<TString>& columns = { "tenant_id" }) {
    return NSharding::NModulo::TGranuleSharding(columns, { 1, mods }, 4);
}

void CheckModulo(const TPKRangesFilter& ranges, const std::set<ui32>& expectedMods, const std::vector<TString>& columns = { "tenant_id" }) {
    for (ui32 mod = 0; mod < 4; ++mod) {
        UNIT_ASSERT_VALUES_EQUAL(ranges.MayMatchSharding(MakePkSchema(), Modulo({ mod }, columns)), expectedMods.contains(mod));
    }
}

}   // namespace

Y_UNIT_TEST_SUITE(TPKRangesShardingFilter) {
    Y_UNIT_TEST(FixedTenantPrefix) {
        auto ranges = MakeRanges({ { { 42 }, { 42 } } });
        UNIT_ASSERT(!ranges.begin()->IsPointRange(MakePkSchema()));
        CheckModulo(ranges, { static_cast<ui32>(Hash(42) % 4) });
    }

    Y_UNIT_TEST(OpenAndClosedSuffixBounds) {
        for (const bool includeFrom : { false, true }) {
            for (const bool includeTo : { false, true }) {
                auto ranges = MakeRanges({ { { 42, 100 }, { 42, 200 }, includeFrom, includeTo } });
                CheckModulo(ranges, { static_cast<ui32>(Hash(42) % 4) });
            }
        }
    }

    Y_UNIT_TEST(DifferentBoundaryLengths) {
        auto shortFrom = MakeRanges({ { { 42 }, { 42, 200 } } });
        auto shortTo = MakeRanges({ { { 42, 100 }, { 42 } } });
        CheckModulo(shortFrom, { static_cast<ui32>(Hash(42) % 4) });
        CheckModulo(shortTo, { static_cast<ui32>(Hash(42) % 4) });
    }

    Y_UNIT_TEST(NonLeadingShardingColumn) {
        auto point = MakeRanges({ { { 42, 7 }, { 42, 7 } } });
        CheckModulo(point, { static_cast<ui32>(Hash(7) % 4) }, { "event_id" });

        // (2, 99) is inside this range despite equal event_id values at both ends.
        auto changingPrefix = MakeRanges({ { { 1, 7 }, { 3, 7 } } });
        CheckModulo(changingPrefix, { 0, 1, 2, 3 }, { "event_id" });
    }

    Y_UNIT_TEST(CompoundShardingKeyOrder) {
        const ui64 values[] = { 7, 42 };
        const ui32 mod = XXH64(values, sizeof(values), 0) % 4;
        auto point = MakeRanges({ { { 42, 7 }, { 42, 7 } } });
        CheckModulo(point, { mod }, { "event_id", "tenant_id" });

        auto prefix = MakeRanges({ { { 42 }, { 42 } } });
        CheckModulo(prefix, { 0, 1, 2, 3 }, { "tenant_id", "event_id" });
    }

    Y_UNIT_TEST(UnfixedOrMissingKeysKeepScan) {
        auto changingTenant = MakeRanges({ { { 41 }, { 43 } } });
        CheckModulo(changingTenant, { 0, 1, 2, 3 });

        auto prefix = MakeRanges({ { { 42 }, { 42 } } });
        // The padded event_id value in the underlying batch is not part of the bound.
        CheckModulo(prefix, { 0, 1, 2, 3 }, { "event_id" });
        CheckModulo(prefix, { 0, 1, 2, 3 }, { "missing_column" });

        auto noLowerBound = MakeRanges({ { {}, { 42 } } });
        auto noUpperBound = MakeRanges({ { { 42 }, {} } });
        CheckModulo(noLowerBound, { 0, 1, 2, 3 });
        CheckModulo(noUpperBound, { 0, 1, 2, 3 });
        CheckModulo(TPKRangesFilter::BuildEmpty(), { 0, 1, 2, 3 });
        CheckModulo(MakeRanges({ { {}, {} } }), { 0, 1, 2, 3 });
    }

    Y_UNIT_TEST(AllRangesMustBeOutsideTablet) {
        const ui32 firstMod = Hash(42) % 4;
        ui64 secondTenant = 43;
        while (Hash(secondTenant) % 4 == firstMod) {
            ++secondTenant;
        }
        auto ranges = MakeRanges({ { { 42 }, { 42 } }, { { secondTenant }, { secondTenant } } });
        const ui32 secondMod = Hash(secondTenant) % 4;
        CheckModulo(ranges, { firstMod, secondMod });
        UNIT_ASSERT(ranges.MayMatchSharding(MakePkSchema(), Modulo({ firstMod, secondMod })));
        // The first range is outside this tablet, but the second one belongs to it.
        UNIT_ASSERT(ranges.MayMatchSharding(MakePkSchema(), Modulo({ (firstMod + 1) % 4, (firstMod + 2) % 4, (firstMod + 3) % 4 })));
    }

    Y_UNIT_TEST(UnknownRangeKeepsScan) {
        auto ranges = MakeRanges({ { { 42 }, { 42 } }, { { 50 }, { 60 } } });
        CheckModulo(ranges, { 0, 1, 2, 3 });
    }

    Y_UNIT_TEST(ExplicitNullPrefix) {
        auto ranges = MakeRanges({ { { std::nullopt }, { std::nullopt } } });
        const auto& position = ranges.begin()->GetPredicateFrom().GetSortableBatchPosition();
        const auto point = position.SliceKeys(position.GetPosition(), 1);
        ui32 matchingTablets = 0;
        for (ui32 mod = 0; mod < 4; ++mod) {
            const auto sharding = Modulo({ mod });
            const bool matches = !sharding.GetFilter(point)->IsTotalDenyFilter();
            UNIT_ASSERT_VALUES_EQUAL(ranges.MayMatchSharding(MakePkSchema(), sharding), matches);
            matchingTablets += matches;
        }
        UNIT_ASSERT_VALUES_EQUAL(matchingTablets, 1);
    }

    Y_UNIT_TEST(ConsistencySharding) {
        const ui64 hash = Hash(42);
        UNIT_ASSERT(hash < Max<ui64>() - 2);
        auto ranges = MakeRanges({ { { 42 }, { 42 } } });
        const NSharding::NConsistency::TGranuleSharding owning({ "tenant_id" }, { 1, hash, hash + 1 });
        const NSharding::NConsistency::TGranuleSharding other({ "tenant_id" }, { 2, hash + 1, hash + 2 });
        UNIT_ASSERT(ranges.MayMatchSharding(MakePkSchema(), owning));
        UNIT_ASSERT(!ranges.MayMatchSharding(MakePkSchema(), other));
    }

    Y_UNIT_TEST(SchemaMismatchKeepsScan) {
        auto ranges = MakeRanges({ { { 42 }, { 42 } } });
        const auto otherName = arrow::schema({ arrow::field("other_tenant", arrow::uint64()), arrow::field("event_id", arrow::uint64()) });
        const auto otherType = arrow::schema({ arrow::field("tenant_id", arrow::int64()), arrow::field("event_id", arrow::uint64()) });
        for (ui32 mod = 0; mod < 4; ++mod) {
            UNIT_ASSERT(ranges.MayMatchSharding(otherName, Modulo({ mod }, { "other_tenant" })));
            UNIT_ASSERT(ranges.MayMatchSharding(otherType, Modulo({ mod })));
        }
    }
}

}   // namespace NKikimr::NOlap
