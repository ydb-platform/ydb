#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/core/tx/columnshard/engines/predicate/filter.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/strbuf.h>
#include <util/generic/vector.h>

#include <optional>
#include <set>

namespace NKikimr {

namespace {

using NOlap::TNameTypeInfo;

std::vector<TNameTypeInfo> MakePairTsUtf8Pk() {
    return {
        { "timestamp", NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp) },
        { "resource_type", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8) },
    };
}

TVector<NScheme::TTypeInfo> PairTsUtf8KeyTypes() {
    return {
        NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp),
        NScheme::TTypeInfo(NScheme::NTypeIds::Utf8),
    };
}

TTableRange MakeTableRange(TVector<TCell>& from, bool incFrom, TVector<TCell>& to, bool incTo) {
    TConstArrayRef<TCell> fromRef(from);
    TConstArrayRef<TCell> toRef(to);
    return TTableRange(fromRef, incFrom, toRef, incTo);
}

bool CellsEqual(TConstArrayRef<TCell> x, TConstArrayRef<TCell> y) {
    if (x.size() != y.size()) {
        return false;
    }
    const TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
    if (x.size() > types.size()) {
        return false;
    }
    for (size_t i = 0; i < x.size(); ++i) {
        if (x[i].IsNull() || y[i].IsNull()) {
            if (!(x[i].IsNull() && y[i].IsNull())) {
                return false;
            }
            continue;
        }
        if (CompareTypedCells(x[i], y[i], types[i]) != 0) {
            return false;
        }
    }
    return true;
}

bool TableRangesEqual(const TTableRange& a, const TTableRange& b) {
    return a.InclusiveFrom == b.InclusiveFrom && a.InclusiveTo == b.InclusiveTo && a.Point == b.Point && CellsEqual(a.From, b.From) &&
           CellsEqual(a.To, b.To);
}

TConstArrayRef<NScheme::TTypeInfo> KeyTypesRef(const TVector<NScheme::TTypeInfo>& v) {
    return TConstArrayRef<NScheme::TTypeInfo>(v.data(), v.size());
}

std::vector<TNameTypeInfo> MakeInt64Pk(const std::vector<TString>& names) {
    std::vector<TNameTypeInfo> result;
    for (const TString& name : names) {
        result.emplace_back(name, NScheme::TTypeInfo(NScheme::NTypeIds::Int64));
    }
    return result;
}

// The cells of a key or of its prefix.
using TNullableKey = std::vector<std::optional<i64>>;

// Eight keys (a, b) in key order: NULL is the smallest value of a cell.
std::vector<TNullableKey> NullKeyRows() {
    constexpr std::nullopt_t Null = std::nullopt;
    return { { Null, Null }, { Null, 0 }, { Null, 5 }, { 0, Null }, { 0, 3 }, { 1, Null }, { 1, 5 }, { 2, Null } };
}

// Twelve keys (a, b, c) in key order, with NULL in every cell and most of all in the middle one.
std::vector<TNullableKey> NullKeyRowsOfThreeColumns() {
    constexpr std::nullopt_t Null = std::nullopt;
    return { { Null, Null, Null }, { Null, Null, 5 }, { Null, 0, Null }, { 1, Null, Null }, { 1, Null, 5 }, { 1, Null, 7 }, { 1, 0, Null },
        { 1, 0, 5 }, { 1, 5, Null }, { 2, Null, Null }, { 2, Null, 5 }, { 2, 0, 5 } };
}

std::shared_ptr<arrow::RecordBatch> MakeKeysBatch(const std::vector<TNameTypeInfo>& ydbPk, const std::vector<TNullableKey>& rows) {
    arrow::FieldVector fields;
    arrow::ArrayVector columns;
    for (ui32 column = 0; column < ydbPk.size(); ++column) {
        arrow::Int64Builder builder;
        for (const TNullableKey& row : rows) {
            UNIT_ASSERT_VALUES_EQUAL(row.size(), ydbPk.size());
            UNIT_ASSERT((row[column] ? builder.Append(*row[column]) : builder.AppendNull()).ok());
        }
        std::shared_ptr<arrow::Array> array;
        UNIT_ASSERT(builder.Finish(&array).ok());
        fields.push_back(arrow::field(std::string(ydbPk[column].first.data(), ydbPk[column].first.size()), arrow::int64()));
        columns.push_back(array);
    }
    return arrow::RecordBatch::Make(arrow::schema(fields), rows.size(), columns);
}

// A key range as a scan request carries it: the bounds are key prefixes, an empty To is the open end.
struct TKeyRange {
    TNullableKey From;
    bool FromInclusive = false;
    TNullableKey To;
    bool ToInclusive = false;
};

TString SerializeKeyPrefix(const TNullableKey& cells) {
    TVector<TCell> result;
    for (const std::optional<i64>& cell : cells) {
        result.push_back(cell ? TCell::Make<i64>(*cell) : TCell());
    }
    return TSerializedCellVec::Serialize(result);
}

TConclusion<NOlap::TPKRangesFilter> BuildRangesFilter(
    const std::vector<TNameTypeInfo>& ydbPk, const std::shared_ptr<arrow::Schema>& pkSchema, const std::vector<TKeyRange>& ranges) {
    NOlap::TRangesBuilder builder(ydbPk, pkSchema);
    for (const TKeyRange& range : ranges) {
        builder.AddRange(
            TSerializedTableRange(SerializeKeyPrefix(range.From), SerializeKeyPrefix(range.To), range.FromInclusive, range.ToInclusive));
    }
    return builder.Finish();
}

// Which of the rows, given in key order and numbered from 0, the key ranges must select.
struct TKeyRangesCase {
    TString Name;
    std::vector<TKeyRange> Ranges;
    std::set<ui32> Rows;
};

NOlap::TPKRangeFilter::EUsageClass UsageOfRows(
    const std::vector<TNameTypeInfo>& ydbPk, const std::vector<TNullableKey>& rows, const TKeyRange& range, const ui32 first, const ui32 last) {
    const auto batch = MakeKeysBatch(ydbPk, rows);
    auto built = BuildRangesFilter(ydbPk, NArrow::MakeArrowSchema(ydbPk, {}).ValueOrDie(), { range });
    UNIT_ASSERT_C(built.IsSuccess(), built.GetErrorMessage());
    return built->GetUsageClass(
        NArrow::NMerger::TSortableBatchPosition(batch, first, false), NArrow::NMerger::TSortableBatchPosition(batch, last, false));
}

// The same answer is required of the row filter and of the point check, and the portion check must agree with it for
// every run of consecutive rows taken as a portion.
void CheckKeyRangesSelect(
    const std::vector<TNameTypeInfo>& ydbPk, const std::vector<TNullableKey>& rows, const std::vector<TKeyRangesCase>& cases) {
    const auto pkSchema = NArrow::MakeArrowSchema(ydbPk, {}).ValueOrDie();
    const auto batch = MakeKeysBatch(ydbPk, rows);
    const auto container = std::make_shared<NArrow::TGeneralContainer>(batch);

    for (const TKeyRangesCase& testCase : cases) {
        auto built = BuildRangesFilter(ydbPk, pkSchema, testCase.Ranges);
        UNIT_ASSERT_C(built.IsSuccess(), testCase.Name << ": " << built.GetErrorMessage());
        const NOlap::TPKRangesFilter& filter = *built;
        UNIT_ASSERT_VALUES_EQUAL_C(filter.Size(), testCase.Ranges.size(), testCase.Name);

        const auto rowsFilter = filter.BuildFilter(container);
        UNIT_ASSERT_C(rowsFilter.IsSuccess(), testCase.Name << ": " << rowsFilter.GetErrorMessage());
        const std::vector<bool> mask = rowsFilter->BuildSimpleFilter();
        UNIT_ASSERT_VALUES_EQUAL_C(mask.size(), rows.size(), testCase.Name);
        for (ui32 i = 0; i < rows.size(); ++i) {
            const TString row = TStringBuilder() << testCase.Name << ", row " << i << ", filter " << filter.DebugString();
            UNIT_ASSERT_VALUES_EQUAL_C(mask[i], testCase.Rows.contains(i), row);
            UNIT_ASSERT_VALUES_EQUAL_C(
                filter.CheckPoint(NArrow::NMerger::TSortableBatchPosition(batch, i, false)), testCase.Rows.contains(i), row);
        }

        for (ui32 first = 0; first < rows.size(); ++first) {
            for (ui32 last = first; last < rows.size(); ++last) {
                ui32 selected = 0;
                for (ui32 i = first; i <= last; ++i) {
                    selected += testCase.Rows.contains(i);
                }
                const auto usage = filter.GetUsageClass(
                    NArrow::NMerger::TSortableBatchPosition(batch, first, false), NArrow::NMerger::TSortableBatchPosition(batch, last, false));
                const TString portion = TStringBuilder() << testCase.Name << ", portion of the rows " << first << ".." << last << ", filter "
                                                         << filter.DebugString();
                // a portion that has selected rows must be read, and only a portion with nothing but selected rows may skip the filter
                UNIT_ASSERT_C(!selected || usage != NOlap::TPKRangeFilter::EUsageClass::NoUsage, portion);
                UNIT_ASSERT_C(usage != NOlap::TPKRangeFilter::EUsageClass::FullUsage || selected == last - first + 1, portion);
            }
        }
    }
}

}   // namespace

// scheme_tabledefs.h: TTableRange / TSerializedTableRange semantics (partial keys, null, inclusive, IsAmbiguous, IsEmpty).
Y_UNIT_TEST_SUITE(TColumnShardPredicateRangesBuilder) {
    Y_UNIT_TEST(TRangesBuilder_ExclusiveOpenToWithNullSecondKeyColumn) {
        using NOlap::TRangesBuilder;

        constexpr ui64 TsStartUs = 1776309661000000ULL;
        constexpr ui64 TsEndUs = 1776310561000000ULL;
        static constexpr const char ResourceType[] = "a1";

        auto ydbPk = MakePairTsUtf8Pk();
        auto pkSchema = NArrow::MakeArrowSchema(ydbPk, {}).ValueOrDie();

        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(TsStartUs));
        fromCells.push_back(TCell(ResourceType, sizeof(ResourceType) - 1));

        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(TsEndUs));
        toCells.emplace_back();

        const TString fromBuf = TSerializedCellVec::Serialize(fromCells);
        const TString toBuf = TSerializedCellVec::Serialize(toCells);

        TRangesBuilder builder(ydbPk, pkSchema);
        builder.AddRange(TSerializedTableRange(fromBuf, toBuf, false, false));
        auto filter = builder.Finish();
        UNIT_ASSERT_C(filter.IsSuccess(), filter.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(filter->Size(), 1);
        const TString dbg = filter->DebugString();
        UNIT_ASSERT_C(!dbg.empty(), dbg);
        // Explicit NULL in the second key column must be counted into the predicate prefix
        // (old behavior produced NumColumns==1 for the To predicate).
        filter->ForEachRange([](const NOlap::TPKRangeFilter& pkRange) {
            UNIT_ASSERT_VALUES_EQUAL(pkRange.GetPredicateFrom().NumColumns(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(pkRange.GetPredicateTo().NumColumns(), 2u);
            return true;
        });
    }

    Y_UNIT_TEST_TWIN(QueryServiceAst_And_Execute_RangeByPrefix, NewRbo) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableColumnShardConfig()->SetAllowNullableColumnsInPK(true);
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(NewRbo);
        auto kikimr = NKqp::DefaultKikimrRunner({}, appConfig);
        auto queryClient = kikimr.GetQueryClient();
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();

        NKqp::AssertSuccessResult(session
                                      .ExecuteSchemeQuery(R"(
            --!syntax_v1
            CREATE TABLE `/Root/RangesAstLogsQs` (
                `timestamp` Timestamp,
                `resource_type` Utf8,
                `resource_id` Utf8,
                `uid` Utf8,
                `level` Int32,
                PRIMARY KEY (`timestamp`, `resource_type`, `resource_id`, `uid`)
            )
            PARTITION BY HASH(`timestamp`, `uid`)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )")
                                      .GetValueSync());

        auto upsertRes = queryClient
                             .ExecuteQuery(R"(
            --!syntax_v1
            UPSERT INTO `/Root/RangesAstLogsQs` (`timestamp`, `resource_type`, `resource_id`, `uid`, `level`) VALUES
                (Timestamp("2026-04-16T03:22:00Z"), "a1", "r1", "u1", 1),
                (Timestamp("2026-04-16T03:22:00Z"), "a1", "r2", "u2", 2),
                (Timestamp("2026-04-16T03:30:00Z"), "a1", "r3", "u3", 3),
                (Timestamp("2026-04-16T03:35:00Z"), "a1", "r4", "u4", 4);
        )", NYdb::NQuery::TTxControl::NoTx())
                             .ExtractValueSync();
        UNIT_ASSERT_C(upsertRes.IsSuccess(), upsertRes.GetIssues().ToString());

        const TString query = R"(
            --!syntax_v1
            SELECT `timestamp` FROM `/Root/RangesAstLogsQs`
            WHERE (`timestamp`,`resource_type`) > (Timestamp("2026-04-16T03:21:01Z"), "a1")
              AND (`timestamp`,`resource_type`) < (Timestamp("2026-04-16T03:36:01Z"), "a1");
        )";

        {
            NYdb::NQuery::TExecuteQuerySettings settings;
            settings.ExecMode(NYdb::NQuery::EExecMode::Explain);
            settings.StatsMode(NYdb::NQuery::EStatsMode::Full);

            auto explainRes = queryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), settings).ExtractValueSync();
            UNIT_ASSERT_C(explainRes.IsSuccess(), explainRes.GetIssues().ToString());
            UNIT_ASSERT(explainRes.GetStats().has_value());

            const auto& stats = NYdb::TProtoAccessor::GetProto(*explainRes.GetStats());
            UNIT_ASSERT_C(!stats.query_ast().empty(), "QueryService explain: query_ast is empty");

            const TString ast = stats.query_ast();
            if constexpr (NewRbo) {
                // NewRBO computes prefix ranges in a separate physical transaction.
                // UsedKeyColumns is a legacy explain prompt, absent from this scan.
                UNIT_ASSERT_C(ast.Contains("(declare %kqp_physical_tx_param_binding_"), ast);
                UNIT_ASSERT_C(ast.Contains("RangeFinalize") && ast.Contains("RangeIntersect"), ast);
                UNIT_ASSERT_C(ast.Contains("RangeMultiply") && ast.Contains("RangeUnion"), ast);
                UNIT_ASSERT_C(ast.Contains("1776309661000000") && ast.Contains("1776310561000000"), ast);
                UNIT_ASSERT_C(ast.Contains("\"a1\"") && ast.Contains("SafeCast"), ast);
                UNIT_ASSERT_C(ast.Contains("KqpTxResultBinding"), ast);
            } else {
                UNIT_ASSERT_C(ast.Contains("(declare %kqp%tx_result_binding"), ast);
                UNIT_ASSERT_C(ast.Contains("UsedKeyColumns"), ast);
                UNIT_ASSERT_C(ast.Contains("\"timestamp\"") && ast.Contains("\"resource_type\""), ast);
            }
            UNIT_ASSERT_C(ast.Contains("OptionalType (OptionalType (DataType 'Timestamp"), ast);
            UNIT_ASSERT_C(ast.Contains("OptionalType (OptionalType (DataType 'Utf8"), ast);
            UNIT_ASSERT_C(ast.Contains("KqpBlockReadOlapTableRanges"), ast);
            UNIT_ASSERT_C(ast.Contains("Just (Just (Timestamp"), ast);
            UNIT_ASSERT_C(ast.Contains("(Just (Nothing"), ast);
        }

        auto execRes = queryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(execRes.IsSuccess(), execRes.GetIssues().ToString());

        ui64 rows = 0;
        for (const auto& rs : execRes.GetResultSets()) {
            rows += rs.RowsCount();
        }
        UNIT_ASSERT_VALUES_EQUAL(rows, 4u);
    }

    // scheme_tabledefs.h: "probably most used case" — full prefix on both sides, inclusive.
    Y_UNIT_TEST(TRangesBuilder_InclusiveClosedInterval) {
        using NOlap::TRangesBuilder;

        constexpr ui64 T0 = 100ULL;
        constexpr ui64 T1 = 200ULL;
        static constexpr const char K0[] = "a";
        static constexpr const char K1[] = "z";

        auto ydbPk = MakePairTsUtf8Pk();
        auto pkSchema = NArrow::MakeArrowSchema(ydbPk, {}).ValueOrDie();

        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(T0));
        fromCells.push_back(TCell(K0, sizeof(K0) - 1));
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(T1));
        toCells.push_back(TCell(K1, sizeof(K1) - 1));

        const TString fromBuf = TSerializedCellVec::Serialize(fromCells);
        const TString toBuf = TSerializedCellVec::Serialize(toCells);

        TSerializedTableRange ser(fromBuf, toBuf, true, true);
        UNIT_ASSERT(!ser.ToTableRange().IsEmptyRange(PairTsUtf8KeyTypes()));
        UNIT_ASSERT(!ser.ToTableRange().IsAmbiguousReason(2));

        TRangesBuilder builder(ydbPk, pkSchema);
        builder.AddRange(std::move(ser));
        auto filter = builder.Finish();
        UNIT_ASSERT_C(filter.IsSuccess(), filter.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(filter->Size(), 1);
    }

    // Incomplete To must be inclusive (IsAmbiguousReason); TRangesBuilder accepts short To + padding.
    Y_UNIT_TEST(TRangesBuilder_PartialToOneColumn_InclusiveTo) {
        using NOlap::TRangesBuilder;

        constexpr ui64 T0 = 50ULL;
        constexpr ui64 T1 = 300ULL;
        static constexpr const char K0[] = "m";

        auto ydbPk = MakePairTsUtf8Pk();
        auto pkSchema = NArrow::MakeArrowSchema(ydbPk, {}).ValueOrDie();

        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(T0));
        fromCells.push_back(TCell(K0, sizeof(K0) - 1));
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(T1));   // open suffix on resource_type (missing tail in serialization)

        const TString fromBuf = TSerializedCellVec::Serialize(fromCells);
        const TString toBuf = TSerializedCellVec::Serialize(toCells);

        TSerializedTableRange ser(fromBuf, toBuf, false, true);
        UNIT_ASSERT(!ser.ToTableRange().IsAmbiguousReason(2));

        TRangesBuilder builder(ydbPk, pkSchema);
        builder.AddRange(std::move(ser));
        auto filter = builder.Finish();
        UNIT_ASSERT_C(filter.IsSuccess(), filter.GetErrorMessage());
    }

    // Incomplete From must be exclusive (non-inclusive); short From + full To.
    Y_UNIT_TEST(TRangesBuilder_PartialFromOneColumn_ExclusiveFrom) {
        using NOlap::TRangesBuilder;

        constexpr ui64 T0 = 100ULL;
        constexpr ui64 T1 = 200ULL;
        static constexpr const char K1[] = "z";

        auto ydbPk = MakePairTsUtf8Pk();
        auto pkSchema = NArrow::MakeArrowSchema(ydbPk, {}).ValueOrDie();

        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(T0));
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(T1));
        toCells.push_back(TCell(K1, sizeof(K1) - 1));

        const TString fromBuf = TSerializedCellVec::Serialize(fromCells);
        const TString toBuf = TSerializedCellVec::Serialize(toCells);

        TSerializedTableRange ser(fromBuf, toBuf, false, true);
        UNIT_ASSERT(!ser.ToTableRange().IsAmbiguousReason(2));

        TRangesBuilder builder(ydbPk, pkSchema);
        builder.AddRange(std::move(ser));
        auto filter = builder.Finish();
        UNIT_ASSERT_C(filter.IsSuccess(), filter.GetErrorMessage());
    }

    // scheme_tabledefs.h TTableRange::IsEmptyRange: upper bound strictly below lower → empty.
    Y_UNIT_TEST(TableRange_IsEmpty_WhenExclusiveUpperBelowLower) {
        constexpr ui64 TLo = 10ULL;
        constexpr ui64 THi = 5ULL;
        static constexpr const char K[] = "k";

        // From = (10,k), To = (5,k): upper bound is strictly below lower bound by the first key column.
        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(TLo));
        fromCells.push_back(TCell(K, sizeof(K) - 1));
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(THi));
        toCells.push_back(TCell(K, sizeof(K) - 1));

        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), false, false);
        UNIT_ASSERT(ser.ToTableRange().IsEmptyRange(PairTsUtf8KeyTypes()));
    }

    // IsAmbiguousReason: incomplete From with inclusive from is ambiguous.
    Y_UNIT_TEST(TableRange_IsAmbiguous_PartialFromInclusive) {
        constexpr ui64 T0 = 1ULL;
        static constexpr const char K[] = "x";

        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(T0));
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(T0));
        toCells.push_back(TCell(K, sizeof(K) - 1));

        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), true, true);
        UNIT_ASSERT(ser.ToTableRange().IsAmbiguousReason(2) != nullptr);
    }

    // IsAmbiguousReason: incomplete To with exclusive to is ambiguous.
    Y_UNIT_TEST(TableRange_IsAmbiguous_PartialToExclusive) {
        constexpr ui64 T0 = 1ULL;
        constexpr ui64 T1 = 2ULL;
        static constexpr const char K[] = "x";

        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(T0));
        fromCells.push_back(TCell(K, sizeof(K) - 1));
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(T1));

        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), true, false);
        UNIT_ASSERT(ser.ToTableRange().IsAmbiguousReason(2) != nullptr);
    }

    // (-inf, +inf): (null,null) inclusive From, empty To, inclusive To false — IsFullRange.
    Y_UNIT_TEST(TableRange_IsFullRange_AllNullFromEmptyTo) {
        TVector<TCell> fromCells;
        fromCells.emplace_back();
        fromCells.emplace_back();

        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TString(), true, false);
        UNIT_ASSERT(ser.ToTableRange().IsFullRange(2));
    }

    // IsFullRange negative cases (scheme_tabledefs.cpp).
    Y_UNIT_TEST(TableRange_IsFullRange_NotWhenExclusiveFrom) {
        TVector<TCell> fromCells;
        fromCells.emplace_back();
        fromCells.emplace_back();
        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TString(), false, false);
        UNIT_ASSERT(!ser.ToTableRange().IsFullRange(2));
    }

    Y_UNIT_TEST(TableRange_IsFullRange_NotWhenToNonEmpty) {
        TVector<TCell> fromCells;
        fromCells.emplace_back();
        fromCells.emplace_back();
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(1ULL));
        toCells.emplace_back();
        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), true, true);
        UNIT_ASSERT(!ser.ToTableRange().IsFullRange(2));
    }

    Y_UNIT_TEST(TableRange_IsFullRange_NotWhenFromWrongLength) {
        TVector<TCell> fromCells;
        fromCells.emplace_back();
        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TString(), true, false);
        UNIT_ASSERT(!ser.ToTableRange().IsFullRange(2));
    }

    Y_UNIT_TEST(TableRange_IsFullRange_NotWhenFromHasValue) {
        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(1ULL));
        fromCells.emplace_back();
        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TString(), true, false);
        UNIT_ASSERT(!ser.ToTableRange().IsFullRange(2));
    }

    // TSerializedTableRange::IsEmpty must match TTableRange::IsEmptyRange (same CompareBorders call).
    Y_UNIT_TEST(SerializedTableRange_IsEmpty_MatchesToTableRange) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        constexpr ui64 TLo = 100ULL;
        constexpr ui64 THi = 50ULL;
        static constexpr const char K[] = "k";
        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(TLo));
        fromCells.push_back(TCell(K, sizeof(K) - 1));
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(THi));
        toCells.push_back(TCell(K, sizeof(K) - 1));
        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), false, false);
        UNIT_ASSERT_EQUAL(ser.IsEmpty(KeyTypesRef(types)), ser.ToTableRange().IsEmptyRange(KeyTypesRef(types)));
        UNIT_ASSERT(ser.IsEmpty(KeyTypesRef(types)));
    }

    // CompareBorders<true,false> at equal full keys: both exclusive → empty; both inclusive → not empty.
    Y_UNIT_TEST(TableRange_IsEmpty_SameFullKeyBothExclusive) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        constexpr ui64 T0 = 7ULL;
        static constexpr const char K[] = "q";
        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(T0));
        fromCells.push_back(TCell(K, sizeof(K) - 1));
        TVector<TCell> toCells = fromCells;
        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), false, false);
        UNIT_ASSERT(ser.ToTableRange().IsEmptyRange(KeyTypesRef(types)));
    }

    Y_UNIT_TEST(TableRange_NotEmpty_SameFullKeyBothInclusive) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        constexpr ui64 T0 = 7ULL;
        static constexpr const char K[] = "q";
        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(T0));
        fromCells.push_back(TCell(K, sizeof(K) - 1));
        TVector<TCell> toCells = fromCells;
        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), true, true);
        UNIT_ASSERT(!ser.ToTableRange().IsEmptyRange(KeyTypesRef(types)));
    }

    // scheme_tabledefs.h: [{a, null}, {b, null}) for 2-col key — (ts, null) to (ts, null), inclusive/exclusive ends.
    Y_UNIT_TEST(TRangesBuilder_DoubleNullSecondKey_OpenInterval) {
        using NOlap::TRangesBuilder;

        constexpr ui64 Ta = 11ULL;
        constexpr ui64 Tb = 99ULL;

        auto ydbPk = MakePairTsUtf8Pk();
        auto pkSchema = NArrow::MakeArrowSchema(ydbPk, {}).ValueOrDie();

        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(Ta));
        fromCells.emplace_back();
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(Tb));
        toCells.emplace_back();

        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), true, false);
        UNIT_ASSERT(!ser.ToTableRange().IsAmbiguousReason(2));

        TRangesBuilder builder(ydbPk, pkSchema);
        builder.AddRange(std::move(ser));
        auto filter = builder.Finish();
        UNIT_ASSERT_C(filter.IsSuccess(), filter.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(filter->Size(), 1);
        filter->ForEachRange([](const NOlap::TPKRangeFilter& pkRange) {
            UNIT_ASSERT_VALUES_EQUAL(pkRange.GetPredicateFrom().NumColumns(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(pkRange.GetPredicateTo().NumColumns(), 2u);
            return true;
        });
    }

    // 2-column PK only: reject 3-column serialized prefix (IsAmbiguousReason).
    Y_UNIT_TEST(TableRange_IsAmbiguous_FromTooManyCells) {
        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(1ULL));
        fromCells.push_back(TCell("x", 1));
        fromCells.push_back(TCell::Make(2ULL));
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(3ULL));
        toCells.push_back(TCell("y", 1));
        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), false, true);
        const char* reason = ser.ToTableRange().IsAmbiguousReason(2);
        UNIT_ASSERT_C(reason, "Expected IsAmbiguousReason() to return a non-null reason string");
        UNIT_ASSERT_C(TStringBuf(reason).Contains("From is too large"), TStringBuf(reason));
    }

    Y_UNIT_TEST(TableRange_IsAmbiguous_ToTooManyCells) {
        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(1ULL));
        fromCells.push_back(TCell("x", 1));
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(3ULL));
        toCells.push_back(TCell("y", 1));
        toCells.push_back(TCell::Make(4ULL));
        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), false, true);
        const char* reason = ser.ToTableRange().IsAmbiguousReason(2);
        UNIT_ASSERT_C(reason, "Expected IsAmbiguousReason() to return a non-null reason string");
        UNIT_ASSERT_C(TStringBuf(reason).Contains("To is too large"), TStringBuf(reason));
    }

    Y_UNIT_TEST(TableRange_IsAmbiguous_PointWrongColumnCount) {
        TVector<TCell> oneCol;
        oneCol.push_back(TCell::Make(1ULL));
        TConstArrayRef<TCell> ref(oneCol);
        TTableRange point(ref);
        TSerializedTableRange ser(point);
        UNIT_ASSERT(ser.Point);
        const char* reason = ser.ToTableRange().IsAmbiguousReason(2);
        UNIT_ASSERT_C(reason, "Expected IsAmbiguousReason() to return a non-null reason string");
        UNIT_ASSERT_C(TStringBuf(reason).Contains("key columns count"), TStringBuf(reason));
    }

    // With RelaxEmptyKeys, empty From + non-inclusive From is still unambiguous.
    Y_UNIT_TEST(TableRange_NotAmbiguous_EmptyFromNonInclusive) {
        TVector<TCell> emptyFrom;
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(5ULL));
        toCells.push_back(TCell("z", 1));
        TSerializedTableRange ser(TSerializedCellVec::Serialize(emptyFrom), TSerializedCellVec::Serialize(toCells), false, true);
        UNIT_ASSERT(!ser.ToTableRange().IsAmbiguousReason(2));
    }

    Y_UNIT_TEST(TableRange_NotAmbiguous_EmptyToNonInclusive) {
        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(1ULL));
        fromCells.push_back(TCell("a", 1));
        TVector<TCell> emptyTo;
        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(emptyTo), true, false);
        UNIT_ASSERT(!ser.ToTableRange().IsAmbiguousReason(2));
    }

    // Same first key; upper bound strictly below lower on Utf8 column → empty.
    Y_UNIT_TEST(TableRange_IsEmpty_WhenSecondKeyUpperBelowLower) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        constexpr ui64 T0 = 100ULL;
        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(T0));
        fromCells.push_back(TCell("z", 1));
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(T0));
        toCells.push_back(TCell("a", 1));
        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), false, false);
        UNIT_ASSERT(ser.ToTableRange().IsEmptyRange(KeyTypesRef(types)));
    }

    Y_UNIT_TEST(TableRange_Intersect_IsCommutativeForOverlappingPair) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> aFrom;
        aFrom.push_back(TCell::Make(1ULL));
        aFrom.push_back(TCell("a", 1));
        TVector<TCell> aTo;
        aTo.push_back(TCell::Make(10ULL));
        aTo.push_back(TCell("z", 1));
        TVector<TCell> bFrom;
        bFrom.push_back(TCell::Make(5ULL));
        bFrom.push_back(TCell("a", 1));
        TVector<TCell> bTo;
        bTo.push_back(TCell::Make(15ULL));
        bTo.push_back(TCell("z", 1));
        TTableRange ra = MakeTableRange(aFrom, true, aTo, true);
        TTableRange rb = MakeTableRange(bFrom, true, bTo, true);
        auto ab = Intersect(KeyTypesRef(types), ra, rb);
        auto ba = Intersect(KeyTypesRef(types), rb, ra);
        UNIT_ASSERT(TableRangesEqual(ab, ba));
    }

    Y_UNIT_TEST(SerializedTableRange_CellCtorMatchesSerializedBuffers) {
        constexpr ui64 T0 = 2ULL;
        constexpr ui64 T1 = 4ULL;
        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(T0));
        fromCells.push_back(TCell("c", 1));
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(T1));
        toCells.push_back(TCell("d", 1));
        TSerializedTableRange viaBuf(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), true, false);
        TConstArrayRef<TCell> fromRef(fromCells);
        TConstArrayRef<TCell> toRef(toCells);
        TSerializedTableRange viaCells(fromRef, true, toRef, false);
        UNIT_ASSERT(CellsEqual(viaBuf.From.GetCells(), viaCells.From.GetCells()));
        UNIT_ASSERT(CellsEqual(viaBuf.To.GetCells(), viaCells.To.GetCells()));
        UNIT_ASSERT_VALUES_EQUAL(viaBuf.FromInclusive, viaCells.FromInclusive);
        UNIT_ASSERT_VALUES_EQUAL(viaBuf.ToInclusive, viaCells.ToInclusive);
    }

    Y_UNIT_TEST(TableRange_Intersect_IdenticalRanges) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> aFrom;
        aFrom.push_back(TCell::Make(1ULL));
        aFrom.push_back(TCell("a", 1));
        TVector<TCell> aTo;
        aTo.push_back(TCell::Make(10ULL));
        aTo.push_back(TCell("z", 1));
        TTableRange a = MakeTableRange(aFrom, true, aTo, true);
        auto got = Intersect(KeyTypesRef(types), a, a);
        UNIT_ASSERT(TableRangesEqual(got, a));
    }

    Y_UNIT_TEST(TableRange_Intersect_InnerRange) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> outerFrom;
        outerFrom.push_back(TCell::Make(1ULL));
        outerFrom.push_back(TCell("a", 1));
        TVector<TCell> outerTo;
        outerTo.push_back(TCell::Make(100ULL));
        outerTo.push_back(TCell("z", 1));
        TVector<TCell> innerFrom;
        innerFrom.push_back(TCell::Make(5ULL));
        innerFrom.push_back(TCell("m", 1));
        TVector<TCell> innerTo;
        innerTo.push_back(TCell::Make(20ULL));
        innerTo.push_back(TCell("n", 1));
        TTableRange outer = MakeTableRange(outerFrom, true, outerTo, true);
        TTableRange inner = MakeTableRange(innerFrom, true, innerTo, true);
        auto got = Intersect(KeyTypesRef(types), outer, inner);
        UNIT_ASSERT(TableRangesEqual(got, inner));
    }

    Y_UNIT_TEST(TableRange_Intersect_FirstEmpty_ReturnsFirst) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> hiFrom;
        hiFrom.push_back(TCell::Make(10ULL));
        hiFrom.push_back(TCell("k", 1));
        TVector<TCell> loTo;
        loTo.push_back(TCell::Make(5ULL));
        loTo.push_back(TCell("k", 1));
        TTableRange emptyR = MakeTableRange(hiFrom, false, loTo, false);
        UNIT_ASSERT(emptyR.IsEmptyRange(KeyTypesRef(types)));

        TVector<TCell> gFrom;
        gFrom.push_back(TCell::Make(0ULL));
        gFrom.push_back(TCell("a", 1));
        TVector<TCell> gTo;
        gTo.push_back(TCell::Make(50ULL));
        gTo.push_back(TCell("z", 1));
        TTableRange good = MakeTableRange(gFrom, true, gTo, true);
        auto got = Intersect(KeyTypesRef(types), emptyR, good);
        UNIT_ASSERT(TableRangesEqual(got, emptyR));
    }

    Y_UNIT_TEST(CompareRanges_OverlapVsDisjoint) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> aFrom;
        aFrom.push_back(TCell::Make(1ULL));
        aFrom.push_back(TCell("a", 1));
        TVector<TCell> aTo;
        aTo.push_back(TCell::Make(5ULL));
        aTo.push_back(TCell("z", 1));
        TVector<TCell> bFrom;
        bFrom.push_back(TCell::Make(3ULL));
        bFrom.push_back(TCell("a", 1));
        TVector<TCell> bTo;
        bTo.push_back(TCell::Make(10ULL));
        bTo.push_back(TCell("z", 1));
        TTableRange ra = MakeTableRange(aFrom, true, aTo, true);
        TTableRange rb = MakeTableRange(bFrom, true, bTo, true);
        UNIT_ASSERT_VALUES_EQUAL(CompareRanges(ra, rb, KeyTypesRef(types)), 0);

        TVector<TCell> cFrom;
        cFrom.push_back(TCell::Make(100ULL));
        cFrom.push_back(TCell("a", 1));
        TVector<TCell> cTo;
        cTo.push_back(TCell::Make(200ULL));
        cTo.push_back(TCell("z", 1));
        TTableRange rc = MakeTableRange(cFrom, true, cTo, true);
        const int ab = CompareRanges(ra, rc, KeyTypesRef(types));
        UNIT_ASSERT(ab != 0);
    }

    Y_UNIT_TEST(CheckRangesOverlap_TwoIntervals) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> aFrom;
        aFrom.push_back(TCell::Make(1ULL));
        aFrom.push_back(TCell("a", 1));
        TVector<TCell> aTo;
        aTo.push_back(TCell::Make(5ULL));
        aTo.push_back(TCell("z", 1));
        TVector<TCell> bFrom;
        bFrom.push_back(TCell::Make(4ULL));
        bFrom.push_back(TCell("a", 1));
        TVector<TCell> bTo;
        bTo.push_back(TCell::Make(6ULL));
        bTo.push_back(TCell("z", 1));
        TTableRange ra = MakeTableRange(aFrom, true, aTo, true);
        TTableRange rb = MakeTableRange(bFrom, true, bTo, true);
        UNIT_ASSERT(CheckRangesOverlap(ra, rb, KeyTypesRef(types), KeyTypesRef(types)));
    }

    Y_UNIT_TEST(IsAllowedKeyType_JsonDisallowed_Uint64Allowed) {
        UNIT_ASSERT(!IsAllowedKeyType(NScheme::TTypeInfo(NScheme::NTypeIds::Json)));
        UNIT_ASSERT(!IsAllowedKeyType(NScheme::TTypeInfo(NScheme::NTypeIds::Float)));
        UNIT_ASSERT(IsAllowedKeyType(NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)));
        UNIT_ASSERT(IsAllowedKeyType(NScheme::TTypeInfo(NScheme::NTypeIds::Utf8)));
    }

    Y_UNIT_TEST(SerializedTableRange_KeyRangeRoundTrip_NonPoint) {
        constexpr ui64 T0 = 3ULL;
        constexpr ui64 T1 = 9ULL;
        TVector<TCell> fromCells;
        fromCells.push_back(TCell::Make(T0));
        fromCells.push_back(TCell("a", 1));
        TVector<TCell> toCells;
        toCells.push_back(TCell::Make(T1));
        toCells.push_back(TCell("b", 1));
        TSerializedTableRange ser(TSerializedCellVec::Serialize(fromCells), TSerializedCellVec::Serialize(toCells), false, true);

        NKikimrTx::TKeyRange kr;
        ser.Serialize(kr);
        TSerializedTableRange loaded;
        loaded.Load(kr);

        UNIT_ASSERT_VALUES_EQUAL(loaded.FromInclusive, ser.FromInclusive);
        UNIT_ASSERT_VALUES_EQUAL(loaded.ToInclusive, ser.ToInclusive);
        UNIT_ASSERT(!loaded.Point);
        UNIT_ASSERT(CellsEqual(loaded.From.GetCells(), ser.From.GetCells()));
        UNIT_ASSERT(CellsEqual(loaded.To.GetCells(), ser.To.GetCells()));
    }

    Y_UNIT_TEST(TRangesBuilder_TwoRanges) {
        using NOlap::TRangesBuilder;

        auto ydbPk = MakePairTsUtf8Pk();
        auto pkSchema = NArrow::MakeArrowSchema(ydbPk, {}).ValueOrDie();

        TVector<TCell> f0;
        f0.push_back(TCell::Make(1ULL));
        f0.push_back(TCell("a", 1));
        TVector<TCell> t0;
        t0.push_back(TCell::Make(2ULL));
        t0.push_back(TCell("b", 1));

        TVector<TCell> f1;
        f1.push_back(TCell::Make(100ULL));
        f1.push_back(TCell("c", 1));
        TVector<TCell> t1;
        t1.push_back(TCell::Make(200ULL));
        t1.push_back(TCell("d", 1));

        TRangesBuilder builder(ydbPk, pkSchema);
        builder.AddRange(TSerializedTableRange(TSerializedCellVec::Serialize(f0), TSerializedCellVec::Serialize(t0), true, true));
        builder.AddRange(TSerializedTableRange(TSerializedCellVec::Serialize(f1), TSerializedCellVec::Serialize(t1), true, true));
        auto filter = builder.Finish();
        UNIT_ASSERT_C(filter.IsSuccess(), filter.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(filter->Size(), 2);
    }

    // Point: same key prefix, Point flag (TTableRange point ctor via TSerializedTableRange copy).
    Y_UNIT_TEST(TRangesBuilder_PointRange) {
        using NOlap::TRangesBuilder;

        constexpr ui64 T0 = 42ULL;
        static constexpr const char K[] = "p";

        auto ydbPk = MakePairTsUtf8Pk();
        auto pkSchema = NArrow::MakeArrowSchema(ydbPk, {}).ValueOrDie();

        TVector<TCell> cells;
        cells.push_back(TCell::Make(T0));
        cells.push_back(TCell(K, sizeof(K) - 1));

        TConstArrayRef<TCell> cellsRef(cells);
        TTableRange pointRange(cellsRef);
        TSerializedTableRange ser(pointRange);
        UNIT_ASSERT(ser.Point);
        UNIT_ASSERT(!ser.ToTableRange().IsAmbiguousReason(2));

        TRangesBuilder builder(ydbPk, pkSchema);
        builder.AddRange(std::move(ser));
        auto filter = builder.Finish();
        UNIT_ASSERT_C(filter.IsSuccess(), filter.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(filter->Size(), 1);
    }

    // TTableRange::IsEmptyRange: for Point ranges it is always false (scheme_tabledefs.cpp).
    Y_UNIT_TEST(Point_IsEmptyRange_AlwaysFalse) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> cells;
        cells.push_back(TCell::Make(1ULL));
        cells.push_back(TCell("k", 1));
        TConstArrayRef<TCell> ref(cells);
        TTableRange point(ref);
        UNIT_ASSERT(point.Point);
        UNIT_ASSERT(!point.IsEmptyRange(KeyTypesRef(types)));
    }

    // Point (null, null) on a full key is not ambiguous for columnCount=2.
    Y_UNIT_TEST(Point_IsAmbiguousReason_NullFullKey_Ok) {
        TVector<TCell> cells;
        cells.emplace_back();
        cells.emplace_back();
        TConstArrayRef<TCell> ref(cells);
        TTableRange point(ref);
        TSerializedTableRange ser(point);
        UNIT_ASSERT(ser.Point);
        UNIT_ASSERT(!ser.ToTableRange().IsAmbiguousReason(2));
    }

    Y_UNIT_TEST(ComparePointAndRange_InsideClosedInterval) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> pCells;
        pCells.push_back(TCell::Make(15ULL));
        pCells.push_back(TCell("m", 1));
        TConstArrayRef<TCell> pref(pCells);

        TVector<TCell> rFrom;
        rFrom.push_back(TCell::Make(10ULL));
        rFrom.push_back(TCell("a", 1));
        TVector<TCell> rTo;
        rTo.push_back(TCell::Make(20ULL));
        rTo.push_back(TCell("z", 1));
        TTableRange interval = MakeTableRange(rFrom, true, rTo, true);

        UNIT_ASSERT_VALUES_EQUAL(ComparePointAndRange(pref, interval, KeyTypesRef(types), KeyTypesRef(types)), 0);
    }

    Y_UNIT_TEST(ComparePointAndRange_BelowExclusiveFrom) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> pCells;
        pCells.push_back(TCell::Make(10ULL));
        pCells.push_back(TCell("a", 1));
        TConstArrayRef<TCell> pref(pCells);

        TVector<TCell> rFrom = pCells;
        TVector<TCell> rTo;
        rTo.push_back(TCell::Make(20ULL));
        rTo.push_back(TCell("z", 1));
        TTableRange interval = MakeTableRange(rFrom, false, rTo, true);

        UNIT_ASSERT_VALUES_EQUAL(ComparePointAndRange(pref, interval, KeyTypesRef(types), KeyTypesRef(types)), -1);
    }

    Y_UNIT_TEST(ComparePointAndRange_AboveExclusiveTo) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> pCells;
        pCells.push_back(TCell::Make(20ULL));
        pCells.push_back(TCell("z", 1));
        TConstArrayRef<TCell> pref(pCells);

        TVector<TCell> rFrom;
        rFrom.push_back(TCell::Make(10ULL));
        rFrom.push_back(TCell("a", 1));
        TVector<TCell> rTo = pCells;
        TTableRange interval = MakeTableRange(rFrom, true, rTo, false);

        UNIT_ASSERT_VALUES_EQUAL(ComparePointAndRange(pref, interval, KeyTypesRef(types), KeyTypesRef(types)), 1);
    }

    Y_UNIT_TEST(CheckRangesOverlap_TwoEqualPoints) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> cells;
        cells.push_back(TCell::Make(7ULL));
        cells.push_back(TCell("x", 1));
        TConstArrayRef<TCell> ref(cells);
        TTableRange p1(ref);
        TTableRange p2(ref);
        UNIT_ASSERT(CheckRangesOverlap(p1, p2, KeyTypesRef(types), KeyTypesRef(types)));
    }

    Y_UNIT_TEST(CheckRangesOverlap_TwoDistinctPoints) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> c1;
        c1.push_back(TCell::Make(1ULL));
        c1.push_back(TCell("a", 1));
        TVector<TCell> c2;
        c2.push_back(TCell::Make(2ULL));
        c2.push_back(TCell("b", 1));
        TConstArrayRef<TCell> r1(c1);
        TConstArrayRef<TCell> r2(c2);
        TTableRange p1(r1);
        TTableRange p2(r2);
        UNIT_ASSERT(!CheckRangesOverlap(p1, p2, KeyTypesRef(types), KeyTypesRef(types)));
    }

    Y_UNIT_TEST(CheckRangesOverlap_PointInsideInterval) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> pCells;
        pCells.push_back(TCell::Make(5ULL));
        pCells.push_back(TCell("m", 1));
        TConstArrayRef<TCell> prefInside(pCells);
        TTableRange point(prefInside);

        TVector<TCell> rFrom;
        rFrom.push_back(TCell::Make(1ULL));
        rFrom.push_back(TCell("a", 1));
        TVector<TCell> rTo;
        rTo.push_back(TCell::Make(10ULL));
        rTo.push_back(TCell("z", 1));
        TTableRange interval = MakeTableRange(rFrom, true, rTo, true);

        UNIT_ASSERT(CheckRangesOverlap(point, interval, KeyTypesRef(types), KeyTypesRef(types)));
        UNIT_ASSERT(CheckRangesOverlap(interval, point, KeyTypesRef(types), KeyTypesRef(types)));
    }

    Y_UNIT_TEST(CheckRangesOverlap_PointOutsideInterval) {
        TVector<NScheme::TTypeInfo> types = PairTsUtf8KeyTypes();
        TVector<TCell> pCells;
        pCells.push_back(TCell::Make(100ULL));
        pCells.push_back(TCell("m", 1));
        TConstArrayRef<TCell> prefOutside(pCells);
        TTableRange point(prefOutside);

        TVector<TCell> rFrom;
        rFrom.push_back(TCell::Make(1ULL));
        rFrom.push_back(TCell("a", 1));
        TVector<TCell> rTo;
        rTo.push_back(TCell::Make(10ULL));
        rTo.push_back(TCell("z", 1));
        TTableRange interval = MakeTableRange(rFrom, true, rTo, true);

        UNIT_ASSERT(!CheckRangesOverlap(point, interval, KeyTypesRef(types), KeyTypesRef(types)));
    }

    Y_UNIT_TEST(SerializedTableRange_Point_SerializeKeyRange_ToEqualsFrom) {
        TVector<TCell> cells;
        cells.push_back(TCell::Make(99ULL));
        cells.push_back(TCell("q", 1));
        TConstArrayRef<TCell> cellsRef(cells);
        TTableRange asPoint(cellsRef);
        TSerializedTableRange ser(asPoint);

        NKikimrTx::TKeyRange kr;
        ser.Serialize(kr);
        UNIT_ASSERT_VALUES_EQUAL(kr.GetFrom(), kr.GetTo());
        UNIT_ASSERT(kr.GetFromInclusive());
        UNIT_ASSERT(kr.GetToInclusive());
    }

    // Load() does not restore the Point flag; in protobuf, From/To cells are the same for a point range.
    Y_UNIT_TEST(SerializedTableRange_Point_SerializeLoad_CellsPreserved) {
        TVector<TCell> cells;
        cells.push_back(TCell::Make(8ULL));
        cells.push_back(TCell("w", 1));
        TConstArrayRef<TCell> cellsRefW(cells);
        TTableRange asPointW(cellsRefW);
        TSerializedTableRange ser(asPointW);

        NKikimrTx::TKeyRange kr;
        ser.Serialize(kr);
        TSerializedTableRange loaded;
        loaded.Load(kr);

        UNIT_ASSERT(!loaded.Point);
        UNIT_ASSERT(CellsEqual(loaded.From.GetCells(), ser.From.GetCells()));
        UNIT_ASSERT(CellsEqual(loaded.To.GetCells(), ser.From.GetCells()));
        UNIT_ASSERT(loaded.ToInclusive);
    }

    // Adding a second point after the first one yields "not sorted sequence":
    // the To-predicate of the first point crosses the From-predicate of the second one
    // (see TPKRangesFilter::Add / CrossRanges).
    Y_UNIT_TEST(TRangesBuilder_TwoPointsSecondFailsNotSortedSequence) {
        using NOlap::TRangesBuilder;

        auto ydbPk = MakePairTsUtf8Pk();
        auto pkSchema = NArrow::MakeArrowSchema(ydbPk, {}).ValueOrDie();

        TVector<TCell> c0;
        c0.push_back(TCell::Make(1ULL));
        c0.push_back(TCell("a", 1));
        TVector<TCell> c1;
        c1.push_back(TCell::Make(1000ULL));
        c1.push_back(TCell("z", 1));

        TConstArrayRef<TCell> ref0(c0);
        TConstArrayRef<TCell> ref1(c1);
        TTableRange pt0(ref0);
        TTableRange pt1(ref1);
        TRangesBuilder builder(ydbPk, pkSchema);
        builder.AddRange(TSerializedTableRange(pt0));
        builder.AddRange(TSerializedTableRange(pt1));
        auto filter = builder.Finish();
        UNIT_ASSERT(!filter.IsSuccess());
        UNIT_ASSERT_C(filter.GetErrorMessage().Contains("not sorted sequence"), filter.GetErrorMessage());
    }

    // Key ranges over a key with nullable columns, as KQP sends them for a table with the key (a Int64, b Int64).
    // A NULL cell of a bound is the value NULL, the smallest one, and not an open end. Each case says which rows of
    // NullKeyRows() the ranges select.
    Y_UNIT_TEST(TRangesBuilder_NullCellsInBounds) {
        const auto ydbPk = MakeInt64Pk({ "a", "b" });
        const auto pkSchema = NArrow::MakeArrowSchema(ydbPk, {}).ValueOrDie();
        const std::vector<TNullableKey> rows = NullKeyRows();
        constexpr std::nullopt_t Null = std::nullopt;

        CheckKeyRangesSelect(ydbPk, rows,
            {
                { "a IS NULL", { { { Null, Null }, true, { Null }, true } }, { 0, 1, 2 } },
                { "a = 0", { { { 0, Null }, true, { 0 }, true } }, { 3, 4 } },   // a point, not the prefix a = 1
                { "a = 1 AND b IS NULL", { { { 1, Null }, true, { 1, Null }, true } }, { 5 } },
                { "a IS NULL AND b IS NULL", { { { Null, Null }, true, { Null, Null }, true } }, { 0 } },
                { "a IS NULL AND b IS NOT NULL", { { { Null, Null }, false, { Null }, true } }, { 1, 2 } },
                { "a IS NULL AND b > 0", { { { Null, 0 }, false, { Null }, true } }, { 2 } },
                { "a IS NULL AND b < 5", { { { Null, Null }, false, { Null, 5 }, false } }, { 1 } },
                { "a = 1 AND b <= 5", { { { 1, Null }, false, { 1, 5 }, true } }, { 6 } },
                { "a > 0", { { { 0 }, false, {}, false } }, { 5, 6, 7 } },
                { "a IS NOT NULL", { { { Null }, false, {}, false } }, { 3, 4, 5, 6, 7 } },
                { "a < 1", { { { Null }, false, { 1, Null }, false } }, { 3, 4 } },
                { "a <= 1", { { { Null }, false, { 1 }, true } }, { 3, 4, 5, 6 } },
                { "everything", { { { Null, Null }, true, {}, false } }, { 0, 1, 2, 3, 4, 5, 6, 7 } },
                { "a IS NULL OR (a = 1 AND b IS NULL) OR a = 2",
                    { { { Null, Null }, true, { Null }, true }, { { 1, Null }, true, { 1, Null }, true }, { { 2, Null }, true, { 2 }, true } },
                    { 0, 1, 2, 5, 7 } },   // the second range starts at the key the first one ends before
                { "(a IS NULL AND b < 5) OR (a IS NULL AND b = 5)",
                    { { { Null, Null }, false, { Null, 5 }, false }, { { Null, 5 }, true, { Null, 5 }, true } }, { 1, 2 } },
            });

        // portions that lie apart from the range are not read at all
        const TKeyRange nullPrefix = { { Null, Null }, true, { Null }, true };
        const TKeyRange pointWithNull = { { 1, Null }, true, { 1, Null }, true };
        UNIT_ASSERT(UsageOfRows(ydbPk, rows, nullPrefix, 3, 7) == NOlap::TPKRangeFilter::EUsageClass::NoUsage);
        UNIT_ASSERT(UsageOfRows(ydbPk, rows, pointWithNull, 0, 4) == NOlap::TPKRangeFilter::EUsageClass::NoUsage);
        UNIT_ASSERT(UsageOfRows(ydbPk, rows, pointWithNull, 6, 7) == NOlap::TPKRangeFilter::EUsageClass::NoUsage);

        // ranges must come in key order and must not intersect; NULL cells take part in that order as values
        UNIT_ASSERT(!BuildRangesFilter(ydbPk, pkSchema, { pointWithNull, nullPrefix }).IsSuccess());
        UNIT_ASSERT(!BuildRangesFilter(ydbPk, pkSchema, { nullPrefix, { { Null, 5 }, true, { Null, 5 }, true } }).IsSuccess());
    }

    // The same for the key (a Int64, b Int64, c Int64): a NULL cell in the middle of a point, of a prefix and of a
    // bound. Each case says which rows of NullKeyRowsOfThreeColumns() the ranges select.
    Y_UNIT_TEST(TRangesBuilder_NullCellsInBoundsOfThreeColumnKey) {
        const auto ydbPk = MakeInt64Pk({ "a", "b", "c" });
        const auto pkSchema = NArrow::MakeArrowSchema(ydbPk, {}).ValueOrDie();
        const std::vector<TNullableKey> rows = NullKeyRowsOfThreeColumns();
        constexpr std::nullopt_t Null = std::nullopt;

        CheckKeyRangesSelect(ydbPk, rows,
            {
                { "a = 1", { { { 1, Null, Null }, true, { 1 }, true } }, { 3, 4, 5, 6, 7, 8 } },
                // a prefix of two columns, not the prefix a = 1
                { "a = 1 AND b IS NULL", { { { 1, Null, Null }, true, { 1, Null }, true } }, { 3, 4, 5 } },
                // a point, not the prefix (1, NULL)
                { "a = 1 AND b IS NULL AND c IS NULL", { { { 1, Null, Null }, true, { 1, Null, Null }, true } }, { 3 } },
                { "a = 1 AND b IS NULL AND c = 5", { { { 1, Null, 5 }, true, { 1, Null, 5 }, true } }, { 4 } },
                { "a = 1 AND b IS NULL AND c > 5", { { { 1, Null, 5 }, false, { 1, Null }, true } }, { 5 } },
                { "a = 1 AND b IS NULL AND c >= 5", { { { 1, Null, 5 }, true, { 1, Null }, true } }, { 4, 5 } },
                { "a = 1 AND b IS NULL AND c IS NOT NULL", { { { 1, Null, Null }, false, { 1, Null }, true } }, { 4, 5 } },
                { "a = 1 AND b IS NULL AND c < 7", { { { 1, Null, Null }, false, { 1, Null, 7 }, false } }, { 4 } },
                { "a = 1 AND b IS NOT NULL", { { { 1, Null }, false, { 1 }, true } }, { 6, 7, 8 } },
                { "a = 1 AND b = 0 AND c IS NULL", { { { 1, 0, Null }, true, { 1, 0, Null }, true } }, { 6 } },
                { "a = 1 AND b > 0", { { { 1, 0 }, false, { 1 }, true } }, { 8 } },
                { "a = 1 AND b < 5", { { { 1, Null }, false, { 1, 5, Null }, false } }, { 6, 7 } },
                { "a IS NULL", { { { Null, Null, Null }, true, { Null }, true } }, { 0, 1, 2 } },
                { "a IS NULL AND b IS NULL", { { { Null, Null, Null }, true, { Null, Null }, true } }, { 0, 1 } },
                { "a IS NULL AND b IS NULL AND c IS NULL", { { { Null, Null, Null }, true, { Null, Null, Null }, true } }, { 0 } },
                { "a IS NULL AND b IS NULL AND c IS NOT NULL", { { { Null, Null, Null }, false, { Null, Null }, true } }, { 1 } },
                { "a > 1", { { { 1 }, false, {}, false } }, { 9, 10, 11 } },
                { "everything", { { { Null, Null, Null }, true, {}, false } }, { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 } },
                { "(a = 1 AND b IS NULL AND c = 5) OR (a = 2 AND b IS NULL)",
                    { { { 1, Null, 5 }, true, { 1, Null, 5 }, true }, { { 2, Null, Null }, true, { 2, Null }, true } }, { 4, 9, 10 } },
                { "b IS NULL AND c IS NULL for every a",
                    { { { Null, Null, Null }, true, { Null, Null, Null }, true }, { { 1, Null, Null }, true, { 1, Null, Null }, true },
                        { { 2, Null, Null }, true, { 2, Null, Null }, true } },
                    { 0, 3, 9 } },   // the second range starts at the key the first one ends before
                { "(a = 1 AND b IS NULL AND c < 7) OR (a = 1 AND b IS NULL AND c = 7)",
                    { { { 1, Null, Null }, false, { 1, Null, 7 }, false }, { { 1, Null, 7 }, true, { 1, Null, 7 }, true } }, { 4, 5 } },
            });

        // portions that lie apart from the range are not read at all
        const TKeyRange prefixWithNull = { { 1, Null, Null }, true, { 1, Null }, true };
        const TKeyRange pointWithNull = { { 1, Null, 5 }, true, { 1, Null, 5 }, true };
        UNIT_ASSERT(UsageOfRows(ydbPk, rows, prefixWithNull, 0, 2) == NOlap::TPKRangeFilter::EUsageClass::NoUsage);
        UNIT_ASSERT(UsageOfRows(ydbPk, rows, prefixWithNull, 6, 11) == NOlap::TPKRangeFilter::EUsageClass::NoUsage);
        UNIT_ASSERT(UsageOfRows(ydbPk, rows, pointWithNull, 0, 3) == NOlap::TPKRangeFilter::EUsageClass::NoUsage);
        UNIT_ASSERT(UsageOfRows(ydbPk, rows, pointWithNull, 5, 11) == NOlap::TPKRangeFilter::EUsageClass::NoUsage);

        // ranges must come in key order and must not intersect; NULL cells take part in that order as values
        UNIT_ASSERT(!BuildRangesFilter(ydbPk, pkSchema, { pointWithNull, prefixWithNull }).IsSuccess());
        UNIT_ASSERT(!BuildRangesFilter(ydbPk, pkSchema, { prefixWithNull, pointWithNull }).IsSuccess());
    }
}

}   // namespace NKikimr
