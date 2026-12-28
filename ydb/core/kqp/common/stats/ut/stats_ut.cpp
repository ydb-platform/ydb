#include <ydb/core/kqp/common/stats/cs_scan_stats.h>
#include <ydb/core/kqp/common/stats/query_stats.h>
#include <ydb/core/kqp/common/stats/ru_calc.h>
#include <ydb/core/protos/cs_scan_stats.pb.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/protos/kqp_stats.pb.h>
#include <ydb/library/yql/dq/actors/protos/dq_stats.pb.h>
#include <ydb/public/api/protos/ydb_query_stats.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <algorithm>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(KqpPublicQueryStats) {
    Y_UNIT_TEST(RequestUnitsAccountForIoAndCpu) {
        TProgressStatEntry stats;
        stats.ReadIOStat.Rows = 2;
        stats.ReadIOStat.Bytes = 9000;
        UNIT_ASSERT_VALUES_EQUAL(NRuCalc::CalcRequestUnit(stats), 3);

        stats.ComputeTime = TDuration::MicroSeconds(6000);
        UNIT_ASSERT_VALUES_EQUAL(NRuCalc::CalcRequestUnit(stats), 4);
        UNIT_ASSERT_VALUES_EQUAL(NRuCalc::CalcRequestUnit({}), 1);
    }

    Y_UNIT_TEST(QueryStatsIncludeCpuAndSortedTableAccesses) {
        NKikimrKqp::TQueryResponse response;
        auto& stats = *response.MutableQueryStats();
        stats.SetWorkerCpuTimeUs(3);
        stats.MutableCompilation()->SetCpuTimeUs(11);
        auto& execution = *stats.AddExecutions();
        execution.SetCpuTimeUs(7);
        auto& secondTable = *execution.AddTables();
        secondTable.SetTablePath("/Root/B");
        secondTable.SetReadRows(2);
        secondTable.SetReadBytes(100);
        execution.AddTables()->SetTablePath("/Root/A");
        response.SetQueryPlan("query plan");

        Ydb::TableStats::QueryStats result;
        FillQueryStats(result, response);
        UNIT_ASSERT_VALUES_EQUAL(result.total_cpu_time_us(), 21);
        UNIT_ASSERT_VALUES_EQUAL(result.process_cpu_time_us(), 3);
        UNIT_ASSERT_VALUES_EQUAL(result.query_plan(), "query plan");
        const auto& tables = result.query_phases(0).table_access();
        UNIT_ASSERT_VALUES_EQUAL(tables.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(tables[0].name(), "/Root/A");
        UNIT_ASSERT_VALUES_EQUAL(tables[1].name(), "/Root/B");
        UNIT_ASSERT_VALUES_EQUAL(tables[1].reads().rows(), 2);
        UNIT_ASSERT_VALUES_EQUAL(tables[1].reads().bytes(), 100);
    }
}

Y_UNIT_TEST_SUITE(KqpCsScanStats) {
    Y_UNIT_TEST(MergeMeasurementIncludesMeasuredZero) {
        NColumnShard::TStep target;
        const auto merge = [&](ui64 count, ui64 sum, ui64 min, ui64 max) {
            NColumnShard::TStep source;
            auto* rows = source.MutablePKFilter()->MutableOutputRows();
            rows->SetCount(count);
            rows->SetSum(sum);
            rows->SetMin(min);
            rows->SetMax(max);
            MergeStepDetails(target, source);
        };
        merge(2, 15, 5, 10);
        merge(0, 0, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(target.GetPKFilter().GetOutputRows().GetMin(), 5);
        merge(2, 24, 4, 20);
        merge(1, 0, 0, 0);
        const auto& rows = target.GetPKFilter().GetOutputRows();
        UNIT_ASSERT_VALUES_EQUAL(rows.GetCount(), 5);
        UNIT_ASSERT_VALUES_EQUAL(rows.GetSum(), 39);
        UNIT_ASSERT_VALUES_EQUAL(rows.GetMin(), 0);
        UNIT_ASSERT_VALUES_EQUAL(rows.GetMax(), 20);
    }

    Y_UNIT_TEST(MergeScanStatsByMetastepAndStep) {
        using namespace NColumnShard;

        const auto makeSnapshot = [](ui32 columnId, ui64 bytes, ui64 calls, ui64 active, ui64 wait) {
            TScanStats stats;
            auto* metastep = stats.AddMetasteps();
            metastep->SetKind(FETCH_PROJECTION_COLUMNS);
            metastep->SetCalls(1);
            auto* step = metastep->AddSteps();
            step->SetName("FETCHING_COLUMNS");
            step->SetCalls(calls);
            step->SetActiveTimeUs(active);
            step->SetWaitTimeUs(wait);
            auto* column = step->MutableFetchColumns()->AddReadBytesPerColumn();
            column->SetColumnId(columnId);
            SetSingleMeasurement(*column->MutableReadBytes(), bytes);
            return stats;
        };
        const auto addSharding = [](TScanStats& stats) {
            auto* metastep = stats.AddMetasteps();
            metastep->SetKind(SHARDING_FILTER);
            auto* step = metastep->AddSteps();
            step->SetName("SHARDING");
            return step->MutableShardingFilter();
        };
        const auto addColumn = [](TAssembleDetails& details, const char* codec) {
            auto* column = details.AddColumns();
            column->SetColumnId(1);
            column->SetCodec(codec);
            return column;
        };
        const auto addAssemble = [&](TScanStats& stats, const char* encoding, ui64 bytes) {
            auto* step = stats.MutableMetasteps(0)->AddSteps();
            step->SetName("ASSEMBLER::LAST");
            auto& info = *addColumn(*step->MutableAssemble(), "zstd");
            info.SetEncoding(encoding);
            SetSingleMeasurement(*info.MutableInputBytes(), bytes);
            SetSingleMeasurement(*info.MutableOutputBytes(), bytes * 2);
            return step->MutableAssemble();
        };

        auto merged = makeSnapshot(1, 27, 2, 10, 4);
        addAssemble(merged, "Dictionary", 10);
        auto* firstFilter = addSharding(merged);
        firstFilter->MutableInputRows()->SetCount(1);
        firstFilter->MutableInputRows()->SetSum(27);
        firstFilter->AddColumnIds(3);
        firstFilter->AddColumnIds(1);

        auto other = makeSnapshot(3, 0, 9, 100, 40);
        addAssemble(other, "Plain", 7);
        MergeScanStats(merged, other);

        auto repeat = makeSnapshot(2, 0, 3, 5, 6);
        auto* repeatFetch = repeat.MutableMetasteps(0)->MutableSteps(0)->MutableFetchColumns()->AddReadBytesPerColumn();
        repeatFetch->SetColumnId(1);
        SetSingleMeasurement(*repeatFetch->MutableReadBytes(), 13);
        auto& assemble = *addAssemble(repeat, "Dictionary", 30);
        auto* lz4 = addColumn(assemble, "lz4");
        SetSingleMeasurement(*lz4->MutableInputBytes(), 7);
        SetSingleMeasurement(*addColumn(assemble, "")->MutableOutputBytes(), 13);
        SetSingleMeasurement(*addColumn(assemble, "UNCOMPRESSED")->MutableOutputBytes(), 19);
        auto* repeatFilter = addSharding(repeat);
        repeatFilter->MutableOutputRows()->SetCount(1);
        repeatFilter->AddColumnIds(2);
        repeatFilter->AddColumnIds(1);
        MergeScanStats(merged, repeat);

        UNIT_ASSERT_VALUES_EQUAL(merged.MetastepsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(merged.GetMetasteps(0).GetCalls(), 3);
        UNIT_ASSERT_VALUES_EQUAL(merged.GetMetasteps(0).StepsSize(), 2);
        const auto& step = merged.GetMetasteps(0).GetSteps(0);
        UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 14);
        UNIT_ASSERT_VALUES_EQUAL(step.GetActiveTimeUs(), 115);
        UNIT_ASSERT_VALUES_EQUAL(step.GetWaitTimeUs(), 50);
        const auto& bytes = step.GetFetchColumns().GetReadBytesPerColumn();
        UNIT_ASSERT_VALUES_EQUAL(bytes.size(), 3);
        for (ui32 id : {1u, 2u, 3u}) {
            const auto it = std::ranges::find(bytes, id, &TFetchColumnsDetails::TColumnReadBytes::GetColumnId);
            UNIT_ASSERT(it != bytes.end());
            const auto& read = it->GetReadBytes();
            UNIT_ASSERT_VALUES_EQUAL(read.GetSum(), id == 1 ? 40 : 0);
            UNIT_ASSERT_VALUES_EQUAL(read.GetCount(), id == 1 ? 2 : 1);
            UNIT_ASSERT_VALUES_EQUAL(read.GetMin(), id == 1 ? 13 : 0);
            UNIT_ASSERT_VALUES_EQUAL(read.GetMax(), id == 1 ? 27 : 0);
        }
        const auto& assembled = merged.GetMetasteps(0).GetSteps(1).GetAssemble();
        UNIT_ASSERT_VALUES_EQUAL(assembled.ColumnsSize(), 5);
        const auto findColumn = [&](TStringBuf codec, TStringBuf encoding = {}) -> const TAssembleDetails::TColumnAssemblerInfo& {
            const auto& columns = assembled.GetColumns();
            const auto it = std::ranges::find_if(columns, [&](const auto& column) {
                return column.GetColumnId() == 1 && column.GetCodec() == codec && column.GetEncoding() == encoding;
            });
            UNIT_ASSERT(it != columns.end());
            return *it;
        };
        UNIT_ASSERT_VALUES_EQUAL(findColumn("").GetOutputBytes().GetSum(), 13);
        UNIT_ASSERT_VALUES_EQUAL(findColumn("UNCOMPRESSED").GetOutputBytes().GetSum(), 19);
        UNIT_ASSERT_VALUES_EQUAL(findColumn("zstd", "Plain").GetInputBytes().GetSum(), 7);
        const auto& zstdStats = findColumn("zstd", "Dictionary");
        UNIT_ASSERT_VALUES_EQUAL(zstdStats.GetInputBytes().GetCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(zstdStats.GetInputBytes().GetSum(), 40);
        UNIT_ASSERT_VALUES_EQUAL(zstdStats.GetOutputBytes().GetCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(zstdStats.GetOutputBytes().GetSum(), 80);
        const auto& lz4Stats = findColumn("lz4");
        UNIT_ASSERT_VALUES_EQUAL(lz4Stats.GetInputBytes().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(lz4Stats.GetInputBytes().GetSum(), 7);
        UNIT_ASSERT(!lz4Stats.HasOutputBytes());
        const auto& filter = merged.GetMetasteps(1).GetSteps(0).GetShardingFilter();
        UNIT_ASSERT_VALUES_EQUAL(filter.GetInputRows().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(filter.GetInputRows().GetSum(), 27);
        UNIT_ASSERT_VALUES_EQUAL(filter.GetOutputRows().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(filter.GetOutputRows().GetSum(), 0);
        UNIT_ASSERT_VALUES_EQUAL(filter.ColumnIdsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(filter.GetColumnIds(0), 1);
        UNIT_ASSERT_VALUES_EQUAL(filter.GetColumnIds(1), 2);
        UNIT_ASSERT_VALUES_EQUAL(filter.GetColumnIds(2), 3);
    }
}

} // namespace NKikimr::NKqp
