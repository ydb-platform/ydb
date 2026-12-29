#include <ydb/core/kqp/query_plan/query_plan.h>
#include <ydb/core/protos/cs_scan_stats.pb.h>
#include <ydb/core/protos/kqp_stats.pb.h>
#include <ydb/library/yql/dq/actors/protos/dq_stats.pb.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>

#include <google/protobuf/text_format.h>

namespace NKikimr::NKqp {
    namespace {
        NJson::TJsonValue Render(const TString& scan) {
            NKqpProto::TKqpStageExtraStats extra;
            UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(scan, extra.MutableCsScanStats()), scan);
            NYql::NDqProto::TDqExecutionStats stats;
            auto* stage = stats.AddStages();
            stage->SetStageGuid("read");
            stage->SetStageId(7);
            stage->MutableExtra()->PackFrom(extra);
            const auto plan = AddExecStatsToTxPlan(
                R"json({"Plans":[
                    {"StageGuid":"read","Operators":[{"Name":"TableRangeScan","ReadRanges":["[1, 2)"]}]},
                    {"StageGuid":"other"}
                ]})json", stats, true,
                [](ui32 stageId) {
                    UNIT_ASSERT_VALUES_EQUAL(stageId, 7);
                    return [](ui32 id) -> TStringBuf {
                        if (id == 1) {
                            return "key";
                        }
                        return id == 2 ? "amount" : "";
                    };
                });
            NJson::TJsonValue result;
            UNIT_ASSERT(NJson::ReadJsonTree(plan, &result, true));
            UNIT_ASSERT_VALUES_EQUAL(result["Plans"][0]["Operators"][0]["ReadRanges"][0].GetStringSafe(), "[1, 2)");
            UNIT_ASSERT(!result["Plans"][1].Has("Stats"));
            const auto& node = result["Plans"][0]["Stats"];
            return node["CsScanStats"];
        }
    } // namespace

    Y_UNIT_TEST_SUITE(KqpCsScanPlan) {
        Y_UNIT_TEST(OnlyExecutedStepsContributeToThePlan) {
            UNIT_ASSERT(!Render("").IsDefined());
            UNIT_ASSERT(!Render(R"(Metasteps { Kind: PK_FILTER Steps { Name: "PREDICATE" PKFilter {} } })").IsDefined());
            const auto scan = Render(R"(
                Metasteps { Kind: PROGRAM Calls: 2 Steps { Name: "PROGRAM_EXECUTION" Calls: 3 Program {} } }
                Metasteps { Kind: PREPARE_SOURCE Calls: 2
                    Steps { Name: "INITIALIZE_SOURCE" Calls: 2 ActiveTimeUs: 5 }
                    Steps { Name: "DETECT_IN_MEM_FLAG" Calls: 2 WaitTimeUs: 8 }
                }
                Metasteps { Kind: PK_FILTER Calls: 1
                    Steps { Name: "ALLOCATE_MEMORY::FILTER" }
                    Steps { Name: "PREDICATE" Calls: 1 ActiveTimeUs: 7 WaitTimeUs: 3 PKFilter {
                        ColumnIds: [2, 1] InputRows { Sum: 9 Min: 4 Max: 5 Count: 2 } OutputRows { Count: 2 }
                    } }
                }
            )");
            UNIT_ASSERT_VALUES_EQUAL(scan["SourcesCount"].GetUIntegerSafe(), 2);
            UNIT_ASSERT_VALUES_EQUAL(scan["ActiveTimeUs"].GetUIntegerSafe(), 12);
            UNIT_ASSERT_VALUES_EQUAL(scan["WaitTimeUs"].GetUIntegerSafe(), 11);
            UNIT_ASSERT(!scan.Has("RequestedMemoryBytes"));
            const auto& metas = scan["Metasteps"];
            UNIT_ASSERT_VALUES_EQUAL(metas[0]["Name"].GetStringSafe(), "PREPARE_SOURCE");
            UNIT_ASSERT_VALUES_EQUAL(metas[0]["ActiveTimeUs"].GetUIntegerSafe(), 5);
            UNIT_ASSERT_VALUES_EQUAL(metas[0]["WaitTimeUs"].GetUIntegerSafe(), 8);
            UNIT_ASSERT(!metas[0]["Steps"][0].Has("Details"));
            UNIT_ASSERT_VALUES_EQUAL(metas[1]["Name"].GetStringSafe(), "PK_FILTER");
            UNIT_ASSERT(!metas[1].Has("Details"));
            UNIT_ASSERT_VALUES_EQUAL(metas[1]["Steps"].GetArraySafe().size(), 1);
            const auto& pk = metas[1]["Steps"][0]["Details"];
            UNIT_ASSERT_VALUES_EQUAL(pk["Columns"][0].GetStringSafe(), "key");
            UNIT_ASSERT_VALUES_EQUAL(pk["Columns"][1].GetStringSafe(), "amount");
            UNIT_ASSERT(!pk.Has("Predicate"));
            UNIT_ASSERT_VALUES_EQUAL(pk["InputRows"]["Min"].GetUIntegerSafe(), 4);
            UNIT_ASSERT_VALUES_EQUAL(pk["OutputRows"]["Sum"].GetUIntegerSafe(), 0);
            UNIT_ASSERT(!pk.Has("RemovedRows"));
            UNIT_ASSERT_VALUES_EQUAL(metas[2]["Calls"].GetUIntegerSafe(), 2);
            UNIT_ASSERT_VALUES_EQUAL(metas[2]["Steps"][0]["Calls"].GetUIntegerSafe(), 3);
            UNIT_ASSERT_VALUES_EQUAL(metas[2]["Steps"][0]["ActiveTimeUs"].GetUIntegerSafe(), 0);
            UNIT_ASSERT(!metas[2]["Steps"][0].Has("Details"));
        }

        Y_UNIT_TEST(ReserveFetchAndAssembleTotals) {
            const auto scan = Render(R"(
                Metasteps { Kind: FETCH_FILTER_INPUTS Calls: 1
                    Steps { Name: "ALLOCATE_MEMORY::FILTER" Calls: 1 ReserveMemory { Sum: 88 Count: 1 Min: 88 Max: 88 } }
                    Steps { Name: "FETCHING_COLUMNS" Calls: 1 FetchColumns {
                        ReadBytesPerColumn { ColumnId: 2 ReadBytes { Count: 1 } }
                        ReadBytesPerColumn { ColumnId: 1 ReadBytes { Sum: 12 Count: 2 Max: 8 Min: 4 } }
                    } }
                }
                Metasteps { Kind: FETCH_PROJECTION_COLUMNS Calls: 1
                    Steps { Name: "ALLOCATE_MEMORY::FETCHING" Calls: 1 ReserveMemory { Sum: 48 Count: 1 Min: 48 Max: 48 } }
                    Steps { Name: "ASSEMBLER::LAST" Calls: 1 Assemble {
                        Columns { ColumnId: 9 InputBytes { Count: 1 Sum: 4 } }
                        Columns { ColumnId: 2 Codec: "ZSTD" Encoding: "PLAIN" InputBytes { Count: 1 Sum: 5 } }
                        Columns { ColumnId: 2 Codec: "ZSTD" Encoding: "DICTIONARY" InputBytes { Count: 1 Sum: 2 } OutputBytes { Count: 1 Sum: 18 } }
                        Columns { ColumnId: 2 Codec: "LZ4" Encoding: "PLAIN" InputBytes { Count: 1 Sum: 1 } OutputBytes { Count: 1 Sum: 7 } }
                        Columns { ColumnId: 1 }
                    } }
                }
            )");
            const auto& memory = scan["RequestedMemoryBytes"];
            UNIT_ASSERT_VALUES_EQUAL(memory["Sum"].GetUIntegerSafe(), 136);
            UNIT_ASSERT_VALUES_EQUAL(memory["Count"].GetUIntegerSafe(), 2);
            UNIT_ASSERT_VALUES_EQUAL(memory["Min"].GetUIntegerSafe(), 48);
            UNIT_ASSERT_VALUES_EQUAL(memory["Max"].GetUIntegerSafe(), 88);
            UNIT_ASSERT(!scan.Has("TotalRequestedMemoryBytes"));
            const auto& steps = scan["Metasteps"][0]["Steps"];
            UNIT_ASSERT_VALUES_EQUAL(steps[0]["Details"]["RequestedMemoryBytes"]["Sum"].GetUIntegerSafe(), 88);
            UNIT_ASSERT(!steps[0]["Details"].Has("TotalRequestedMemoryBytes"));
            const auto& fetch = steps[1]["Details"];
            UNIT_ASSERT_VALUES_EQUAL(fetch["TotalReadBytes"].GetUIntegerSafe(), 12);
            UNIT_ASSERT_VALUES_EQUAL(fetch["ReadBytesPerColumn"][0]["Column"].GetStringSafe(), "key");
            UNIT_ASSERT_VALUES_EQUAL(fetch["ReadBytesPerColumn"][1]["ReadBytes"]["Sum"].GetUIntegerSafe(), 0);
            const auto& assemble = scan["Metasteps"][1]["Steps"][1]["Details"];
            UNIT_ASSERT_VALUES_EQUAL(assemble["TotalInputBytes"].GetUIntegerSafe(), 12);
            UNIT_ASSERT_VALUES_EQUAL(assemble["TotalOutputBytes"].GetUIntegerSafe(), 25);
            const auto& columns = assemble["Columns"].GetArraySafe();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 4);
            UNIT_ASSERT_VALUES_EQUAL(columns[0]["Codec"].GetStringSafe(), "LZ4");
            UNIT_ASSERT_VALUES_EQUAL(columns[1]["Encoding"].GetStringSafe(), "DICTIONARY");
            UNIT_ASSERT(!columns[2].Has("OutputBytes"));
            UNIT_ASSERT_VALUES_EQUAL(columns[3]["Column"].GetStringSafe(), "");
            UNIT_ASSERT_VALUES_EQUAL(columns[3]["Codec"].GetStringSafe(), "NONE");
            UNIT_ASSERT_VALUES_EQUAL(columns[3]["Encoding"].GetStringSafe(), "NONE");
            UNIT_ASSERT(!columns[3].Has("ColumnId"));
        }

        Y_UNIT_TEST(PartialDetails) {
            const auto scan = Render(R"(
                Metasteps { Kind: SHARDING_FILTER Calls: 1
                    Steps { Name: "SHARDING" Calls: 1 ShardingFilter { ColumnIds: [2, 1] } }
                }
                Metasteps { Kind: DELETION_FILTER Calls: 1
                    Steps { Name: "ASSEMBLER::SPEC_DELETION" Calls: 1 Assemble { Columns { ColumnId: 1 InputBytes { Count: 1 } } } }
                    Steps { Name: "DELETION" Calls: 1 DeletionFilter { Skipped: 1 } }
                }
                Metasteps { Kind: DUPLICATE_FILTER Calls: 1
                    Steps { Name: "DUPLICATE" Calls: 1 DuplicateFilter { InputRows { Count: 1 Sum: 5 } } }
                }
            )");
            const auto& metas = scan["Metasteps"];
            UNIT_ASSERT_VALUES_EQUAL(metas[0]["Steps"][0]["Details"]["Columns"][0].GetStringSafe(), "key");
            const auto& assemble = metas[1]["Steps"][0]["Details"];
            UNIT_ASSERT_VALUES_EQUAL(assemble["TotalInputBytes"].GetUIntegerSafe(), 0);
            UNIT_ASSERT(!assemble.Has("TotalOutputBytes"));
            UNIT_ASSERT_VALUES_EQUAL(metas[1]["Steps"][1]["Details"]["Skipped"].GetUIntegerSafe(), 1);
            const auto& duplicate = metas[2]["Steps"][0]["Details"];
            UNIT_ASSERT(duplicate.Has("InputRows"));
            UNIT_ASSERT(!duplicate.Has("OutputRows"));
            UNIT_ASSERT(!duplicate.Has("Columns"));
        }
    } // Y_UNIT_TEST_SUITE(KqpCsScanPlan)
} // namespace NKikimr::NKqp
