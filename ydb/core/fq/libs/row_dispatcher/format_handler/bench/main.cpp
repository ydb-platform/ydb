#include <ydb/core/fq/libs/row_dispatcher/format_handler/parsers/json_parser.h>
#include <ydb/core/fq/libs/row_dispatcher/format_handler/ut/common/ut_common.h>

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>

#include <util/datetime/base.h>
#include <util/stream/output.h>
#include <util/string/cast.h>

using namespace NFq::NRowDispatcher;

namespace {
class TEnvironment: public NTests::TBaseFixture {
public:
    const NKikimr::NMiniKQL::IFunctionRegistry* Registry() const {
        return FunctionRegistry;
    }

    void Quiet() {
        Runtime.SetLogPriority(NKikimrServices::FQ_ROW_DISPATCHER, NActors::NLog::PRI_ERROR);
    }
};

class TConsumer: public IParsedDataConsumer {
public:
    TVector<TSchemaColumn> Columns;
    ITopicParser* Parser = nullptr;
    ui64 Rows = 0;

    const TVector<TSchemaColumn>& GetColumns() const override {
        return Columns;
    }

    void OnParsingError(TStatus status) override {
        ythrow yexception() << status.GetErrorMessage();
    }

    void OnParsedData(ui64 rows) override {
        for (size_t i = 0; i < Columns.size(); ++i) {
            const auto column = Parser->GetParsedColumn(i);
            Y_ENSURE(column.IsSuccess(), column.GetErrorMessage());
        }
        Rows += rows;
    }
};
}   // namespace

// Usage: json-projection-bench legacy|common|shared unique|json|narrow|mixed|dict N overlap iterations width [depth=2] [list=8]
// overlap is the number of common primitive fields, independent of N distinct narrow projections.
int main(int argc, char** argv) {
    Y_ENSURE(argc >= 7, "mode scenario N overlap iterations width [depth] [list]");
    const bool shared = TStringBuf(argv[1]) != "legacy";
    const TString scenario(argv[2]);
    const size_t count = FromString<size_t>(argv[3]);
    const size_t overlap = FromString<size_t>(argv[4]);
    const size_t iterations = FromString<size_t>(argv[5]);
    const size_t width = FromString<size_t>(argv[6]);
    const size_t depth = argc > 7 ? FromString<size_t>(argv[7]) : 2;
    const size_t length = argc > 8 ? FromString<size_t>(argv[8]) : 8;
    Y_ENSURE(TStringBuf(argv[1]) == "legacy" || TStringBuf(argv[1]) == "common" || TStringBuf(argv[1]) == "shared", "Unknown mode");
    Y_ENSURE(
        scenario == "unique" || scenario == "json" || scenario == "narrow" || scenario == "mixed" || scenario == "dict", "Unknown scenario");
    Y_ENSURE(count && width && iterations && count <= width, "Positive sizes and N <= width are required");
    Y_ENSURE((scenario != "unique" && scenario != "json") || count == 1, "Unique/Json scenarios require one typed schema");
    NUnitTest::TTestContext context;
    TEnvironment environment;
    environment.SetUp(context);
    environment.Quiet();
    auto consumer = MakeIntrusive<TConsumer>();
    const auto wrap = [&](TString schema) {
        for (size_t d = 0; d < depth; ++d) {
            schema = TStringBuilder() << "[StructType; [[items; [ListType; " << schema << "]]]]";
        }
        return schema;
    };
    for (size_t i = 0; i < count; ++i) {
        TStringBuilder schema;
        schema << "[StructType; [[f" << i % width << "; [DataType; Int64]]";
        if (scenario == "json") {
            for (size_t j = 1; j < width; ++j) {
                schema << "; [f" << j << "; [DataType; Int64]]";
            }
        }
        for (size_t j = 0; j < overlap; ++j) {
            schema << "; [s" << j << "; [DataType; String]]";
        }
        schema << "]]";
        consumer->Columns.push_back({ "v", wrap(schema) });
    }
    if (scenario == "json") {
        consumer->Columns.push_back({ "v", "[OptionalType; [DataType; Json]]" });
    }
    TStringBuilder leaf;
    leaf << '{';
    for (size_t i = 0; i < width; ++i) {
        if (i) {
            leaf << ',';
        }
        leaf << "\"f" << i << "\":" << i;
    }
    for (size_t i = 0; i < overlap; ++i) {
        leaf << ",\"s" << i << R"(":"long escaped \"shared string\" for allocation costs")";
    }
    leaf << '}';
    TString payload(leaf);
    for (size_t d = 0; d < depth; ++d) {
        TStringBuilder outer;
        outer << R"({"items":[)";
        for (size_t i = 0; i < length; ++i) {
            if (i) {
                outer << ',';
            }
            outer << payload;
        }
        outer << "]}";
        payload = outer;
    }
    if (scenario == "mixed") {
        consumer->Columns = { { "v", "[TupleType; [[DataType; Int64]; [DataType; Int64]]]" }, { "v", "[ListType; [DataType; Int64]]" } };
        payload = "[1,2,3,4,5,6,7,8]";
    }
    if (scenario == "dict") {
        Y_ENSURE(overlap == 0, "Dict benchmark requires integer-only values");
        consumer->Columns = { { "v", "[StructType; [[f0; [DataType; Int64]]]]" }, { "v", "[DictType; [DataType; String]; [DataType; Int64]]" } };
        payload = leaf;
    }
    const TString input = TStringBuilder() << R"({"v":)" << payload << '}';
    const std::vector<NFq::TMessageStreamRecord> records{ NTests::TBaseFixture::GetRecord(0, input) };
    auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(1_GB, 1_GB);
    TCountersDesc counters;
    TJsonParserConfig config{ .FunctionRegistry = environment.Registry(), .BatchSize = 1_MB, .LatencyLimit = TDuration::Zero(),
        .UseSharedProjections = shared,
        .UseMixedProjections = TStringBuf(argv[1]) != "common",
        .MemoryQuotaManager = manager };
    const auto compileStart = TInstant::Now();
    auto parserStatus = CreateJsonParser(consumer, config, counters);
    Y_ENSURE(parserStatus.IsSuccess(), parserStatus.GetErrorMessage());
    auto parser = parserStatus.DetachResult();
    const auto compileUs = (TInstant::Now() - compileStart).MicroSeconds();
    consumer->Parser = parser.Get();
    for (size_t i = 0; i < 10; ++i) {
        parser->ParseRecords(records);
    }
    const auto start = TInstant::Now();
    for (size_t i = 0; i < iterations; ++i) {
        parser->ParseRecords(records);
    }
    const auto elapsed = TInstant::Now() - start;
    Cout << "mode=" << argv[1] << " scenario=" << scenario << " schemas=" << count << " bytes=" << input.size()
         << " ns_per_row=" << elapsed.NanoSeconds() / iterations << " compile_us=" << compileUs << " quota=" << manager->GetCurrentQuota()
         << " rows=" << consumer->Rows << Endl;
    parser.Reset();
    Y_ENSURE(manager->GetCurrentQuota() == 0);
    environment.TearDown(context);
}
