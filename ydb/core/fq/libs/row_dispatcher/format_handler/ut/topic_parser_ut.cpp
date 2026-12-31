#include <ydb/core/fq/libs/row_dispatcher/format_handler/format_handler.h>
#include <ydb/core/fq/libs/row_dispatcher/format_handler/parsers/json_parser.h>
#include <ydb/core/fq/libs/row_dispatcher/format_handler/parsers/raw_parser.h>
#include <ydb/core/fq/libs/row_dispatcher/format_handler/ut/common/ut_common.h>

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>

#include <yql/essentials/minikql/computation/mkql_computation_node_pack.h>
#include <yql/essentials/minikql/mkql_string_util.h>

#include <atomic>
#include <thread>

namespace NFq::NRowDispatcher::NTests {

namespace {

class TCountingQuotaManager: public NYql::NDq::TGuaranteeQuotaManager {
public:
    using TGuaranteeQuotaManager::TGuaranteeQuotaManager;

    bool AllocateQuota(ui64 size, bool isOptional) override {
        ++Requests;
        const bool result = TGuaranteeQuotaManager::AllocateQuota(size, isOptional);
        PeakQuota = std::max(PeakQuota, GetCurrentQuota());
        return result;
    }

    ui64 Requests = 0;
    ui64 PeakQuota = 0;
};

class TBaseParserFixture: public TBaseFixture {
public:
    static constexpr ui64 FIRST_OFFSET = 42;

    using TBase = TBaseFixture;
    using TCallback = std::function<void(ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result)>;

    class TParsedDataConsumer: public IParsedDataConsumer {
    public:
        using TPtr = TIntrusivePtr<TParsedDataConsumer>;

    public:
        TParsedDataConsumer(const TBaseParserFixture& self, const TVector<TSchemaColumn>& columns, TCallback callback, bool checkOffsets = true)
            : Self(self)
            , Columns(columns)
            , Callback(callback)
            , CheckOffsets(checkOffsets)
        {
        }

        void ExpectColumnError(ui64 columnId, TStatusCode statusCode, const TString& message) {
            UNIT_ASSERT_C(ExpectedErrors.insert({ columnId, { statusCode, message } }).second, "Cannot add existing column error");
        }

        void ExpectCommonError(TStatusCode statusCode, const TString& message) {
            UNIT_ASSERT_C(!ExpectedCommonError, "Cannot add existing common error");
            ExpectedCommonError = { statusCode, message };
        }

    public:
        const TVector<TSchemaColumn>& GetColumns() const override {
            return Columns;
        }

        void OnParsingError(TStatus status) override {
            NumberBatches++;
            CurrentOffset++;
            if (ExpectedCommonError) {
                CheckError(status, ExpectedCommonError->first, ExpectedCommonError->second);
                ExpectedCommonError = std::nullopt;
            } else {
                CheckSuccess(status);
            }
        }

        void OnParsedData(ui64 numberRows) override {
            NumberBatches++;
            UNIT_ASSERT_C(!ExpectedCommonError, "Expected common error: " << ExpectedCommonError->second);

            const auto& offsets = Self.Parser->GetOffsets();
            UNIT_ASSERT_VALUES_EQUAL_C(offsets.size(), numberRows, "Unexpected offsets size");
            if (CheckOffsets) {
                for (const ui64 offset : offsets) {
                    UNIT_ASSERT_VALUES_EQUAL_C(offset, CurrentOffset, "Unexpected offset");
                    CurrentOffset++;
                }
            }

            TVector<std::span<NYql::NUdf::TUnboxedValue>> result(Columns.size());
            for (ui64 i = 0; i < Columns.size(); ++i) {
                if (const auto it = ExpectedErrors.find(i); it != ExpectedErrors.end()) {
                    CheckError(Self.Parser->GetParsedColumn(i), it->second.first, it->second.second);
                    ExpectedErrors.erase(i);
                } else {
                    result[i] = CheckSuccess(Self.Parser->GetParsedColumn(i));
                }
            }
            Callback(numberRows, std::move(result));
        }

    public:
        ui64 CurrentOffset = FIRST_OFFSET;
        ui64 NumberBatches = 0;

    private:
        const TBaseParserFixture& Self;
        const TVector<TSchemaColumn> Columns;
        const TCallback Callback;
        const bool CheckOffsets;

        std::optional<std::pair<TStatusCode, TString>> ExpectedCommonError;
        std::unordered_map<ui64, std::pair<TStatusCode, TString>> ExpectedErrors;
    };

public:
    void TearDown(NUnitTest::TTestContext& ctx) override {
        if (ParserHandler) {
            UNIT_ASSERT_VALUES_EQUAL_C(ExpectedBatches, ParserHandler->NumberBatches, "Unexpected number of batches");
        }
        Parser.Reset();
        ParserHandler.Reset();

        TBase::TearDown(ctx);
    }

public:
    TStatus MakeParser(TVector<TSchemaColumn> columns, TCallback callback, bool checkOffsets = true) {
        ParserHandler = MakeIntrusive<TParsedDataConsumer>(*this, columns, callback, checkOffsets);

        auto parserStatus = CreateParser();
        if (parserStatus.IsFail()) {
            return parserStatus;
        }

        Parser = parserStatus.DetachResult();
        return TStatus::Success();
    }

    TStatus MakeParser(TVector<TString> columnNames, TString columnType, TCallback callback, bool checkOffsets = true) {
        TVector<TSchemaColumn> columns;
        for (const auto& columnName : columnNames) {
            columns.push_back({ .Name = columnName, .TypeYson = columnType });
        }
        return MakeParser(columns, callback, checkOffsets);
    }

    TStatus MakeParser(TVector<TString> columnNames, TString columnType) {
        return MakeParser(columnNames, columnType, [](ui64, TVector<std::span<NYql::NUdf::TUnboxedValue>>) {
        });
    }

    TStatus MakeParser(TVector<TSchemaColumn> columns) {
        return MakeParser(columns, [](ui64, TVector<std::span<NYql::NUdf::TUnboxedValue>>) {
        });
    }

    void PushToParser(ui64 offset, const TString& data) {
        ExpectedBatches++;
        Parser->ParseRecords({ GetRecord(offset, data) });
    }

    void CheckColumnError(const TString& data, ui64 columnId, TStatusCode statusCode, const TString& message) {
        ExpectedBatches++;
        ParserHandler->ExpectColumnError(columnId, statusCode, message);
        Parser->ParseRecords({ GetRecord(ParserHandler->CurrentOffset, data) });
    }

    void CheckBatchError(const TString& data, TStatusCode statusCode, const TString& message) {
        ExpectedBatches++;
        ParserHandler->ExpectCommonError(statusCode, message);
        Parser->ParseRecords({ GetRecord(ParserHandler->CurrentOffset, data) });
    }

protected:
    virtual TValueStatus<ITopicParser::TPtr> CreateParser() = 0;

public:
    TParsedDataConsumer::TPtr ParserHandler;
    ITopicParser::TPtr Parser;
    ui64 ExpectedBatches = 0;
};

template <bool SkipErrors = false>
class TJsonParserBaseFixture: public TBaseParserFixture {
    using TBase = TBaseParserFixture;

public:
    TJsonParserBaseFixture()
        : TBase()
        , Config({ .FunctionRegistry = FunctionRegistry, .BatchSize = 1_MB, .LatencyLimit = TDuration::Zero(), .BufferCellCount = 1000,
              .SkipErrors = SkipErrors })
    {
    }

protected:
    TValueStatus<ITopicParser::TPtr> CreateParser() override {
        return CreateJsonParser(ParserHandler, Config, Counters);
    }

public:
    // Compare packed values and full diagnostics, rather than reproducing the
    // optimized decoder's implementation in expected-value builders.
    void CompareProjectionModes(const TVector<TSchemaColumn>& columns, const TVector<TString>& inputs, bool noReplay) {
        class TConsumer: public IParsedDataConsumer {
        public:
            TVector<TSchemaColumn> Columns;
            std::function<void()> Data;
            std::function<void(TStatus)> Error;

            const TVector<TSchemaColumn>& GetColumns() const override {
                return Columns;
            }

            void OnParsedData(ui64) override {
                Data();
            }

            void OnParsingError(TStatus status) override {
                Error(std::move(status));
            }
        };

        TVector<TString> snapshots[3];
        for (size_t mode = 0; mode < 3; ++mode) {
            Config.UseSharedProjections = mode != 0;
            Config.UseMixedProjections = mode == 2;
            TCountersDesc counters;
            auto consumer = MakeIntrusive<TConsumer>();
            consumer->Columns = columns;
            auto parser = CheckSuccess(CreateJsonParser(consumer, Config, counters));
            consumer->Error = [&](TStatus status) {
                UNIT_ASSERT_C(!noReplay, status.GetErrorMessage());
                snapshots[mode].push_back(
                    TStringBuilder() << "error:" << static_cast<ui32>(status.GetStatus()) << ':' << status.GetErrorMessage());
            };
            consumer->Data = [&] {
                TStringBuilder offsets;
                offsets << "offsets:";
                for (auto offset : parser->GetOffsets()) {
                    offsets << offset << ',';
                }
                snapshots[mode].push_back(offsets);
                for (size_t id = 0; id < columns.size(); ++id) {
                    auto values = parser->GetParsedColumn(id);
                    if (values.IsFail()) {
                        UNIT_ASSERT_C(!noReplay, values.GetErrorMessage());
                        snapshots[mode].push_back(TStringBuilder() << "column:" << id << ':' << static_cast<ui32>(values.GetStatus()) << ':'
                                                                   << values.GetErrorMessage());
                    } else {
                        const auto type = CheckSuccess(ParseTypeYson(columns[id].TypeYson));
                        with_lock(Alloc) {
                            NKikimr::NMiniKQL::TValuePackerGeneric<false> packer(true, type);
                            for (const auto& value : values.DetachResult()) {
                                snapshots[mode].push_back(TString(packer.Pack(value)));
                            }
                        }
                    }
                }
            };
            std::vector<TMessageStreamRecord> records;
            for (size_t i = 0; i < inputs.size(); ++i) {
                records.push_back(GetRecord(FIRST_OFFSET + i, inputs[i]));
            }
            parser->ParseRecords(records);
            if (mode == 2 && noReplay) {
                const auto memory = counters.ReadGroupSubgroup->GetSubgroup("component", "MemoryQuota");
                UNIT_ASSERT_VALUES_EQUAL(memory->GetCounter("JsonReplayParserMemory")->Val(), 0);
            }
            const auto errors = counters.ReadGroupSubgroup->GetCounter("JsonParsingErrors", true)->Val();
            snapshots[mode].push_back(ToString(errors));
            parser.Reset();
        }
        for (size_t mode = 1; mode < 3; ++mode) {
            UNIT_ASSERT_VALUES_EQUAL(snapshots[0].size(), snapshots[mode].size());
            for (size_t i = 0; i < snapshots[0].size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(snapshots[0][i], snapshots[mode][i], "mode " << mode << ", snapshot " << i);
            }
        }
    }

    void CheckStringMessages(const std::vector<TMessageStreamRecord>& records, const TVector<TString>& values, const TVector<ui64>& offsets) {
        // MakeParser replaces the consumer, whose batch counter starts at zero.
        ExpectedBatches = 1;
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]", [&](ui64 numberRows, auto result) {
            UNIT_ASSERT_VALUES_EQUAL(numberRows, values.size());
            UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);
            const auto actualOffsets = Parser->GetOffsets();
            UNIT_ASSERT_VALUES_EQUAL(actualOffsets.size(), offsets.size());
            for (size_t i = 0; i < numberRows; ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(TString(result[0][i].AsStringRef()), values[i], i);
                UNIT_ASSERT_VALUES_EQUAL_C(actualOffsets[i], offsets[i], i);
            }
        }, false));
        Parser->ParseRecords(records);
        UNIT_ASSERT_VALUES_EQUAL(ParserHandler->NumberBatches, ExpectedBatches);
    }

public:
    TJsonParserConfig Config;
    TCountersDesc Counters;
};

using TJsonParserFixture = TJsonParserBaseFixture<false>;
using TJsonParserFixtureSkipErrors = TJsonParserBaseFixture<true>;

// Exercise parser output through the format handler with topic-session offset semantics.
class TJsonParserDeliveryFixture: public TBaseFixture {
public:
    class TClient: public IClientDataConsumer {
    public:
        struct TNotification {
            ui64 Offset;
            ui64 Rows;
            ui64 DataSize;
            TMaybe<TInstant> Watermark;
        };

        TClient(TString filterExpr = {}, TString watermarkExpr = {})
            : FilterExpr(std::move(filterExpr))
            , WatermarkExpr(std::move(watermarkExpr))
        {
        }

        bool IsStarted() const override {
            return Started.load();
        }

        const TVector<TSchemaColumn>& GetColumns() const override {
            return Columns;
        }

        const TString& GetWatermarkExpr() const override {
            return WatermarkExpr;
        }

        const TString& GetFilterExpr() const override {
            return FilterExpr;
        }

        TPurecalcCompileSettings GetPurecalcSettings() const override {
            return { .EnabledLLVM = false };
        }

        NActors::TActorId GetClientId() const override {
            return NActors::TActorId(1, 0, 0, 0);
        }

        std::optional<ui64> GetNextMessageOffset() const override {
            return NextOffset;
        }

        void OnClientError(TStatus status) override {
            CheckSuccess(status);
        }

        void StartClientSession() override {
            Started.store(true);
        }

        void AddDataToClient(ui64 offset, ui64 rows, ui64 dataSize, TMaybe<TInstant> watermark) override {
            UNIT_ASSERT_C(offset >= NextOffset, "Unexpected historical offset");
            NextOffset = offset + 1;
            Rows += rows;
            DataSize += dataSize;
            Notifications.push_back({ offset, rows, dataSize, watermark });
        }

        void UpdateClientOffset(ui64 offset) override {
            NextOffset = std::max(NextOffset, offset + 1);
        }

        ui64 NextOffset = 42;
        ui64 Rows = 0;
        ui64 DataSize = 0;
        TVector<TNotification> Notifications;

    private:
        std::atomic<bool> Started = false;
        const TString FilterExpr;
        const TString WatermarkExpr;
        const TVector<TSchemaColumn> Columns = { { "col", "[DataType; String]" } };
    };

    void SetUp(NUnitTest::TTestContext& ctx) override {
        TBaseFixture::SetUp(ctx);
        CompileService = Runtime.Register(CreatePurecalcCompileServiceMock(Runtime.AllocateEdgeActor()));
        MakeClient();
    }

    void MakeClient(TString filterExpr = {}, TString watermarkExpr = {}) {
        Handler.Reset();
        Handler = CreateTestFormatHandler({
                                              .FunctionRegistry = FunctionRegistry,
                                              .JsonParserConfig = { .FunctionRegistry = FunctionRegistry, .LatencyLimit = TDuration::Zero() },
                                              .FiltersConfig = { .CompileServiceId = CompileService },
                                          },
            { .ParsingFormat = "json_each_row" });
        Client = MakeIntrusive<TClient>(std::move(filterExpr), std::move(watermarkExpr));
        CheckSuccess(Handler->AddClient(Client));
        WaitFor(WAIT_TIMEOUT, "client filter compilation", [&] {
            return Client->IsStarted();
        });
    }

    void TearDown(NUnitTest::TTestContext& ctx) override {
        Handler.Reset();
        Client.Reset();
        TBaseFixture::TearDown(ctx);
    }

    ITopicFormatHandler::TPtr Handler;
    TIntrusivePtr<TClient> Client;
    NActors::TActorId CompileService;
};

class TRawParserFixture: public TBaseParserFixture {
public:
    NYql::NDq::IMemoryQuotaManager::TPtr MemoryQuotaManager;

protected:
    TValueStatus<ITopicParser::TPtr> CreateParser() override {
        return CreateRawParser(ParserHandler, FunctionRegistry, {}, MemoryQuotaManager);
    }
};

}   // anonymous namespace

Y_UNIT_TEST_SUITE(TestJsonParser) {
    Y_UNIT_TEST_F(ColumnFailureViewsAndQuotaRecovery, TJsonParserFixture) {
        class TConsumer: public IParsedDataConsumer {
        public:
            TVector<TSchemaColumn> Columns = { { "v", "[DataType; Int32]" }, { "v", "[DataType; Int64]" }, { "r", "[DataType; String]" },
                { "o", "[OptionalType; [DataType; String]]" } };
            std::function<void()> Data;
            std::function<void(TStatus)> Error;

            bool SupportsColumnErrors() const override {
                return true;
            }

            const TVector<TSchemaColumn>& GetColumns() const override {
                return Columns;
            }

            void OnParsedData(ui64) override {
                Data();
            }

            void OnParsingError(TStatus status) override {
                Error(std::move(status));
            }
        };

        for (bool skip : { false, true }) {
            auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(32_MB, 32_MB);
            Config.MemoryQuotaManager = manager;
            Config.SkipErrors = skip;
            TCountersDesc counters;
            auto consumer = MakeIntrusive<TConsumer>();
            auto parser = CheckSuccess(CreateJsonParser(consumer, Config, counters));
            bool badBatch = true;
            bool expectOverload = false;
            size_t callbacks = 0;
            consumer->Error = [&](TStatus status) {
                UNIT_ASSERT(expectOverload);
                CheckError(status, EStatusId::OVERLOADED, "Row dispatcher memory limit exceeded");
                ++callbacks;
            };
            consumer->Data = [&] {
                ++callbacks;
                auto narrow = CheckSuccess(parser->GetParsedColumnView(0));
                auto wide = CheckSuccess(parser->GetParsedColumnView(1));
                auto required = CheckSuccess(parser->GetParsedColumnView(2));
                auto optional = CheckSuccess(parser->GetParsedColumnView(3));
                UNIT_ASSERT(wide.Failures.empty());
                UNIT_ASSERT(optional.Failures.empty());
                for (const auto& value : optional.Values) {
                    UNIT_ASSERT(!value);
                }
                if (badBatch) {
                    UNIT_ASSERT_VALUES_EQUAL(narrow.Values.size(), 3);
                    UNIT_ASSERT_VALUES_EQUAL(narrow.Failures.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(narrow.Failures[0].Row, 0);
                    UNIT_ASSERT_VALUES_EQUAL(bool(narrow.Failures[0].Status), !skip);
                    if (!skip) {
                        UNIT_ASSERT(narrow.Failures[0].Status->GetErrorMessage().Contains("offset 42"));
                    }
                    UNIT_ASSERT(!narrow.Values[0]);
                    UNIT_ASSERT_VALUES_EQUAL(narrow.Values[1].Get<i32>(), 2);
                    UNIT_ASSERT_VALUES_EQUAL(wide.Values[0].Get<i64>(), 2147483648LL);
                    UNIT_ASSERT_VALUES_EQUAL(required.Failures.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(required.Failures[0].Row, 1);
                    UNIT_ASSERT_VALUES_EQUAL(bool(required.Failures[0].Status), !skip);
                    if (!skip) {
                        UNIT_ASSERT(required.Failures[0].Status->GetErrorMessage().Contains("offset 43"));
                    }
                    UNIT_ASSERT(!required.Values[1]);
                    UNIT_ASSERT_VALUES_EQUAL(parser->GetOffsets()[2], 44);
                    if (!skip) {
                        UNIT_ASSERT(parser->GetParsedColumn(0).IsFail());
                    }
                } else {
                    UNIT_ASSERT(narrow.Failures.empty());
                    UNIT_ASSERT(required.Failures.empty());
                    UNIT_ASSERT_VALUES_EQUAL(narrow.Values.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(narrow.Values[0].Get<i32>(), 4);
                }
            };
            const std::vector<TMessageStreamRecord> bad{ GetRecord(42, R"({"v":2147483648,"r":"ok"})"), GetRecord(43, R"({"v":2})"),
                GetRecord(44, R"({"v":3,"r":"ok"})") };
            parser->ParseRecords(bad);
            badBatch = false;
            parser->ParseRecords({ GetRecord(45, R"({"v":4,"r":"ok"})") });
            {
                TMemoryQuota competing(manager);
                competing.Reserve(32_MB - manager->GetCurrentQuota());
                expectOverload = !skip;
                badBatch = true;
                parser->ParseRecords(bad);
                expectOverload = false;
            }
            badBatch = true;
            parser->ParseRecords(bad);
            UNIT_ASSERT_VALUES_EQUAL(callbacks, 4);
            UNIT_ASSERT_VALUES_EQUAL(
                counters.ReadGroupSubgroup->GetSubgroup("component", "MemoryQuota")->GetCounter("JsonColumnFailureMemory")->Val(), 0);
            parser.Reset();
            UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
        }
    }

    Y_UNIT_TEST_F(SharedProjectionJsonPairs, TJsonParserFixture) {
        for (const auto& type :
            TVector<TString>{ "[OptionalType; [StructType; [[a; [DataType; String]]; [b; [OptionalType; [DataType; Int64]]]]]]",
                "[OptionalType; [ListType; [DataType; String]]]",
                "[OptionalType; [TupleType; [[DataType; String]; [OptionalType; [DataType; Int64]]]]]",
                "[OptionalType; [DictType; [DataType; String]; [DataType; String]]]", "[OptionalType; [DataType; String]]" }) {
            TVector<TString> inputs;
            if (type.Contains("StructType")) {
                inputs = { R"({"v":{"a":"long escaped \"text\"","extra":[1,2]},"tail":7})" };
            } else if (type.Contains("TupleType")) {
                inputs = { R"({"v":["long escaped \"text\"",8,{"ignored":true}],"tail":7})" };
            } else if (type.Contains("ListType")) {
                inputs = { R"({"v":["long escaped \"text\"","second"],"tail":7})" };
            } else if (type.Contains("DictType")) {
                inputs = { R"({"v":{"a":"long escaped \"text\"","b":"second"},"tail":7})" };
            } else {
                inputs = { R"({"v":"long escaped \"text\"","tail":7})" };
            }
            if (type.Contains("ListType")) {
                inputs.push_back(R"({"v":[],"tail":7})");
            }
            if (type.Contains("DictType")) {
                inputs.push_back(R"({"v":{},"tail":7})");
            }
            inputs.push_back(R"({"v":null,"tail":8})");
            inputs.push_back(R"({"tail":9})");
            for (bool reverse : { false, true }) {
                TVector<TSchemaColumn> columns{ { "v", type }, { "v", "[OptionalType; [DataType; Json]]" }, { "tail", "[DataType; Int64]" } };
                if (reverse) {
                    std::swap(columns[0], columns[1]);
                }
                CompareProjectionModes(columns, inputs, true);
            }
        }
    }

    Y_UNIT_TEST_F(SharedProjectionNarrowSchemas, TJsonParserFixture) {
        TVector<TSchemaColumn> columns;
        for (size_t i = 0; i < 32; ++i) {
            columns.push_back({ "v", TStringBuilder() << "[StructType; [[items; [ListType; [StructType; [[common; [DataType; String]]; [f" << i
                                                      << "; [OptionalType; [DataType; Int64]]]]]]]]]" });
        }
        columns.push_back({ "v", "[DataType; Json]" });
        columns.push_back({ "tail", "[DataType; Int64]" });
        TStringBuilder item;
        item << R"({"common":"long escaped \"shared\" text")";
        for (size_t i = 0; i < 32; ++i) {
            item << ",\"f" << i << "\":" << i;
        }
        item << '}';
        const TString input = TStringBuilder() << R"({"v":{"items":[)" << item << ',' << item << R"(],"ignored":{"deep":[1,2,3]}},"tail":9})";
        CompareProjectionModes(columns, { input, input }, true);
    }

    Y_UNIT_TEST_F(SharedProjectionMixedContainers, TJsonParserFixture) {
        CompareProjectionModes({ { "o", "[StructType; [[a; [DataType; Int64]]]]" }, { "o", "[DictType; [DataType; String]; [DataType; Int64]]" },
                                   { "a", "[TupleType; [[DataType; Int64]; [OptionalType; [DataType; Int64]]]]" },
                                   { "a", "[ListType; [DataType; Int64]]" }, { "a", "[DataType; Json]" }, { "tail", "[DataType; Int64]" } },
            { R"({"o":{"a":1,"b":2,"a":3},"a":[4,5,6],"tail":7})", R"({"o":{"a":3},"a":[4],"tail":7})" }, true);
    }

    Y_UNIT_TEST_F(SharedProjectionNestedNullAndDuplicates, TJsonParserFixture) {
        const TString base = "[StructType; [[j; [OptionalType; [DataType; Json]]]; [s; [DataType; String]]]]";
        const TString wide =
            "[StructType; [[j; [OptionalType; [DataType; Json]]]; [s; [DataType; String]]; [x; [OptionalType; [DataType; Int64]]]]]";
        CompareProjectionModes({ { "v", base }, { "v", wide }, { "v", "[DataType; Json]" } },
            { R"({"v":{"j":null,"s":"long escaped \"string\"","s":"replacement"},"v":{"ignored":true}})",
                R"({"v":{"j":{"a":[1,2]},"s":"long escaped \"string\""}})" }, true);
    }

    Y_UNIT_TEST_F(SharedProjectionLegacyFallback, TJsonParserFixture) {
        CompareProjectionModes({ { "v", "[StructType; [[a; [DataType; Int32]]; [j; [DataType; Json]]]]" },
                                   { "v", "[StructType; [[a; [DataType; Int64]]; [b; [DataType; String]]]]" }, { "v", "[DataType; Json]" },
                                   { "tail", "[DataType; Int64]" } },
            { R"({"v":{"a":1,"j":{},"b":"ok"},"tail":1})", R"({"v":{"a":2147483648,"j":null,"b":"ok"},"tail":2})",
                R"({"v":{"a":"bad","b":"ok"},"tail":3})", R"({"v":{"a":1,"j":{},"b":"ok"},"tail":4})" }, false);
        CompareProjectionModes({ { "v", "[ListType; [DataType; Int64]]" }, { "v", "[DataType; Json]" } },
            { R"({"v":[1,2]})", R"({"v":[1,})", R"({"v":[3,4]})" }, false);
        CompareProjectionModes({ { "v", "[StructType; [[a; [DataType; Int64]]]]" }, { "v", "[DataType; Json]" } },
            { R"({"v":{"a":1,"ignored":truue}})", R"({"v":{"a":2}})" }, false);
    }

    Y_UNIT_TEST_F(SharedProjectionValidatesParsedValues, TJsonParserFixture) {
        const TVector<TSchemaColumn> columns{ { "v", "[StructType; [[a; [StructType; [[x; [DataType; Int32]]]]]]]" },
            { "v", "[StructType; [[b; [DataType; Int32]]]]" } };
        // Duplicate-key selection is unspecified, but an attempted conversion
        // must not hide its error behind a previously populated value slot.
        const TString overflow = R"({"v":{"a":{"x":1,"x":2147483648},"b":2}})";
        CompareProjectionModes(columns, { overflow }, false);
        CheckSuccess(MakeParser(columns));
        CheckColumnError(overflow, 0, EStatusId::BAD_REQUEST, "Number is out of range");

        // Each case gets a fresh parser: a prior column error must not mask
        // validation of the next selected scalar.
        for (const auto& [slot, token] : TVector<std::pair<TString, TString>>{
                 { "Int32", "2147483648" }, { "Int32", "01" }, { "Double", "1e9999" }, { "Bool", "truue" }, { "String", R"("\q")" } }) {
            const TString narrow = TStringBuilder() << "[StructType; [[a; [DataType; " << slot << "]]]]";
            const TString wide = TStringBuilder() << "[StructType; [[a; [DataType; " << slot << "]]; [b; [OptionalType; [DataType; Int32]]]]]";
            const TString input = TStringBuilder() << R"({"v":{"a":)" << token << ",\"b\":2}}";
            // Same primitive through shared traversal, and through an unshared
            // typed subtree. Skipped values deliberately retain legacy behavior.
            CompareProjectionModes({ { "v", narrow }, { "v", wide } }, { input }, false);
            CompareProjectionModes({ { "v", narrow }, { "v", "[StructType; [[b; [DataType; Int32]]]]" } }, { input }, false);
        }
    }

    Y_UNIT_TEST_F(SharedProjectionLegacyFallbackSkipErrors, TJsonParserFixtureSkipErrors) {
        CompareProjectionModes({ { "v", "[StructType; [[a; [DataType; Int32]]]]" }, { "v", "[StructType; [[b; [DataType; String]]]]" },
                                   { "v", "[DataType; Json]" } },
            { R"({"v":{"a":1,"b":"ok"}})", R"({"v":{"a":2147483648,"b":"ok"}})", R"({"v":{"b":"missing"}})", R"({"v":{"a":2,"b":"ok"}})" },
            false);
    }

    Y_UNIT_TEST_F(AlternativeValuesReplay, TJsonParserFixture) {
        const TString tupleType = "[OptionalType; [TupleType; [[DataType; String]; [OptionalType; [DataType; Int32]]]]]";
        CheckSuccess(MakeParser({ { "val", tupleType }, { "val", "[OptionalType; [DataType; Json]]" }, { "tail", "[DataType; Int64]" } },
            [&](ui64 numberRows, auto result) {
                UNIT_ASSERT_VALUES_EQUAL(numberRows, 3);
                const auto tuple = result[0][0];
                UNIT_ASSERT(tuple);
                const auto text = tuple.GetElement(0);
                UNIT_ASSERT_VALUES_EQUAL(TString(text.AsStringRef()), "long escaped \"string\" that survives replay");
                UNIT_ASSERT_VALUES_EQUAL(tuple.GetElement(1).template Get<i32>(), 7);
                UNIT_ASSERT_VALUES_EQUAL(TString(result[1][0].AsStringRef()), R"(["long escaped \"string\" that survives replay",7])");
                UNIT_ASSERT(!result[0][1]);
                UNIT_ASSERT_VALUES_EQUAL(TString(result[1][1].AsStringRef()), "null");
                UNIT_ASSERT(!result[0][2]);
                UNIT_ASSERT(!result[1][2]);
                for (size_t i = 0; i < numberRows; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(result[2][i].template Get<i64>(), 9 + i);
                    UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[i], FIRST_OFFSET + i);
                }
            }));
        ExpectedBatches = 1;
        Parser->ParseRecords({
            GetRecord(FIRST_OFFSET, R"({"v\u0061l":["long escaped \"string\" that survives replay",7],"val":["ignored",8],"tail":9})"),
            GetRecord(FIRST_OFFSET + 1, R"({"val":null,"tail":10})"), GetRecord(FIRST_OFFSET + 2, R"({"tail":11})"),
        });
    }

    Y_UNIT_TEST_F(AlternativeScalarValuesReplay, TJsonParserFixture) {
        CheckSuccess(MakeParser({ { "n", "[DataType; Int32]" }, { "n", "[DataType; Int64]" }, { "n", "[DataType; Json]" },
                                    { "b", "[DataType; Bool]" }, { "b", "[DataType; Json]" }, { "s", "[DataType; String]" },
                                    { "s", "[DataType; Json]" }, { "tail", "[DataType; Int64]" } }, [](ui64 numberRows, auto result) {
            UNIT_ASSERT_VALUES_EQUAL(numberRows, 1);
            UNIT_ASSERT_VALUES_EQUAL(result[0][0].template Get<i32>(), 123);
            UNIT_ASSERT_VALUES_EQUAL(result[1][0].template Get<i64>(), 123);
            UNIT_ASSERT_VALUES_EQUAL(TString(result[2][0].AsStringRef()), "123");
            UNIT_ASSERT(result[3][0].template Get<bool>());
            UNIT_ASSERT_VALUES_EQUAL(TString(result[4][0].AsStringRef()), "true");
            UNIT_ASSERT_VALUES_EQUAL(TString(result[5][0].AsStringRef()), "long escaped \"string\" that survives replay");
            UNIT_ASSERT_VALUES_EQUAL(TString(result[6][0].AsStringRef()), R"("long escaped \"string\" that survives replay")");
            UNIT_ASSERT_VALUES_EQUAL(result[7][0].template Get<i64>(), 99);
        }));
        PushToParser(FIRST_OFFSET, R"({"n":123,"b":true,"s":"long escaped \"string\" that survives replay","tail":99})");
    }

    Y_UNIT_TEST_F(AlternativeDuplicateDoesNotGrowReplay, TJsonParserFixture) {
        Config.UseSharedProjections = false;
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(16_MB, 16_MB);
        Config.MemoryQuotaManager = manager;
        CheckSuccess(MakeParser({ { "a", "[OptionalType; [DataType; String]]" }, { "a", "[DataType; Json]" }, { "tail", "[DataType; Int64]" } },
            [](ui64 rows, auto result) {
                UNIT_ASSERT_VALUES_EQUAL(rows, 1);
                UNIT_ASSERT(!result[0][0]);
                UNIT_ASSERT_VALUES_EQUAL(TString(result[1][0].AsStringRef()), "null");
                UNIT_ASSERT_VALUES_EQUAL(result[2][0].template Get<i64>(), 7);
            }));
        const auto replayMemory = Counters.ReadGroupSubgroup->GetSubgroup("component", "MemoryQuota")->GetCounter("JsonReplayParserMemory");
        PushToParser(FIRST_OFFSET, R"({"a":null,"tail":7})");
        const auto reserved = replayMemory->Val();
        UNIT_ASSERT_GT(reserved, 0);
        const TString duplicate(256_KB, 'x');
        PushToParser(FIRST_OFFSET + 1, TStringBuilder() << R"({"a":null,"a":")" << duplicate << R"(","tail":7})");
        UNIT_ASSERT_VALUES_EQUAL(replayMemory->Val(), reserved);
    }

    Y_UNIT_TEST_F(SharedProjectionWidePlanFallback, TJsonParserFixture) {
        auto fallbacks = Counters.ReadGroupSubgroup->GetCounter("JsonProjectionPlanBudgetFallbacks", true);
        for (bool object : { false, true }) {
            TStringBuilder type;
            type << (object ? "[StructType; [" : "[TupleType; [");
            for (size_t i = 0; i < 1024; ++i) {
                if (object) {
                    type << "[f" << i << ';';
                }
                type << "[OptionalType; [DataType; Int32]]";
                if (object) {
                    type << ']';
                }
                type << ';';
            }
            type << "]]";
            ExpectedBatches = 0;
            const auto before = fallbacks->Val();
            CheckSuccess(MakeParser({ { "v", type }, { "v", object ? "[DictType; [DataType; String]; [DataType; Int32]]"
                                                                   : "[ListType; [DataType; Int32]]" } }, [](ui64 rows, auto) {
                UNIT_ASSERT_VALUES_EQUAL(rows, 1);
            }));
            UNIT_ASSERT_VALUES_EQUAL(fallbacks->Val(), before + 1);
            PushToParser(FIRST_OFFSET, object ? R"({"v":{}})" : R"({"v":[]})");
            Parser.Reset();
        }
    }

    Y_UNIT_TEST_F(SharedProjectionBoundsMixedPlanExpansion, TJsonParserFixture) {
        auto manager = std::make_shared<TCountingQuotaManager>(32_MB, 32_MB);
        Config.MemoryQuotaManager = manager;
        for (bool object : { false, true }) {
            TString type = object ? "[StructType; [" : "[TupleType; [";
            for (size_t i = 0; i < 8; ++i) {
                if (i) {
                    type += ';';
                }
                if (object) {
                    type += TStringBuilder() << "[f" << i << ';';
                }
                type += "[OptionalType; [DataType; Json]]";
                if (object) {
                    type += ']';
                }
            }
            type += "]]";
            TVector<TSchemaColumn> columns;
            for (size_t depth = 0; depth <= 6; ++depth) {
                columns.push_back({ "v", type });
                type = object ? TString(TStringBuilder() << "[DictType; [DataType; String]; " << type << ']')
                              : TString(TStringBuilder() << "[ListType; " << type << ']');
            }
            TString value = object ? "{}" : "[]";
            const TString empty = TStringBuilder() << R"({"v":)" << value << '}';
            for (size_t depth = 0; depth < 6; ++depth) {
                value = object ? TString(TStringBuilder() << R"({"f0":)" << value << '}') : TString(TStringBuilder() << '[' << value << ']');
            }
            const TString nested = TStringBuilder() << R"({"v":)" << value << '}';
            CompareProjectionModes(columns, { empty, nested }, false);
            UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
            UNIT_ASSERT_LE(manager->PeakQuota, 16_MB);
        }
    }

    Y_UNIT_TEST_F(SharedProjectionSharesReplayAcrossFields, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(16_MB, 16_MB);
        Config.MemoryQuotaManager = manager;
        TVector<TSchemaColumn> columns;
        TStringBuilder input;
        input << '{';
        for (size_t i = 0; i < 128; ++i) {
            const TString name = TStringBuilder() << 'f' << i;
            columns.push_back({ name, "[DataType; Int32]" });
            columns.push_back({ name, "[DataType; Int64]" });
            if (i) {
                input << ',';
            }
            input << '"' << name << "\":1";
        }
        input << '}';
        CheckSuccess(MakeParser(columns, [](ui64 rows, auto result) {
            UNIT_ASSERT_VALUES_EQUAL(rows, 1);
            for (size_t i = 0; i < result.size(); i += 2) {
                UNIT_ASSERT_VALUES_EQUAL(result[i][0].template Get<i32>(), 1);
                UNIT_ASSERT_VALUES_EQUAL(result[i + 1][0].template Get<i64>(), 1);
            }
        }));
        PushToParser(FIRST_OFFSET, input);
        const auto memory = Counters.ReadGroupSubgroup->GetSubgroup("component", "MemoryQuota");
        UNIT_ASSERT_VALUES_EQUAL(memory->GetCounter("JsonReplayParserMemory")->Val(), 1_MB);
        const auto retained = manager->GetCurrentQuota();
        PushToParser(FIRST_OFFSET + 1, input);
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), retained);
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(SharedProjectionQuotaFailureRecovery, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(128_MB, 128_MB);
        Config.MemoryQuotaManager = manager;
        bool large = false;
        CheckSuccess(MakeParser({ { "v", "[ListType; [StructType; [[s; [DataType; String]]]]]" },
                                    { "v", "[ListType; [StructType; [[s; [DataType; String]]; [x; [OptionalType; [DataType; Int64]]]]]]" } },
            [&](ui64 rows, auto result) {
                UNIT_ASSERT_VALUES_EQUAL(rows, 1);
                UNIT_ASSERT_VALUES_EQUAL(result[0][0].GetListLength(), large ? 10000 : 0);
                UNIT_ASSERT_VALUES_EQUAL(result[1][0].GetListLength(), large ? 10000 : 0);
            }));
        TStringBuilder input;
        input << R"({"v":[)";
        const TString text(128, 'x');
        for (size_t i = 0; i < 10000; ++i) {
            if (i) {
                input << ',';
            }
            input << R"({"s":")" << text << R"("})";
        }
        input << "]}";
        // Warm input and simdjson capacities without allocating projected lists.
        PushToParser(FIRST_OFFSET, TStringBuilder() << R"({"v":[],"padding":")" << TString(input.size(), 'x') << R"("})");
        {
            TMemoryQuota competing(manager);
            competing.Reserve(128_MB - manager->GetCurrentQuota());
            ParserHandler->ExpectCommonError(EStatusId::OVERLOADED, "Row dispatcher memory limit exceeded");
            PushToParser(FIRST_OFFSET + 1, input);
        }
        large = true;
        PushToParser(FIRST_OFFSET + 2, input);
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(SharedProjectionMemoryLifetime, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(8_MB, 8_MB);
        Config.MemoryQuotaManager = manager;
        const TString value(32_KB, 'x');
        CheckSuccess(MakeParser({ { "a", "[DataType; String]" }, { "a", "[DataType; Json]" } }, [&](ui64 numberRows, auto result) {
            UNIT_ASSERT_VALUES_EQUAL(numberRows, 1);
            UNIT_ASSERT_VALUES_EQUAL(TString(result[0][0].AsStringRef()), value);
            UNIT_ASSERT_VALUES_EQUAL(TString(result[1][0].AsStringRef()), TStringBuilder() << '\"' << value << '\"');
        }));
        const auto initialQuota = manager->GetCurrentQuota();
        const TString input = TStringBuilder() << R"({"a":")" << value << R"("})";
        PushToParser(FIRST_OFFSET, input);
        const auto replayQuota = manager->GetCurrentQuota();
        UNIT_ASSERT_GT(replayQuota, initialQuota);
        PushToParser(FIRST_OFFSET + 1, input);
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), replayQuota);
        const auto replayMemory = Counters.ReadGroupSubgroup->GetSubgroup("component", "MemoryQuota")->GetCounter("JsonProjectionPlanMemory");
        UNIT_ASSERT_GT(replayMemory->Val(), 0);
        CheckSuccess(Parser->ChangeConsumer(
            MakeIntrusive<TParsedDataConsumer>(*this, TVector<TSchemaColumn>{ { "a", "[DataType; String]" } }, [](auto, auto) {
            })));
        UNIT_ASSERT_VALUES_EQUAL(replayMemory->Val(), 0);
        UNIT_ASSERT_LT(manager->GetCurrentQuota(), replayQuota);
        CheckSuccess(Parser->ChangeConsumer(ParserHandler));
        UNIT_ASSERT_GT(replayMemory->Val(), 0);
        PushToParser(FIRST_OFFSET + 2, input);
        UNIT_ASSERT_GT(replayMemory->Val(), 0);
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(AlternativeValuesReplayMemory, TJsonParserFixture) {
        Config.UseSharedProjections = false;
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(8_MB, 8_MB);
        Config.MemoryQuotaManager = manager;
        const TString value(32_KB, 'x');
        CheckSuccess(MakeParser({ { "a", "[DataType; String]" }, { "a", "[DataType; Json]" } }, [&](ui64 numberRows, auto result) {
            UNIT_ASSERT_VALUES_EQUAL(numberRows, 1);
            UNIT_ASSERT_VALUES_EQUAL(TString(result[0][0].AsStringRef()), value);
            UNIT_ASSERT_VALUES_EQUAL(TString(result[1][0].AsStringRef()), TStringBuilder() << '\"' << value << '\"');
        }));
        const auto initialQuota = manager->GetCurrentQuota();
        const TString input = TStringBuilder() << R"({"a":")" << value << R"("})";
        PushToParser(FIRST_OFFSET, input);
        const auto replayQuota = manager->GetCurrentQuota();
        UNIT_ASSERT_GT(replayQuota, initialQuota);
        PushToParser(FIRST_OFFSET + 1, input);
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), replayQuota);
        const auto replayMemory = Counters.ReadGroupSubgroup->GetSubgroup("component", "MemoryQuota")->GetCounter("JsonReplayParserMemory");
        UNIT_ASSERT_GT(replayMemory->Val(), 0);
        CheckSuccess(Parser->ChangeConsumer(
            MakeIntrusive<TParsedDataConsumer>(*this, TVector<TSchemaColumn>{ { "a", "[DataType; String]" } }, [](auto, auto) {
            })));
        UNIT_ASSERT_VALUES_EQUAL(replayMemory->Val(), 0);
        UNIT_ASSERT_LT(manager->GetCurrentQuota(), replayQuota);
        CheckSuccess(Parser->ChangeConsumer(ParserHandler));
        UNIT_ASSERT_VALUES_EQUAL(replayMemory->Val(), 0);
        PushToParser(FIRST_OFFSET + 2, input);
        UNIT_ASSERT_GT(replayMemory->Val(), 0);
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(MemoryQuotaForBuffers, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(8_MB, 8_MB);
        Config.MemoryQuotaManager = manager;
        CheckSuccess(MakeParser({ "a1" }, "[DataType; String]", [](auto, auto) {
        }));
        UNIT_ASSERT_GT(manager->GetCurrentQuota(), Config.BatchSize);
        {
            TMemoryQuota competingBuffer(manager);
            competingBuffer.Resize(8_MB - manager->GetCurrentQuota());
            ParserHandler->ExpectCommonError(EStatusId::OVERLOADED, "Row dispatcher memory limit exceeded");
            PushToParser(FIRST_OFFSET, R"({"a1":"hello"})");
        }
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(MemoryQuotaRejectsParserCreation, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(1_MB, 1_MB);
        Config.MemoryQuotaManager = manager;
        with_lock(Alloc) {
            UNIT_ASSERT_EXCEPTION(MakeParser({ "a1" }, "[DataType; String]", [](auto, auto) {
            }), NKikimr::TMemoryLimitExceededException);
            UNIT_ASSERT_VALUES_EQUAL(NKikimr::NMiniKQL::TlsAllocState, &Alloc.Ref());
        }
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(MemoryQuotaReusesColumnBuffers, TJsonParserFixture) {
        auto manager = std::make_shared<TCountingQuotaManager>(8_MB, 8_MB);
        Config.MemoryQuotaManager = manager;
        CheckSuccess(MakeParser({ "a", "b" }, "[DataType; Bool]"));
        const auto retainedQuota = manager->GetCurrentQuota();

        for (size_t i = 0; i < 3; ++i) {
            manager->PeakQuota = retainedQuota;
            CheckSuccess(Parser->ChangeConsumer(ParserHandler));
            UNIT_ASSERT_VALUES_EQUAL(manager->PeakQuota, retainedQuota);
            UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), retainedQuota);
        }

        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(MemoryQuotaRejectsInputBufferGrowth, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(4_MB, 4_MB);
        Config.MemoryQuotaManager = manager;
        Config.BatchSize = 4_KB;
        CheckSuccess(MakeParser({ "a" }, "[DataType; Bool]"));
        with_lock(Alloc) {
            UNIT_ASSERT_EXCEPTION(Parser->ParseRecords({ GetRecord(FIRST_OFFSET, TString(8_MB, ' ')) }), NKikimr::TMemoryLimitExceededException);
            UNIT_ASSERT_VALUES_EQUAL(NKikimr::NMiniKQL::TlsAllocState, &Alloc.Ref());
        }
        PushToParser(FIRST_OFFSET, R"({"a":true})");
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(MemoryQuotaRejectsColumnIndexGrowth, TJsonParserFixture) {
        constexpr ui64 limit = 4_MB;
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(limit, limit);
        Config.MemoryQuotaManager = manager;
        Config.BatchSize = 4_KB;
        CheckSuccess(MakeParser({ "a" }, "[DataType; Bool]"));
        // Exceed the retained 1 MiB index reservation before growing column buffers.
        TVector<TSchemaColumn> columns;
        for (size_t i = 0; i < 20000; ++i) {
            columns.push_back({ ToString(i), "[DataType; Bool]" });
        }
        auto consumer = MakeIntrusive<TParsedDataConsumer>(*this, columns, [](auto, auto) {
        });
        {
            TMemoryQuota competingBuffer(manager);
            competingBuffer.Resize(limit - manager->GetCurrentQuota());
            with_lock(Alloc) {
                UNIT_ASSERT_EXCEPTION_SATISFIES(Parser->ChangeConsumer(consumer), NKikimr::TMemoryLimitExceededException, [](const auto& error) {
                    UNIT_ASSERT_STRING_CONTAINS(GetMemoryLimitExceededMessage(error), "bytes for ColumnIndexMemory");
                    return true;
                });
                Parser.Reset();
                UNIT_ASSERT_VALUES_EQUAL(NKikimr::NMiniKQL::TlsAllocState, &Alloc.Ref());
            }
            UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), competingBuffer.GetSize());
        }
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(MemoryQuotaPreservesBufferedMessagesAfterRejectedGrowth, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(4_MB, 4_MB);
        Config.MemoryQuotaManager = manager;
        Config.BatchSize = 4_KB;
        Config.LatencyLimit = TDuration::Hours(1);
        CheckSuccess(MakeParser({ "a" }, "[DataType; Bool]", [](ui64 numberRows, auto result) {
            UNIT_ASSERT_VALUES_EQUAL(numberRows, 2);
            UNIT_ASSERT(result[0][0].template Get<bool>());
            UNIT_ASSERT(!result[0][1].template Get<bool>());
        }));

        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"a":true})") });
        UNIT_ASSERT_EXCEPTION(Parser->ParseRecords({ GetRecord(FIRST_OFFSET + 1, TString(8_MB, ' ')) }), NKikimr::TMemoryLimitExceededException);
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET + 1, R"({"a":false})") });
        UNIT_ASSERT_VALUES_EQUAL(ParserHandler->NumberBatches, 0);
        ExpectedBatches = 1;
        Parser->Refresh(true);
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(AllocatorRestoredBetweenBatches, TJsonParserFixture) {
        Config.BufferCellCount = 2;
        CheckSuccess(MakeParser({ "a" }, "[DataType; Bool]", [this](ui64, auto) {
            UNIT_ASSERT_VALUES_EQUAL(NKikimr::NMiniKQL::TlsAllocState, &Alloc.Ref());
            with_lock(Alloc) {
                NYql::NUdf::TUnboxedValue value = NKikimr::NMiniKQL::MakeStringNotFilled(1_KB);
                UNIT_ASSERT_VALUES_EQUAL(value.AsStringRef().Size(), 1_KB);
            }
        }));

        TVector<TMessageStreamRecord> records;
        for (size_t i = 0; i < 5; ++i) {
            records.push_back(GetRecord(FIRST_OFFSET + i, R"({"a":true})"));
        }
        ExpectedBatches = 3;
        with_lock(Alloc) {
            Parser->ParseRecords(records);
            UNIT_ASSERT_VALUES_EQUAL(NKikimr::NMiniKQL::TlsAllocState, &Alloc.Ref());
        }
    }

    Y_UNIT_TEST_F(MemoryQuotaReleasedOnAnotherThread, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(64_MB, 64_MB);
        Config.MemoryQuotaManager = manager;
        Config.BatchSize = 4_KB;
        Config.LatencyLimit = TDuration::Hours(1);
        Counters.MkqlCountersName = "ParserBuffers";
        NKikimr::TAlignedPagePoolCounters poolCounters(Counters.CountersRoot, Counters.MkqlCountersName);

        TVector<TString> names;
        for (size_t i = 0; i < 128; ++i) {
            names.push_back(TString(64, 'a') + ToString(i));
        }
        CheckSuccess(MakeParser(names, "[OptionalType; [StructType; [[value; [DataType; String]]]]]"));

        with_lock(Alloc) {
            // Grow and parse once, then leave data buffered for destruction.
            PushToParser(FIRST_OFFSET, TString(128_KB, ' ') + "{}");
            Parser->ParseRecords({ GetRecord(FIRST_OFFSET + 1, "{}") });
            UNIT_ASSERT_VALUES_EQUAL(NKikimr::NMiniKQL::TlsAllocState, &Alloc.Ref());
        }

        bool allocatorRestored = false;
        bool foreignMemoryUnchanged = false;
        std::thread destroyParser([parser = std::move(Parser), &allocatorRestored, &foreignMemoryUnchanged]() mutable {
            NKikimr::NMiniKQL::TScopedAlloc otherAlloc(__LOCATION__, NKikimr::TAlignedPagePoolCounters(), true);
            NYql::NUdf::TUnboxedValue value = NKikimr::NMiniKQL::MakeStringNotFilled(1_KB);
            const auto allocated = otherAlloc.GetAllocated();
            parser.Reset();
            allocatorRestored = NKikimr::NMiniKQL::TlsAllocState == &otherAlloc.Ref();
            foreignMemoryUnchanged = otherAlloc.GetAllocated() == allocated;
        });
        destroyParser.join();

        UNIT_ASSERT(allocatorRestored);
        UNIT_ASSERT(foreignMemoryUnchanged);
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
        UNIT_ASSERT_VALUES_EQUAL(poolCounters.TotalBytesAllocatedCntr->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(poolCounters.LostPagesBytesFreeCntr->Val(), 0);
    }

    Y_UNIT_TEST_F(MemoryQuotaForWideColumnNames, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(64_MB, 64_MB);
        Config.MemoryQuotaManager = manager;
        Config.BatchSize = 1_KB;

        TVector<TString> names;
        for (size_t i = 0; i < 1000; ++i) {
            names.push_back(ToString(i));
        }
        CheckSuccess(MakeParser(names, "[DataType; Bool]"));
        const auto shortNamesQuota = manager->GetCurrentQuota();
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);

        for (auto& name : names) {
            name += TString(1_KB, 'a');
        }
        CheckSuccess(MakeParser(names, "[DataType; Bool]"));
        UNIT_ASSERT_GE(manager->GetCurrentQuota(), shortNamesQuota + names.size() * 1_KB);
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(MemoryQuotaRejectsColumnStrings, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(2_MB, 2_MB);
        Config.MemoryQuotaManager = manager;
        Config.BatchSize = 1_KB;
        Config.BufferCellCount = 1;

        UNIT_ASSERT_EXCEPTION(MakeParser({ TString(2_MB, 'a') }, "[DataType; Bool]"), NKikimr::TMemoryLimitExceededException);
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
        UNIT_ASSERT_EXCEPTION(MakeParser({ "a" }, TString(2_MB, ' ') + "[DataType; Bool]"), NKikimr::TMemoryLimitExceededException);
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(MemoryQuotaReleasesNestedColumnMetadata, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(64_MB, 64_MB);
        Config.MemoryQuotaManager = manager;
        Config.BatchSize = 1_KB;
        Config.BufferCellCount = 1;
        Counters.MkqlCountersName = "ColumnMetadata";
        NKikimr::TAlignedPagePoolCounters poolCounters(Counters.CountersRoot, Counters.MkqlCountersName);

        constexpr size_t membersCount = 128;
        TStringBuilder type;
        type << "[StructType; [";
        for (size_t i = 0; i < membersCount; ++i) {
            type << "[f" << i << "; [StructType; [[value; [DataType; Bool]]]]];";
        }
        type << "]]";
        CheckSuccess(MakeParser({ "a" }, type));
        const auto nestedQuota = manager->GetCurrentQuota();
        auto nestedConsumer = ParserHandler;

        ParserHandler = MakeIntrusive<TParsedDataConsumer>(*this, TVector<TSchemaColumn>{ { "a", "[DataType; Bool]" } }, [](auto, auto) {
        });
        CheckSuccess(Parser->ChangeConsumer(ParserHandler));
        // MiniKQL retains its reserved pages for reuse until the parser is destroyed.
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), nestedQuota);

        for (size_t i = 0; i < 3; ++i) {
            CheckSuccess(Parser->ChangeConsumer(nestedConsumer));
            CheckSuccess(Parser->ChangeConsumer(ParserHandler));
        }
        CheckSuccess(Parser->ChangeConsumer(nestedConsumer));
        CheckSuccess(Parser->ChangeConsumer(
            MakeIntrusive<TParsedDataConsumer>(*this, TVector<TSchemaColumn>{ { "a", type }, { "b", type } }, [](auto, auto) {
            })));
        CheckSuccess(Parser->ChangeConsumer(ParserHandler));
        PushToParser(FIRST_OFFSET, R"({"a":true})");
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
        UNIT_ASSERT_VALUES_EQUAL(poolCounters.TotalBytesAllocatedCntr->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(poolCounters.LostPagesBytesFreeCntr->Val(), 0);
    }

    Y_UNIT_TEST_F(MemoryQuotaRejectsNestedColumnMetadata, TJsonParserFixture) {
        Config.BatchSize = 1_KB;
        Config.BufferCellCount = 1;
        TStringBuilder type;
        type << "[StructType; [";
        for (size_t i = 0; i < 1000; ++i) {
            type << "[f" << i << "; [DataType; Bool]];";
        }
        type << "]]";

        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(64_MB, 64_MB);
        Config.MemoryQuotaManager = manager;
        CheckSuccess(MakeParser({ "a" }, type));
        const auto requiredQuota = manager->GetCurrentQuota();
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);

        manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(requiredQuota - 1, requiredQuota - 1);
        Config.MemoryQuotaManager = manager;
        UNIT_ASSERT_EXCEPTION(MakeParser({ "a" }, type), NKikimr::TMemoryLimitExceededException);
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(ColumnErrorsWithExhaustedMemoryQuota, TJsonParserFixture) {
        constexpr ui64 limit = 64_MB;
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(limit, limit);
        Config.MemoryQuotaManager = manager;
        Config.BatchSize = 4_KB;
        Config.BufferCellCount = 1;

        CheckSuccess(MakeParser({ "a" }, "[DataType; Bool]"));
        // Warm the input and simdjson buffers before exhausting the quota.
        PushToParser(FIRST_OFFSET, TString(1_KB, ' ') + R"({"a":true})");
        {
            TMemoryQuota competingBuffer(manager);
            competingBuffer.Resize(limit - manager->GetCurrentQuota());
            const TString badMessage = TStringBuilder() << R"({"a":")" << TString(1_KB, 'x') << R"("})";
            CheckColumnError(badMessage, 0, EStatusId::BAD_REQUEST, "Failed to parse data type Bool from json string");
            CheckColumnError("{}", 0, EStatusId::PRECONDITION_FAILED, "missing values in non optional column");
            PushToParser(ParserHandler->CurrentOffset, R"({"a":true})");
        }
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(MemoryQuotaGrowthAfterSchemaChange, TJsonParserFixture) {
        constexpr size_t rows = 1000;
        auto manager = std::make_shared<TCountingQuotaManager>(64_MB, 64_MB);
        Config.MemoryQuotaManager = manager;
        Config.BufferCellCount = rows;
        CheckSuccess(MakeParser({ "a", "b" }, "[DataType; Bool]"));

        // Removing a column doubles the row limit beyond the buffers reserved
        // at construction. Growing them must not request quota for every row.
        ParserHandler =
            MakeIntrusive<TParsedDataConsumer>(*this, TVector<TSchemaColumn>{ { "a", "[DataType; Bool]" } }, [=](ui64 numberRows, auto result) {
                UNIT_ASSERT_VALUES_EQUAL(numberRows, rows);
                UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);
                for (const auto& value : result[0]) {
                    UNIT_ASSERT(value.template Get<bool>());
                }
            });
        CheckSuccess(Parser->ChangeConsumer(ParserHandler));

        TVector<TMessageStreamRecord> records;
        records.reserve(rows);
        for (size_t i = 0; i < rows; ++i) {
            records.push_back(GetRecord(FIRST_OFFSET + i, R"({"a":true})"));
        }
        manager->Requests = 0;
        ExpectedBatches = 1;
        Parser->ParseRecords(records);
        UNIT_ASSERT_LT(manager->Requests, 32);

        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(Simple1, TJsonParserFixture) {
        CheckSuccess(MakeParser({ { "a1", "[DataType; String]" }, { "a2", "[OptionalType; [DataType; Uint64]]" } },
            [](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
                UNIT_ASSERT_VALUES_EQUAL(2, result.size());
                UNIT_ASSERT_VALUES_EQUAL("hello1", TString(result[0][0].AsStringRef()));
                UNIT_ASSERT_VALUES_EQUAL(101, result[1][0].GetOptionalValue().Get<ui64>());
            }));
        PushToParser(FIRST_OFFSET, R"({"a1": "hello1", "a2": 101, "event": "event1"})");
    }

    Y_UNIT_TEST_F(Simple2, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "a2", "a1" }, "[DataType; String]", [](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(2, result.size());
            UNIT_ASSERT_VALUES_EQUAL("101", TString(result[0][0].AsStringRef()));
            UNIT_ASSERT_VALUES_EQUAL("hello1", TString(result[1][0].AsStringRef()));
        }));
        PushToParser(FIRST_OFFSET, R"({"a1": "hello1", "a2": "101", "event": "event1"})");
    }

    Y_UNIT_TEST_F(Simple3, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "a1", "a2" }, "[DataType; String]", [](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(2, result.size());
            UNIT_ASSERT_VALUES_EQUAL("101", TString(result[0][0].AsStringRef()));
            UNIT_ASSERT_VALUES_EQUAL("hello1", TString(result[1][0].AsStringRef()));
        }));
        PushToParser(FIRST_OFFSET, R"({"a2": "hello1", "a1": "101", "event": "event1"})");
    }

    Y_UNIT_TEST_F(Simple4, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "a2", "a1" }, "[DataType; String]", [](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(2, result.size());
            UNIT_ASSERT_VALUES_EQUAL("hello1", TString(result[0][0].AsStringRef()));
            UNIT_ASSERT_VALUES_EQUAL("101", TString(result[1][0].AsStringRef()));
        }));
        PushToParser(FIRST_OFFSET, R"({"a2": "hello1", "a1": "101", "event": "event1"})");
    }

    Y_UNIT_TEST_F(LargeStrings, TJsonParserFixture) {
        ExpectedBatches = 1;

        const TString largeString = "abcdefghjkl1234567890+abcdefghjkl1234567890";

        CheckSuccess(MakeParser({ "col" }, "[DataType; String]", [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(2, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(1, result.size());
            UNIT_ASSERT_VALUES_EQUAL(largeString, TString(result[0][0].AsStringRef()));
            UNIT_ASSERT_VALUES_EQUAL(largeString, TString(result[0][1].AsStringRef()));
        }));

        const TString jsonString = TStringBuilder() << "{\"col\": \"" << largeString << "\"}";
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, jsonString), GetRecord(FIRST_OFFSET + 1, jsonString) });
    }

    Y_UNIT_TEST_F(ManyValues, TJsonParserFixture) {
        ExpectedBatches = 1;

        CheckSuccess(
            MakeParser({ "a1", "a2" }, "[DataType; String]", [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(3, numberRows);
                UNIT_ASSERT_VALUES_EQUAL(2, result.size());
                for (size_t i = 0; i < numberRows; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL_C("hello1", TString(result[0][i].AsStringRef()), i);
                    UNIT_ASSERT_VALUES_EQUAL_C("101", TString(result[1][i].AsStringRef()), i);
                }
            }));

        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"a1": "hello1", "a2": "101", "event": "event1"})"),
            GetRecord(FIRST_OFFSET + 1, R"({"a1": "hello1", "a2": "101", "event": "event2"})"),
            GetRecord(FIRST_OFFSET + 2, R"({"a2": "101", "a1": "hello1", "event": "event3"})") });
    }

    Y_UNIT_TEST_F(MultipleJsonObjectsInMessage, TJsonParserFixture) {
        ExpectedBatches = 1;

        CheckSuccess(MakeParser({ "col" }, "[DataType; String]", [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(3, numberRows);
            const auto offsets = Parser->GetOffsets();
            UNIT_ASSERT_VALUES_EQUAL(3, offsets.size());
            UNIT_ASSERT_VALUES_EQUAL(FIRST_OFFSET, offsets[0]);
            UNIT_ASSERT_VALUES_EQUAL(FIRST_OFFSET, offsets[1]);
            UNIT_ASSERT_VALUES_EQUAL(FIRST_OFFSET + 1, offsets[2]);
            UNIT_ASSERT_VALUES_EQUAL(1, result.size());
            UNIT_ASSERT_VALUES_EQUAL("first", TString(result[0][0].AsStringRef()));
            UNIT_ASSERT_VALUES_EQUAL("second", TString(result[0][1].AsStringRef()));
            UNIT_ASSERT_VALUES_EQUAL("third", TString(result[0][2].AsStringRef()));
        }, false));

        Parser->ParseRecords(
            { GetRecord(FIRST_OFFSET, R"({"col": "first"} {"col": "second"})"), GetRecord(FIRST_OFFSET + 1, R"({"col": "third"})") });
    }

    Y_UNIT_TEST_F(MultipleJsonObjectsSeparators, TJsonParserFixture) {
        for (const TString separator : { "", " ", "\n", "\r\n\t " }) {
            CheckStringMessages({ GetRecord(FIRST_OFFSET, TStringBuilder() << R"({"col":"first"})" << separator << R"({"col":"second"})"),
                                    GetRecord(FIRST_OFFSET + 1, R"({"col":"third"})") },
                { "first", "second", "third" }, { FIRST_OFFSET, FIRST_OFFSET, FIRST_OFFSET + 1 });
        }
    }

    Y_UNIT_TEST_F(MultipleJsonObjectsInEachMessage, TJsonParserFixture) {
        CheckStringMessages(
            { GetRecord(FIRST_OFFSET, R"({"col":"first"}{"col":"second"})"), GetRecord(FIRST_OFFSET + 1, R"({"col":"third"}{"col":"fourth"})") },
            { "first", "second", "third", "fourth" }, { FIRST_OFFSET, FIRST_OFFSET, FIRST_OFFSET + 1, FIRST_OFFSET + 1 });
    }

    Y_UNIT_TEST_F(MultipleJsonObjectsMultilineAndEscapes, TJsonParserFixture) {
        CheckStringMessages({ GetRecord(FIRST_OFFSET, R"(
            {
                "col": "first\n{\"nested\":1}",
                "unknown": {"list": [1, {"col": "ignored"}]}
            }
            {"col":"second"}
        )") },
            { "first\n{\"nested\":1}", "second" }, { FIRST_OFFSET, FIRST_OFFSET });
    }

    Y_UNIT_TEST_F(MultipleJsonObjectsGrowColumnBuffers, TJsonParserFixture) {
        Config.BufferCellCount = 1;
        CheckSuccess(MakeParser(
            { { "col", "[DataType; String]" }, { "optional", "[OptionalType; [DataType; String]]" } }, [&](ui64 numberRows, auto result) {
                UNIT_ASSERT_VALUES_EQUAL(numberRows, 2001);
                const auto offsets = Parser->GetOffsets();
                for (size_t i = 0; i < numberRows; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(offsets[i], FIRST_OFFSET);
                    UNIT_ASSERT_VALUES_EQUAL(TString(result[0][i].AsStringRef()), ToString(i));
                    if (i % 2) {
                        UNIT_ASSERT(!result[1][i]);
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(TString(result[1][i].AsStringRef()), "present");
                    }
                }
            }, false));
        TStringBuilder data;
        for (size_t i = 0; i < 2001; ++i) {
            data << "{\"col\":\"" << i << "\"";
            if (!(i % 2)) {
                data << R"(,"optional":"present")";
            }
            data << "}";
        }
        PushToParser(FIRST_OFFSET, data);
    }

    // Same names, payloads, String column and offsets as ClickHouse's test_parse_format.py.
    // SkipErrors recovery is RD-specific; ClickHouse has its own expected results.
    Y_UNIT_TEST_F(BatchOffsetsWithWhitespaceAndEmptyArrays, TJsonParserFixture) {
        CheckStringMessages({
                                GetRecord(FIRST_OFFSET, " \r\n"
                                                        R"({"col":"first"}{"col":"second"})"
                                                        " \t"),
                                GetRecord(FIRST_OFFSET + 2, " [ \t ] "),
                                GetRecord(FIRST_OFFSET + 5, R"([{"col":"third"},{"col":"fourth"}])"),
                                GetRecord(FIRST_OFFSET + 6, "[]"),
                                GetRecord(FIRST_OFFSET + 9, " \n"
                                                            R"({"col":"fifth"})"
                                                            " "),
                            },
            { "first", "second", "third", "fourth", "fifth" },
            { FIRST_OFFSET, FIRST_OFFSET, FIRST_OFFSET + 5, FIRST_OFFSET + 5, FIRST_OFFSET + 9 });
    }

    Y_UNIT_TEST_F(BatchFallbackClearsParsedStrings, TJsonParserFixtureSkipErrors) {
        const TString first(128, 'a');
        const TString second(128, 'b');
        const TString third(128, 'c');
        CheckStringMessages({
                                GetRecord(FIRST_OFFSET, TStringBuilder() << R"({"col":")" << first << R"("})"),
                                GetRecord(FIRST_OFFSET + 1, TStringBuilder() << R"({"col":")" << second << R"("}{)"),
                                GetRecord(FIRST_OFFSET + 2, TStringBuilder() << R"({"col":")" << third << R"("})"),
                            },
            { first, second, third }, { FIRST_OFFSET, FIRST_OFFSET + 1, FIRST_OFFSET + 2 });
    }

    Y_UNIT_TEST_F(BatchFallbackAfterSkippedColumnAndArrayError, TJsonParserFixtureSkipErrors) {
        CheckStringMessages(
            {
                GetRecord(FIRST_OFFSET, R"({"col":"first"})"), GetRecord(FIRST_OFFSET + 1, R"({"col":123})"),
                GetRecord(FIRST_OFFSET + 2, R"([{"col":"second"},null,{"col":"ignored"}])"), GetRecord(FIRST_OFFSET + 3, R"({"col":"third"})"),
            },
            { "first", "second", "third" }, { FIRST_OFFSET, FIRST_OFFSET + 2, FIRST_OFFSET + 3 });
    }

    Y_UNIT_TEST_F(BatchInvalidUtf8KeepsOtherMessageOffsets, TJsonParserFixtureSkipErrors) {
        CheckStringMessages({
                                GetRecord(FIRST_OFFSET, R"({"col":"first"})"),
                                GetRecord(FIRST_OFFSET + 1, TStringBuilder() << R"({"col":")" << char(0xff) << R"("})"),
                                GetRecord(FIRST_OFFSET + 2, R"({"col":"second"})"),
                            },
            { "first", "second" }, { FIRST_OFFSET, FIRST_OFFSET + 2 });
    }

    Y_UNIT_TEST_F(BatchArrayCannotCrossMessageBoundary, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]"));
        ExpectedBatches = 1;
        ParserHandler->ExpectCommonError(
            EStatusId::BAD_REQUEST, TStringBuilder() << "Failed to parse json message for offset " << FIRST_OFFSET + 1);
        Parser->ParseRecords({
            GetRecord(FIRST_OFFSET, R"({"col":"first"})"), GetRecord(FIRST_OFFSET + 1, R"([{"col":"second"},)"),
            GetRecord(FIRST_OFFSET + 2, R"({"col":"third"}])"),
        });
    }

    Y_UNIT_TEST_F(BatchFallbackReportsOriginalMessageOffset, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]"));
        ExpectedBatches = 1;
        ParserHandler->ExpectCommonError(
            EStatusId::BAD_REQUEST, TStringBuilder() << "Failed to parse json message for offset " << FIRST_OFFSET + 1);
        Parser->ParseRecords({
            GetRecord(FIRST_OFFSET, R"({"col":"first"})"), GetRecord(FIRST_OFFSET + 1, R"({"col":"second"}{)"),
            GetRecord(FIRST_OFFSET + 2, R"({"col":"third"})"),
        });
    }

    Y_UNIT_TEST_F(EmptyMessagesProduceNoRows, TJsonParserFixture) {
        CheckStringMessages({ GetRecord(FIRST_OFFSET, ""), GetRecord(FIRST_OFFSET + 1, " "), GetRecord(FIRST_OFFSET + 2, "\n\r\t") }, {}, {});
    }

    Y_UNIT_TEST_F(EmptyMessagesBetweenObjectsKeepOffsets, TJsonParserFixture) {
        CheckStringMessages({ GetRecord(FIRST_OFFSET, R"({"col":"first"}{"col":"second"})"), GetRecord(FIRST_OFFSET + 1, ""),
                                GetRecord(FIRST_OFFSET + 2, R"({"col":"third"})") },
            { "first", "second", "third" }, { FIRST_OFFSET, FIRST_OFFSET, FIRST_OFFSET + 2 });
    }

    Y_UNIT_TEST_F(EmptyBatchThenValidMessage, TJsonParserFixture) {
        ExpectedBatches = 2;
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]", [&](ui64 rows, auto result) {
            if (ParserHandler->NumberBatches == 1) {
                UNIT_ASSERT_VALUES_EQUAL(rows, 0);
                UNIT_ASSERT(Parser->GetOffsets().empty());
                UNIT_ASSERT(result[0].empty());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(rows, 2);
                UNIT_ASSERT_VALUES_EQUAL(TString(result[0][0].AsStringRef()), "first");
                UNIT_ASSERT_VALUES_EQUAL(TString(result[0][1].AsStringRef()), "second");
                UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[0], FIRST_OFFSET + 2);
                UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[1], FIRST_OFFSET + 2);
            }
        }, false));
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, ""), GetRecord(FIRST_OFFSET + 1, " \n") });
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET + 2, R"({"col":"first"}{"col":"second"})") });
    }

    Y_UNIT_TEST_F(SkipEmptyMessagesKeepsOffsets, TJsonParserFixtureSkipErrors) {
        CheckStringMessages(
            { GetRecord(FIRST_OFFSET, ""), GetRecord(FIRST_OFFSET + 1, R"({"col":"first"}{"col":"second"})"), GetRecord(FIRST_OFFSET + 2, " \n"),
                GetRecord(FIRST_OFFSET + 3, R"({"col":"third"})"), GetRecord(FIRST_OFFSET + 4, "") },
            { "first", "second", "third" }, { FIRST_OFFSET + 1, FIRST_OFFSET + 1, FIRST_OFFSET + 3 });
    }

    Y_UNIT_TEST_F(SkipOnlyEmptyMessages, TJsonParserFixtureSkipErrors) {
        CheckStringMessages({ GetRecord(FIRST_OFFSET, ""), GetRecord(FIRST_OFFSET + 1, " \n") }, {}, {});
    }

    Y_UNIT_TEST_F(SkipBadColumnWithinMessage, TJsonParserFixtureSkipErrors) {
        CheckStringMessages({ GetRecord(FIRST_OFFSET, R"({"col":"first"}{"col":123}{"col":"second"}{}{"col":"third"})"),
                                GetRecord(FIRST_OFFSET + 1, R"({"col":"fourth"})") },
            { "first", "second", "third", "fourth" }, { FIRST_OFFSET, FIRST_OFFSET, FIRST_OFFSET, FIRST_OFFSET + 1 });
    }

    Y_UNIT_TEST_F(SkipTruncatedMessageKeepsNextOffset, TJsonParserFixtureSkipErrors) {
        CheckStringMessages(
            { GetRecord(FIRST_OFFSET, R"({"col":"first"}{)"), GetRecord(FIRST_OFFSET + 1, R"({"col":"second"}{"col":"third"})") },
            { "first", "second", "third" }, { FIRST_OFFSET, FIRST_OFFSET + 1, FIRST_OFFSET + 1 });
    }

    Y_UNIT_TEST_F(TruncatedTailIsError, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]"));
        CheckBatchError(R"({"col":"first"}{)", EStatusId::BAD_REQUEST, "json batch truncated bytes");
    }

    Y_UNIT_TEST_F(ColumnErrorDoesNotHideTruncatedTail, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]"));
        CheckBatchError(R"({"col":123}{)", EStatusId::BAD_REQUEST, "json batch truncated bytes");
    }

    Y_UNIT_TEST_F(JsonCannotCrossMessageBoundary, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]"));
        ExpectedBatches = 1;
        ParserHandler->ExpectCommonError(EStatusId::BAD_REQUEST, TStringBuilder() << "Failed to parse json message for offset " << FIRST_OFFSET);
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"col":)"), GetRecord(FIRST_OFFSET + 1, R"("first"})") });
    }

    Y_UNIT_TEST_F(MultipleObjectsDeferredFlush, TJsonParserFixture) {
        Config.LatencyLimit = TDuration::Hours(1);
        ExpectedBatches = 1;
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]", [&](ui64 numberRows, auto result) {
            UNIT_ASSERT_VALUES_EQUAL(numberRows, 3);
            UNIT_ASSERT_VALUES_EQUAL(TString(result[0][0].AsStringRef()), "first");
            UNIT_ASSERT_VALUES_EQUAL(TString(result[0][1].AsStringRef()), "second");
            UNIT_ASSERT_VALUES_EQUAL(TString(result[0][2].AsStringRef()), "third");
            const auto offsets = Parser->GetOffsets();
            UNIT_ASSERT_VALUES_EQUAL(offsets[0], FIRST_OFFSET);
            UNIT_ASSERT_VALUES_EQUAL(offsets[1], FIRST_OFFSET);
            UNIT_ASSERT_VALUES_EQUAL(offsets[2], FIRST_OFFSET + 1);
        }, false));
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"col":"first"}{"col":"second"})") });
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET + 1, R"({"col":"third"})") });
        UNIT_ASSERT_VALUES_EQUAL(ParserHandler->NumberBatches, 0);
        Parser->Refresh(true);
    }

    Y_UNIT_TEST_F(MultipleObjectsWithNonConsecutiveOffsets, TJsonParserFixture) {
        CheckStringMessages(
            { GetRecord(FIRST_OFFSET, R"({"col":"first"}{"col":"second"})"), GetRecord(FIRST_OFFSET + 10, R"({"col":"third"})") },
            { "first", "second", "third" }, { FIRST_OFFSET, FIRST_OFFSET, FIRST_OFFSET + 10 });
    }

    Y_UNIT_TEST_F(MultipleObjectsWithEmptyOptionalFields, TJsonParserFixture) {
        CheckSuccess(MakeParser({ { "col", "[OptionalType; [DataType; String]]" } }, [&](ui64 numberRows, auto result) {
            UNIT_ASSERT_VALUES_EQUAL(numberRows, 3);
            UNIT_ASSERT(!result[0][0]);
            UNIT_ASSERT(!result[0][1]);
            UNIT_ASSERT_VALUES_EQUAL(TString(result[0][2].AsStringRef()), "value");
            for (const auto offset : Parser->GetOffsets()) {
                UNIT_ASSERT_VALUES_EQUAL(offset, FIRST_OFFSET);
            }
        }, false));
        PushToParser(FIRST_OFFSET, R"({}{"col":null}{"col":"value"})");
    }

    Y_UNIT_TEST_F(MultipleObjectsColumnErrorUsesMessageOffset, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]", [&](ui64 numberRows, auto) {
            UNIT_ASSERT_VALUES_EQUAL(numberRows, 2);
            UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[0], FIRST_OFFSET);
            UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[1], FIRST_OFFSET);
        }, false));
        CheckColumnError(R"({"col":"first"}{"col":123})", 0, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json string at offset " << FIRST_OFFSET);
    }

    Y_UNIT_TEST_F(NonObjectJsonIsError, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]"));
        for (const TString data : { "[1]", "null", "123", R"("text")" }) {
            CheckBatchError(data, EStatusId::BAD_REQUEST, "Failed to parse json message for offset");
        }
    }

    Y_UNIT_TEST_F(SkipNonObjectMessages, TJsonParserFixtureSkipErrors) {
        CheckStringMessages({ GetRecord(FIRST_OFFSET, "[]"), GetRecord(FIRST_OFFSET + 1, "null"),
                                GetRecord(FIRST_OFFSET + 2, R"({"col":"first"}{"col":"second"})"), GetRecord(FIRST_OFFSET + 3, "123") },
            { "first", "second" }, { FIRST_OFFSET + 2, FIRST_OFFSET + 2 });
    }

    Y_UNIT_TEST_F(MultipleObjectsBuffersReusedAndCleared, TJsonParserFixture) {
        Config.BufferCellCount = 1;
        ExpectedBatches = 2;
        CheckSuccess(MakeParser({ { "col", "[OptionalType; [ListType; [DataType; String]]]" } }, [&](ui64 numberRows, auto result) {
            if (ParserHandler->NumberBatches == 1) {
                UNIT_ASSERT_VALUES_EQUAL(numberRows, 3);
                for (size_t i = 0; i < numberRows; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(result[0][i].GetListLength(), 1);
                    const auto element = result[0][i].Lookup(NYql::NUdf::TUnboxedValuePod(0));
                    UNIT_ASSERT_VALUES_EQUAL(TString(element.AsStringRef()), ToString(i));
                    UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[i], FIRST_OFFSET);
                }
            } else {
                UNIT_ASSERT_VALUES_EQUAL(numberRows, 1);
                UNIT_ASSERT(!result[0][0]);
                UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[0], FIRST_OFFSET + 1);
            }
        }, false));
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"col":["0"]}{"col":["1"]}{"col":["2"]})") });
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET + 1, "{}") });
    }

    Y_UNIT_TEST_F(MultipleObjectsBeyondUint16RowCount, TJsonParserFixture) {
        TStringBuilder data;
        TVector<TString> values;
        TVector<ui64> offsets;
        for (size_t i = 0; i < 65537; ++i) {
            data << R"({"col":"x"})";
            values.push_back("x");
            offsets.push_back(FIRST_OFFSET);
        }
        CheckStringMessages({ GetRecord(FIRST_OFFSET, data) }, values, offsets);
    }

    Y_UNIT_TEST_F(MultipleObjectsMemoryQuotaReleased, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(8_MB, 8_MB);
        Config.MemoryQuotaManager = manager;
        Config.BufferCellCount = 1;
        CheckStringMessages({ GetRecord(FIRST_OFFSET, R"({"col":"first"}{"col":"second"}{"col":"third"})") }, { "first", "second", "third" },
            { FIRST_OFFSET, FIRST_OFFSET, FIRST_OFFSET });
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(MultipleObjectsMemoryQuotaRejectsColumnGrowth, TJsonParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(32_MB, 32_MB);
        Config.MemoryQuotaManager = manager;
        Config.BufferCellCount = 1;
        CheckSuccess(MakeParser({ "col" }, "[DataType; Bool]", [&](ui64 numberRows, auto result) {
            UNIT_ASSERT_VALUES_EQUAL(numberRows, 1);
            UNIT_ASSERT(result[0][0].template Get<bool>());
            UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[0], ParserHandler->NumberBatches == 1 ? FIRST_OFFSET : FIRST_OFFSET + 2);
        }, false));

        TStringBuilder data;
        for (size_t i = 0; i < 65537; ++i) {
            data << R"({"col":true})";
        }
        // Warm up the input and simdjson buffers with a larger, single-row
        // message, so the subsequent quota failure occurs in output storage.
        PushToParser(FIRST_OFFSET, TStringBuilder() << R"({"col":true,"padding":")" << TString(data.size(), 'x') << R"("})");
        {
            TMemoryQuota competingBuffer(manager);
            competingBuffer.Resize(32_MB - manager->GetCurrentQuota());
            ParserHandler->ExpectCommonError(EStatusId::OVERLOADED, "Row dispatcher memory limit exceeded");
            PushToParser(FIRST_OFFSET + 1, data);
        }
        PushToParser(FIRST_OFFSET + 2, R"({"col":true})");
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(NullPayloadIsUnsupported, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]"));
        auto record = GetRecord(FIRST_OFFSET, "");
        record.Data.reset();
        UNIT_ASSERT_EXCEPTION(Parser->ParseRecords({ record }), TMessageStreamException);
    }

    Y_UNIT_TEST_F(MissingFields, TJsonParserFixture) {
        ExpectedBatches = 1;

        CheckSuccess(MakeParser({ { "a1", "[OptionalType; [DataType; String]]" }, { "a2", "[OptionalType; [DataType; Uint64]]" } },
            [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(3, numberRows);
                UNIT_ASSERT_VALUES_EQUAL(2, result.size());
                for (size_t i = 0; i < numberRows; ++i) {
                    if (i == 2) {
                        UNIT_ASSERT_C(!result[0][i], i);
                    } else {
                        NYql::NUdf::TUnboxedValue value = result[0][i].GetOptionalValue();
                        UNIT_ASSERT_VALUES_EQUAL_C("hello1", TString(value.AsStringRef()), i);
                    }
                    if (i == 1) {
                        UNIT_ASSERT_C(!result[1][i], i);
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL_C(101, result[1][i].GetOptionalValue().Get<ui64>(), i);
                    }
                }
            }));

        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"a1": "hello1", "a2": 101  , "event": "event1"})"),
            GetRecord(FIRST_OFFSET + 1, R"({"a1": "hello1", "event": "event2"})"),
            GetRecord(FIRST_OFFSET + 2, R"({"a2": "101", "a1": null, "event": "event3"})") });
    }

    Y_UNIT_TEST_F(NestedTypes, TJsonParserFixture) {
        ExpectedBatches = 1;

        CheckSuccess(MakeParser({ { "nested", "[OptionalType; [DataType; Json]]" }, { "a1", "[DataType; String]" } },
            [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(4, numberRows);

                UNIT_ASSERT_VALUES_EQUAL(2, result.size());
                UNIT_ASSERT_VALUES_EQUAL("{\"key\": \"value\"}", TString(result[0][0].AsStringRef()));
                UNIT_ASSERT_VALUES_EQUAL("hello1", TString(result[1][0].AsStringRef()));

                UNIT_ASSERT_VALUES_EQUAL("[\"key1\", \"key2\"]", TString(result[0][1].AsStringRef()));
                UNIT_ASSERT_VALUES_EQUAL("hello2", TString(result[1][1].AsStringRef()));

                UNIT_ASSERT_VALUES_EQUAL("\"some string\"", TString(result[0][2].AsStringRef()));
                UNIT_ASSERT_VALUES_EQUAL("hello3", TString(result[1][2].AsStringRef()));

                UNIT_ASSERT_VALUES_EQUAL("123456", TString(result[0][3].AsStringRef()));
                UNIT_ASSERT_VALUES_EQUAL("hello4", TString(result[1][3].AsStringRef()));
            }));

        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"a1": "hello1", "nested": {"key": "value"}})"),
            GetRecord(FIRST_OFFSET + 1, R"({"a1": "hello2", "nested": ["key1", "key2"]})"),
            GetRecord(FIRST_OFFSET + 2, R"({"a1": "hello3", "nested": "some string"})"),
            GetRecord(FIRST_OFFSET + 3, R"({"a1": "hello4", "nested": 123456})") });
    }

    Y_UNIT_TEST_F(NestedListTypes, TJsonParserFixture) {
        ExpectedBatches = 1;

        CheckSuccess(MakeParser({ { "nested", "[OptionalType; [ListType; [DataType; String]]]" }, { "a1", "[DataType; String]" } },
            [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(4, numberRows);

                UNIT_ASSERT_VALUES_EQUAL(2, result.size());
                UNIT_ASSERT(result[0][0]);
                UNIT_ASSERT_VALUES_EQUAL(result[0][0].GetListLength(), 2);
                {
                    auto val = result[0][0].Lookup(NYql::NUdf::TUnboxedValuePod(0));
                    UNIT_ASSERT_VALUES_EQUAL("key1", TString(val.AsStringRef()));
                }
                {
                    auto val = result[0][0].Lookup(NYql::NUdf::TUnboxedValuePod(1));
                    UNIT_ASSERT_VALUES_EQUAL("key2", TString(val.AsStringRef()));
                }
                UNIT_ASSERT_VALUES_EQUAL("hello1", TString(result[1][0].AsStringRef()));

                UNIT_ASSERT(result[0][1]);
                UNIT_ASSERT_VALUES_EQUAL(result[0][1].GetListLength(), 0);
                UNIT_ASSERT_VALUES_EQUAL("hello2", TString(result[1][1].AsStringRef()));

                UNIT_ASSERT(!result[0][2]);
                UNIT_ASSERT_VALUES_EQUAL("hello3", TString(result[1][2].AsStringRef()));
                UNIT_ASSERT(!result[0][3]);
                UNIT_ASSERT_VALUES_EQUAL("hello4", TString(result[1][3].AsStringRef()));
            }));

        Parser->ParseRecords({
            GetRecord(FIRST_OFFSET, R"({"a1": "hello1", "nested": ["key1", "key2"]})"),
            GetRecord(FIRST_OFFSET + 1, R"({"a1": "hello2", "nested": []})"), GetRecord(FIRST_OFFSET + 2, R"({"a1": "hello3"})"),
            GetRecord(FIRST_OFFSET + 3, R"({"a1": "hello4", "nested": null})"),
        });
    }

    Y_UNIT_TEST_F(NestedTupleTypes, TJsonParserFixture) {
        ExpectedBatches = 1;

        CheckSuccess(
            MakeParser({ { "nested", "[OptionalType; [TupleType; [[DataType; String]; [OptionalType; [DataType; Int64]]]]]" },
                           { "a1", "[DataType; String]" } }, [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(4, numberRows);

                UNIT_ASSERT_VALUES_EQUAL(2, result.size());
                UNIT_ASSERT(result[0][0]);
                UNIT_ASSERT_VALUES_EQUAL(result[0][0].GetListLength(), 2);
                {
                    auto val = result[0][0].GetElement(0);
                    UNIT_ASSERT_VALUES_EQUAL("key1", TString(val.AsStringRef()));
                }
                UNIT_ASSERT_VALUES_EQUAL(12, result[0][0].GetElement(1).Get<i64>());
                UNIT_ASSERT_VALUES_EQUAL("hello1", TString(result[1][0].AsStringRef()));

                UNIT_ASSERT(result[0][1]);
                UNIT_ASSERT_VALUES_EQUAL(result[0][1].GetListLength(), 2);
                {
                    auto val = result[0][1].GetElement(0);
                    UNIT_ASSERT_VALUES_EQUAL("key2", TString(val.AsStringRef()));
                }
                UNIT_ASSERT(!result[0][1].GetElement(1));
                UNIT_ASSERT_VALUES_EQUAL("hello2", TString(result[1][1].AsStringRef()));

                UNIT_ASSERT(!result[0][2]);
                UNIT_ASSERT_VALUES_EQUAL("hello3", TString(result[1][2].AsStringRef()));
                UNIT_ASSERT(!result[0][3]);
                UNIT_ASSERT_VALUES_EQUAL("hello4", TString(result[1][3].AsStringRef()));
            }));

        Parser->ParseRecords({
            GetRecord(FIRST_OFFSET, R"({"a1": "hello1", "nested": ["key1", 12, true]})"),
            GetRecord(FIRST_OFFSET + 1, R"({"a1": "hello2", "nested": ["key2"]})"), GetRecord(FIRST_OFFSET + 2, R"({"a1": "hello3"})"),
            GetRecord(FIRST_OFFSET + 3, R"({"a1": "hello4", "nested": null})"),
        });
    }

    Y_UNIT_TEST_F(NestedEmptyTupleTypes, TJsonParserFixture) {
        ExpectedBatches = 1;

        CheckSuccess(MakeParser({ { "nested", "[OptionalType; [TupleType; []]]" }, { "a1", "[DataType; String]" } },
            [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(4, numberRows);

                UNIT_ASSERT_VALUES_EQUAL(2, result.size());
                UNIT_ASSERT(result[0][0]);
                UNIT_ASSERT_VALUES_EQUAL(result[0][0].GetListLength(), 0);
                UNIT_ASSERT_VALUES_EQUAL("hello1", TString(result[1][0].AsStringRef()));

                UNIT_ASSERT(result[0][1]);
                UNIT_ASSERT_VALUES_EQUAL(result[0][1].GetListLength(), 0);
                UNIT_ASSERT_VALUES_EQUAL("hello2", TString(result[1][1].AsStringRef()));

                UNIT_ASSERT(!result[0][2]);
                UNIT_ASSERT_VALUES_EQUAL("hello3", TString(result[1][2].AsStringRef()));
                UNIT_ASSERT(!result[0][3]);
                UNIT_ASSERT_VALUES_EQUAL("hello4", TString(result[1][3].AsStringRef()));
            }));

        Parser->ParseRecords({
            GetRecord(FIRST_OFFSET, R"({"a1": "hello1", "nested": []})"),
            GetRecord(FIRST_OFFSET + 1, R"({"a1": "hello2", "nested": ["foobar", 123, true, null]})"),
            GetRecord(FIRST_OFFSET + 2, R"({"a1": "hello3"})"), GetRecord(FIRST_OFFSET + 3, R"({"a1": "hello4", "nested": null})"),
        });
    }

    Y_UNIT_TEST_F(NestedStructTypes, TJsonParserFixture) {
        ExpectedBatches = 1;

        CheckSuccess(
            MakeParser({ { "nested", "[OptionalType; [StructType; [[a; [DataType; String]]; [b; [OptionalType; [DataType; Int64]]]]]]" },
                           { "a1", "[DataType; String]" } }, [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(4, numberRows);

                UNIT_ASSERT_VALUES_EQUAL(2, result.size());
                UNIT_ASSERT(result[0][0]);
                UNIT_ASSERT_VALUES_EQUAL(result[0][0].GetListLength(), 2);
                {
                    auto val = result[0][0].GetElement(0);
                    UNIT_ASSERT_VALUES_EQUAL("key1", TString(val.AsStringRef()));
                }
                UNIT_ASSERT_VALUES_EQUAL(12, result[0][0].GetElement(1).Get<i64>());
                UNIT_ASSERT_VALUES_EQUAL("hello1", TString(result[1][0].AsStringRef()));

                UNIT_ASSERT(result[0][1]);
                UNIT_ASSERT_VALUES_EQUAL(result[0][1].GetListLength(), 2);
                {
                    auto val = result[0][1].GetElement(0);
                    UNIT_ASSERT_VALUES_EQUAL("key2", TString(val.AsStringRef()));
                }
                UNIT_ASSERT(!result[0][1].GetElement(1));
                UNIT_ASSERT_VALUES_EQUAL("hello2", TString(result[1][1].AsStringRef()));

                UNIT_ASSERT(!result[0][2]);
                UNIT_ASSERT_VALUES_EQUAL("hello3", TString(result[1][2].AsStringRef()));
                UNIT_ASSERT(!result[0][3]);
                UNIT_ASSERT_VALUES_EQUAL("hello4", TString(result[1][3].AsStringRef()));
            }));

        Parser->ParseRecords({
            GetRecord(FIRST_OFFSET, R"({"a1": "hello1", "nested": {"a":"key1", "b": 12}})"),
            GetRecord(FIRST_OFFSET + 1, R"({"a1": "hello2", "nested": {"a":"key2"}})"), GetRecord(FIRST_OFFSET + 2, R"({"a1": "hello3"})"),
            GetRecord(FIRST_OFFSET + 3, R"({"a1": "hello4", "nested": null})"),
        });
    }

    Y_UNIT_TEST_F(NestedDictTypes, TJsonParserFixture) {
        ExpectedBatches = 1;

        CheckSuccess(MakeParser(
            { { "nested", "[OptionalType; [TupleType; [[DictType; [DataType; String]; [OptionalType; [ListType; [DataType; Int64]]]]]]]" },
                { "a1", "[DataType; String]" } }, [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(5, numberRows);
                UNIT_ASSERT_VALUES_EQUAL(2, result.size());

                UNIT_ASSERT(result[0][0]);
                UNIT_ASSERT_VALUES_EQUAL(result[0][0].GetListLength(), 1);
                {
                    const auto& dict = result[0][0].GetElement(0);
                    UNIT_ASSERT(dict);
                    UNIT_ASSERT_VALUES_EQUAL(dict.GetDictLength(), 2);
                    UNIT_ASSERT(dict.Contains(result[1][0]));
                    UNIT_ASSERT(dict.Contains(result[1][1]));
                }
                UNIT_ASSERT_VALUES_EQUAL("hello1", TString(result[1][0].AsStringRef()));

                UNIT_ASSERT(result[0][1]);
                UNIT_ASSERT_VALUES_EQUAL(result[0][1].GetListLength(), 1);
                {
                    const auto& dict = result[0][1].GetElement(0);
                    UNIT_ASSERT(dict);
                    UNIT_ASSERT_VALUES_EQUAL(dict.GetDictLength(), 1);
                    UNIT_ASSERT(!dict.Contains(result[1][0]));
                    UNIT_ASSERT(dict.Contains(result[1][1]));
                }
                UNIT_ASSERT_VALUES_EQUAL("hello2", TString(result[1][1].AsStringRef()));

                UNIT_ASSERT(!result[0][2]);
                UNIT_ASSERT_VALUES_EQUAL("hello3", TString(result[1][2].AsStringRef()));
                UNIT_ASSERT(!result[0][3]);
                UNIT_ASSERT_VALUES_EQUAL("hello4", TString(result[1][3].AsStringRef()));

                UNIT_ASSERT(result[0][4]);
                UNIT_ASSERT_VALUES_EQUAL(result[0][4].GetListLength(), 1);
                {
                    const auto& dict = result[0][4].GetElement(0);
                    UNIT_ASSERT(dict);
                    UNIT_ASSERT_VALUES_EQUAL(dict.GetDictLength(), 0);
                }
                UNIT_ASSERT_VALUES_EQUAL("hello5", TString(result[1][4].AsStringRef()));
            }));

        Parser->ParseRecords({
            GetRecord(FIRST_OFFSET, R"({"a1": "hello1", "nested": [{"hello1": [10], "hello2": null},"foo"]})"),
            GetRecord(FIRST_OFFSET + 1, R"({"a1": "hello2", "nested": [{"hello2": []},42]})"),
            GetRecord(FIRST_OFFSET + 2, R"({"a1": "hello3"})"), GetRecord(FIRST_OFFSET + 3, R"({"a1": "hello4", "nested": null})"),
            GetRecord(FIRST_OFFSET + 4, R"({"a1": "hello5", "nested": [{}, {}]})"),
        });
    }

    Y_UNIT_TEST_F(SimpleBooleans, TJsonParserFixture) {
        ExpectedBatches = 1;

        CheckSuccess(MakeParser({ { "a", "[DataType; Bool]" } }, [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(2, numberRows);

            UNIT_ASSERT_VALUES_EQUAL(1, result.size());
            UNIT_ASSERT_VALUES_EQUAL(true, result[0][0].Get<bool>());
            UNIT_ASSERT_VALUES_EQUAL(false, result[0][1].Get<bool>());
        }));

        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"a": true})"), GetRecord(FIRST_OFFSET + 1, R"({"a": false})") });
    }

    Y_UNIT_TEST_F(ChangeParserSchema, TJsonParserFixture) {
        ExpectedBatches = 1;

        CheckSuccess(MakeParser({ { "a", "[DataType; Bool]" } }, [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(2, numberRows);

            UNIT_ASSERT_VALUES_EQUAL(1, result.size());
            UNIT_ASSERT_VALUES_EQUAL(true, result[0][0].Get<bool>());
            UNIT_ASSERT_VALUES_EQUAL(false, result[0][1].Get<bool>());
        }));

        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"a": true, "b": 42})"), GetRecord(FIRST_OFFSET + 1, R"({"a": false, "b": 84})") });

        CheckSuccess(Parser->ChangeConsumer(
            MakeIntrusive<TParsedDataConsumer>(*this, TVector<TSchemaColumn>{ { "a", "[DataType; Bool]" }, { "b", "[DataType; Int64]" } },
                [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                    UNIT_ASSERT_VALUES_EQUAL(2, numberRows);

                    UNIT_ASSERT_VALUES_EQUAL(2, result.size());
                    UNIT_ASSERT_VALUES_EQUAL(true, result[0][0].Get<bool>());
                    UNIT_ASSERT_VALUES_EQUAL(false, result[0][1].Get<bool>());
                    UNIT_ASSERT_VALUES_EQUAL(42, result[1][0].Get<i64>());
                    UNIT_ASSERT_VALUES_EQUAL(84, result[1][1].Get<i64>());
                })));

        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"a": true, "b": 42})"), GetRecord(FIRST_OFFSET + 1, R"({"a": false, "b": 84})") });

        CheckSuccess(Parser->ChangeConsumer(MakeIntrusive<TParsedDataConsumer>(*this, TVector<TSchemaColumn>{ { "b", "[DataType; Int64]" } },
            [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(2, numberRows);

                UNIT_ASSERT_VALUES_EQUAL(1, result.size());
                UNIT_ASSERT_VALUES_EQUAL(42, result[0][0].Get<i64>());
                UNIT_ASSERT_VALUES_EQUAL(84, result[0][1].Get<i64>());
            })));

        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"a": true, "b": 42})"), GetRecord(FIRST_OFFSET + 1, R"({"a": false, "b": 84})") });
    }

    Y_UNIT_TEST_F(ManyBatches, TJsonParserFixture) {
        ExpectedBatches = 2;
        Config.BufferCellCount = 1;

        const TString largeString = "abcdefghjkl1234567890+abcdefghjkl1234567890";
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]", [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(1, result.size());
            UNIT_ASSERT_VALUES_EQUAL(largeString, TString(result[0][0].AsStringRef()));
        }));

        const TString jsonString = TStringBuilder() << "{\"col\": \"" << largeString << "\"}";
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, jsonString), GetRecord(FIRST_OFFSET + 1, jsonString) });
    }

    Y_UNIT_TEST_F(LittleBatches, TJsonParserFixture) {
        ExpectedBatches = 2;
        Config.BatchSize = 10;

        const TString largeString = "abcdefghjkl1234567890+abcdefghjkl1234567890";
        CheckSuccess(MakeParser({ "col" }, "[DataType; String]", [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(1, result.size());
            UNIT_ASSERT_VALUES_EQUAL(largeString, TString(result[0][0].AsStringRef()));
        }));

        const TString jsonString = TStringBuilder() << "{\"col\": \"" << largeString << "\"}";
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, jsonString), GetRecord(FIRST_OFFSET + 1, jsonString) });
    }

    Y_UNIT_TEST_F(MissingFieldsValidation, TJsonParserFixture) {
        CheckSuccess(MakeParser({ { "a1", "[DataType; String]" }, { "a2", "[DataType; Uint64]" } }));
        CheckColumnError(R"({"a2": 105, "event": "event1"})", 0, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json messages, found 1 missing values in non optional column 'a1' with type [DataType; "
                                "String], buffered offsets: "
                             << FIRST_OFFSET);
        CheckColumnError(R"({"a1": "hello1", "a2": null, "event": "event1"})", 1, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json string at offset " << FIRST_OFFSET + 1
                             << ", got parsing error for column 'a2' with type [DataType; Uint64] subissue: { <main>: Error: Found unexpected "
                                "null value, expected non optional data type Uint64 }");
    }

    Y_UNIT_TEST_F(MissingRepeatedFieldsValidation, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "a1", "a2" }, "[DataType; Uint64]"));
        ParserHandler->ExpectColumnError(1, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json messages, found 1 missing values in non optional column 'a2' with type [DataType; "
                                "Uint64], buffered offsets: ");
        ParserHandler->ExpectColumnError(0, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json messages, found 1 missing values in non optional column 'a1' with type [DataType; "
                                "Uint64], buffered offsets: ");
        ExpectedBatches++;
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"a1": 101, "a1": 102})"), GetRecord(FIRST_OFFSET + 1, R"({"a2": 103, "a2": 104})") });
    }

    Y_UNIT_TEST_F(MissingRepeatedFieldsBufferOverflow, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "a1", "a2" }, "[DataType; Uint64]"));

        ParserHandler->ExpectColumnError(1, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json messages, found 1 missing values in non optional column 'a2' with type [DataType; "
                                "Uint64], buffered offsets: "
                             << FIRST_OFFSET);
        ExpectedBatches++;
        TStringBuilder dummy;
        dummy << R"({"event":"xyz")";
        for (ui32 t = 0; t < 1'000'000; ++t) {
            dummy << R"(,"a1":)" << t;
        }
        dummy << "}";
        Parser->ParseRecords({
            GetRecord(FIRST_OFFSET, dummy),
        });
    }

    Y_UNIT_TEST_F(MissingRepeatedNestedFieldsValidation, TJsonParserFixture) {
        CheckSuccess(MakeParser({ "a1", "a2" }, "[OptionalType; [StructType; [[a1; [DataType; Uint64]]; [a2; [DataType; Uint64]]]]]"));
        ParserHandler->ExpectColumnError(
            1, EStatusId::PRECONDITION_FAILED, TStringBuilder() << "Failed to parse nested json value (Struct), expected non-optional field a1");
        ParserHandler->ExpectColumnError(
            0, EStatusId::PRECONDITION_FAILED, TStringBuilder() << "Failed to parse nested json value (Struct), expected non-optional field a2");
        ExpectedBatches++;
        Parser->ParseRecords(
            { GetRecord(FIRST_OFFSET, R"({"a1":{"a1": 101, "a1": 102}})"), GetRecord(FIRST_OFFSET + 1, R"({"a2": {"a2":103, "a2": 104}})") });
    }

    Y_UNIT_TEST_F(MissingNestedStructFieldsValidation, TJsonParserFixture) {
        CheckSuccess(MakeParser({ { "a1", "[StructType; [[a; [DataType; String]]]]" }, { "a2", "[StructType; [[a; [DataType; Uint64]]]]" } }));
        CheckColumnError(R"({"a2": {"a":105}, "event": "event1"})", 0, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json messages, found 1 missing values in non optional column 'a1' with type [StructType; [[a; "
                                "[DataType; String]]]], buffered offsets: "
                             << FIRST_OFFSET);
        CheckColumnError(R"({"a1": {"a":"hello1"}, "a2": null, "event": "event1"})", 1, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json string at offset " << FIRST_OFFSET + 1
                             << ", got parsing error for column 'a2' with type [StructType; [[a; [DataType; Uint64]]]] subissue: { <main>: "
                                "Error: Found unexpected null value, expected non optional type Struct }");
        CheckColumnError(R"({"a2": {"a":105}, "a1":{}, "event": "event1"})", 0, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Error: Failed to parse nested json value (Struct), expected non-optional field a");
        CheckColumnError(R"({"a1": {"a":"hello1"}, "a2": {"a":null}, "event": "event1"})", 1, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json string at offset " << FIRST_OFFSET + 3
                             << ", got parsing error for column 'a2' with type [StructType; [[a; [DataType; Uint64]]]] subissue: { <main>: "
                                "Error: Found unexpected null value, expected non optional type Uint64 }");
    }

    Y_UNIT_TEST_F(MissingNestedTupleFieldsValidation, TJsonParserFixture) {
        CheckSuccess(MakeParser({ { "a1", "[TupleType; [[DataType; String]]]" }, { "a2", "[TupleType; [[DataType; Uint64]]]" } }));
        CheckColumnError(R"({"a2": [105], "event": "event1"})", 0, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json messages, found 1 missing values in non optional column 'a1' with type [TupleType; "
                                "[[DataType; String]]], buffered offsets: "
                             << FIRST_OFFSET);
        CheckColumnError(R"({"a1": ["hello1"], "a2": null, "event": "event1"})", 1, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json string at offset " << FIRST_OFFSET + 1
                             << ", got parsing error for column 'a2' with type [TupleType; [[DataType; Uint64]]] subissue: { <main>: Error: "
                                "Found unexpected null value, expected non optional type Tuple }");
        CheckColumnError(R"({"a2": [105], "a1":[], "event": "event1"})", 0, EStatusId::PRECONDITION_FAILED,
            TStringBuilder()
                << "Error: Failed to parse nested json value (Tuple), short json array at index 0, expected non optional type String");
        CheckColumnError(R"({"a1": ["hello1"], "a2": [null], "event": "event1"})", 1, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Error: Found unexpected null value, expected non optional type Uint64");
    }

    Y_UNIT_TEST_F(StructuredParsingDisabled, TJsonParserFixture) {
        Config.StructuredParsing = false;
        for (bool skipErrors : { false, true }) {
            Config.SkipErrors = skipErrors;
            for (const auto* type : {
                     "[StructType; [[id; [DataType; String]]]]", "[ListType; [DataType; String]]", "[TupleType; [[DataType; String]]]",
                     "[DictType; [DataType; String]; [DataType; String]]",
                 }) {
                CheckError(MakeParser({ "payload" }, type), EStatusId::UNSUPPORTED, "Structured Json Parsing is disabled");
            }
        }
    }

    Y_UNIT_TEST_F(StructuredValueErrors, TJsonParserFixture) {
        using TValue = NYql::NUdf::TUnboxedValue;

        struct TShape {
            const char* Type;
            const char* Before;
            const char* After;
            TString (*Read)(const TValue&);
        };

        struct TCase {
            const TShape& Shape;
            const char* Invalid;
            const char* Issue;
        };

        auto readField = [](const TValue& value) {
            const auto field = value.GetElement(0);
            UNIT_ASSERT(field);
            return TString(field.AsStringRef());
        };
        const TShape structure{ "[StructType; [[id; [DataType; String]]]]", R"({"id":"first"})", R"({"id":"second"})", readField };
        const TShape tuple{ "[TupleType; [[DataType; String]]]", R"(["first"])", R"(["second"])", readField };
        const TShape list{ "[ListType; [DataType; String]]", R"(["first"])", R"(["second"])", [](const TValue& value) {
                              UNIT_ASSERT_VALUES_EQUAL(value.GetListLength(), 1);
                              const auto item = value.Lookup(NYql::NUdf::TUnboxedValuePod(0));
                              UNIT_ASSERT(item);
                              return TString(item.AsStringRef());
                          } };
        const TShape dict{ "[DictType; [DataType; String]; [DataType; String]]", R"({"k":"first"})", R"({"k":"second"})",
            [](const TValue& value) {
                UNIT_ASSERT_VALUES_EQUAL(value.GetDictLength(), 1);
                const auto item = value.Lookup(NYql::NUdf::TUnboxedValuePod::Embedded("k"));
                UNIT_ASSERT(item);
                return TString(item.AsStringRef());
            } };
        constexpr const char* wrongType = "Number value is not expected for data type String";
        constexpr const char* required = "expected non optional type String";
        const TCase cases[] = {
            { structure, "[]", "(Struct), expected object" },
            { structure, "{}", "expected non-optional field id" },
            { structure, R"({"id":null})", required },
            { structure, R"({"id":42})", wrongType },
            { list, "{}", "(List), expected array" },
            { list, R"(["ok",42])", wrongType },
            { list, "[null]", required },
            { tuple, "{}", "(Tuple), expected array" },
            { tuple, "[]", "short json array at index 0" },
            { tuple, "[42]", wrongType },
            { tuple, "[null]", required },
            { dict, "[]", "(Dict), expected object" },
            { dict, R"({"k":42})", wrongType },
            { dict, R"({"k":null})", required },
        };

        for (const auto& test : cases) {
            const TVector<TSchemaColumn> columns = { { "payload", test.Shape.Type }, { "tag", "[DataType; String]" } };
            auto row = [](const char* tag, const char* payload) -> TString {
                return TStringBuilder() << R"({"tag":")" << tag << R"(","payload":)" << payload << "}";
            };
            const auto bad = row("bad", test.Invalid);
            Config.SkipErrors = false;
            ExpectedBatches = 0;
            CheckSuccess(MakeParser(columns));
            CheckColumnError(bad, 0, EStatusId::PRECONDITION_FAILED, test.Issue);
            UNIT_ASSERT_VALUES_EQUAL(ParserHandler->NumberBatches, 1);

            Config.SkipErrors = true;
            CheckSuccess(MakeParser(columns, [&](ui64 rows, auto result) {
                UNIT_ASSERT_VALUES_EQUAL_C(rows, 2, bad);
                UNIT_ASSERT(result[0][0]);
                UNIT_ASSERT(result[0][1]);
                UNIT_ASSERT_VALUES_EQUAL(test.Shape.Read(result[0][0]), "first");
                UNIT_ASSERT_VALUES_EQUAL(test.Shape.Read(result[0][1]), "second");
                UNIT_ASSERT_VALUES_EQUAL(TString(result[1][0].AsStringRef()), "before");
                UNIT_ASSERT_VALUES_EQUAL(TString(result[1][1].AsStringRef()), "after");
                UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[0], FIRST_OFFSET);
                UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[1], FIRST_OFFSET + 2);
            }, false));
            Parser->ParseRecords({ GetRecord(FIRST_OFFSET, row("before", test.Shape.Before)), GetRecord(FIRST_OFFSET + 1, bad),
                GetRecord(FIRST_OFFSET + 2, row("after", test.Shape.After)) });
            UNIT_ASSERT_VALUES_EQUAL_C(ParserHandler->NumberBatches, 1, bad);
        }
    }

    Y_UNIT_TEST_F(TypeKindsValidation, TJsonParserFixture) {
        CheckError(MakeParser({ { "a1", "[[BAD TYPE]]" } }), EStatusId::INTERNAL_ERROR,
            "Failed to parse column 'a1' type [[BAD TYPE]] subissue: { <main>: Error: Failed to parse type from yson: Failed to parse scheme "
            "from YSON:");
        CheckError(MakeParser({ { "a2", "[OptionalType; [DataType; String]]" }, { "a1", "[EmptyListType; [DataType; Uint8]]" } }),
            EStatusId::UNSUPPORTED,
            "Failed to create parser for column 'a1' with type [EmptyListType; [DataType; Uint8]] subissue: { <main>: Error: Unsupported type "
            "kind: EmptyList }");
        CheckError(MakeParser({ { "a2", "[OptionalType; [OptionalType; [DataType; String]]]" } }), EStatusId::UNSUPPORTED,
            "Failed to create parser for column 'a2' with type [OptionalType; [OptionalType; [DataType; String]]] subissue: { <main>: Error: "
            "Nested optionals is not supported as input type }");
        CheckError(MakeParser({ { "a2", "[ListType; [OptionalType; [OptionalType; [DataType; String]]]]" } }), EStatusId::UNSUPPORTED,
            "Failed to create parser for column 'a2' with type [ListType; [OptionalType; [OptionalType; [DataType; String]]]] subissue: { "
            "<main>: Error: Nested optionals is not supported as input type }");
        CheckError(MakeParser({ { "a2", "[DictType; [DataType; Int64]; [DataType; String]]" } }), EStatusId::UNSUPPORTED,
            "Failed to create parser for column 'a2' with type [DictType; [DataType; Int64]; [DataType; String]] subissue: { <main>: Error: "
            "Dict key type: expected either String, or Utf8, but got Int64 }");
        CheckError(MakeParser({ { "a2", "[DictType; [ListType; [DataType; String]]; [DataType; String]]" } }), EStatusId::UNSUPPORTED,
            "Failed to create parser for column 'a2' with type [DictType; [ListType; [DataType; String]]; [DataType; String]] subissue: { "
            "<main>: Error: Dict key type: expected either String, or Utf8, but got List }");
        CheckError(MakeParser({ { "a2", "[OptionalType; [DataType; String]]" }, { "a1", "[ListType; [EmptyListType; [DataType; Uint8]]]" } }),
            EStatusId::UNSUPPORTED,
            "Failed to create parser for column 'a1' with type [ListType; [EmptyListType; [DataType; Uint8]]] subissue: { <main>: Error: "
            "Unsupported type kind: EmptyList }");
    }

    Y_UNIT_TEST_F(NumbersValidation, TJsonParserFixture) {
        CheckSuccess(MakeParser(
            { { "a1", "[OptionalType; [DataType; String]]" }, { "a2", "[DataType; Uint8]" }, { "a3", "[OptionalType; [DataType; Float]]" } }));
        CheckColumnError(R"({"a1": 456, "a2": 42})", 0, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json string at offset " << FIRST_OFFSET
                             << ", got parsing error for column 'a1' with type [OptionalType; [DataType; String]] subissue: { <main>: Error: "
                                "Failed to parse data type String from json number (raw: '456') subissue: { <main>: Error: Number value is not "
                                "expected for data type String } }");
        CheckColumnError(R"({"a1": "456", "a2": -42})", 1, EStatusId::BAD_REQUEST,
            TStringBuilder() << "Failed to parse json string at offset " << FIRST_OFFSET + 1
                             << ", got parsing error for column 'a2' with type [DataType; Uint8] subissue: { <main>: Error: Failed to parse "
                                "data type Uint8 from json number (raw: '-42') subissue: { <main>: Error: Failed to extract json integer "
                                "number, error: INCORRECT_TYPE: The JSON element does not have the requested type. } }");
        CheckColumnError(R"({"a1": "str", "a2": 99999})", 1, EStatusId::BAD_REQUEST,
            TStringBuilder()
                << "Failed to parse json string at offset " << FIRST_OFFSET + 2
                << ", got parsing error for column 'a2' with type [DataType; Uint8] subissue: { <main>: Error: Failed to parse data type Uint8 "
                   "from json number (raw: '99999') subissue: { <main>: Error: Number is out of range [0, 255] } }");
        CheckColumnError(R"({"a1": "456", "a2": 42, "a3": 1.11.1})", 2, EStatusId::BAD_REQUEST,
            TStringBuilder() << "Failed to parse json string at offset " << FIRST_OFFSET + 3
                             << ", got parsing error for column 'a3' with type [OptionalType; [DataType; Float]] subissue: { <main>: Error: "
                                "Failed to parse data type Float from json number (raw: '1.11.1') subissue: { <main>: Error: Failed to extract "
                                "json float number, error: NUMBER_ERROR: Problem while parsing a number } }");
    }

    Y_UNIT_TEST_F(FloatRangeValidation, TJsonParserFixture) {
        CheckSuccess(MakeParser({ { "value", "[DataType; Float]" } }));
        for (const auto* number : { "3.5e38", "-3.5e38", "1e100", "-1e100" }) {
            CheckColumnError(
                TStringBuilder() << "{\"value\":" << number << "}", 0, EStatusId::BAD_REQUEST, "Floating point number is out of range");
        }
    }

    Y_UNIT_TEST_F(FloatRangeBoundaries, TJsonParserFixture) {
        const TVector<float> expected = { Max<float>(), -Max<float>(), 0.0f, 1.5f };
        size_t row = 0;
        CheckSuccess(MakeParser({ { "value", "[DataType; Float]" }, { "wide", "[DataType; Double]" } },
            [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(numberRows, 1);
                UNIT_ASSERT_VALUES_EQUAL(result[0][0].Get<float>(), expected.at(row++));
                UNIT_ASSERT_VALUES_EQUAL(result[1][0].Get<double>(), 1e100);
            }));
        for (const auto* number :
            { "3.40282346638528859811704183484516925440e38", "-3.40282346638528859811704183484516925440e38", "0", "1.5" }) {
            PushToParser(FIRST_OFFSET + row, TStringBuilder() << "{\"value\":" << number << ",\"wide\":1e100}");
        }
        UNIT_ASSERT_VALUES_EQUAL(row, expected.size());
    }

    Y_UNIT_TEST_F(SkipOutOfRangeFloats, TJsonParserFixtureSkipErrors) {
        CheckSuccess(
            MakeParser({ { "value", "[DataType; Float]" } }, [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(numberRows, 1);
                UNIT_ASSERT_VALUES_EQUAL(result[0][0].Get<float>(), 1.5f);
                UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[0], FIRST_OFFSET + 1);
            }, false));
        ++ExpectedBatches;
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"value":1e100})"), GetRecord(FIRST_OFFSET + 1, R"({"value":1.5})"),
            GetRecord(FIRST_OFFSET + 2, R"({"value":-1e100})") });
    }

    Y_UNIT_TEST_F(StringsValidation, TJsonParserFixture) {
        CheckSuccess(MakeParser({ { "a1", "[OptionalType; [DataType; Uint8]]" } }));
        CheckColumnError(R"({"a1": "-456"})", 0, EStatusId::BAD_REQUEST,
            TStringBuilder() << "Failed to parse json string at offset " << FIRST_OFFSET
                             << ", got parsing error for column 'a1' with type [OptionalType; [DataType; Uint8]] subissue: { <main>: Error: "
                                "Failed to parse data type Uint8 from json string: '-456' }");
    }

    Y_UNIT_TEST_F(NestedJsonValidation, TJsonParserFixture) {
        CheckSuccess(MakeParser({ { "a1", "[OptionalType; [DataType; Json]]" }, { "a2", "[OptionalType; [DataType; String]]" } }));
        CheckColumnError(R"({"a1": {"key": "value"}, "a2": {"key2": "value2"}})", 1, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json string at offset " << FIRST_OFFSET
                             << ", got parsing error for column 'a2' with type [OptionalType; [DataType; String]] subissue: { <main>: Error: "
                                "Found unexpected nested value (raw: '{\"key2\": \"value2\"}'), expected data type String, please use Json type "
                                "for nested values }");
        CheckColumnError(R"({"a1": {"key": "value", "nested": {"a": "b", "c":}}, "a2": "str"})", 0, EStatusId::BAD_REQUEST,
            TStringBuilder() << "Failed to parse json string at offset " << FIRST_OFFSET + 1
                             << ", got parsing error for column 'a1' with type [OptionalType; [DataType; Json]] subissue: { <main>: Error: "
                                "Found bad json value: '{\"key\": \"value\", \"nested\": {\"a\": \"b\", \"c\":}}' }");
        CheckColumnError(R"({"a1": {"key" "value"}, "a2": "str"})", 0, EStatusId::BAD_REQUEST,
            TStringBuilder()
                << "Failed to parse json string at offset " << FIRST_OFFSET + 2
                << ", got parsing error for column 'a1' with type [OptionalType; [DataType; Json]] subissue: { <main>: Error: Failed to extract "
                   "json value, current token: '{', error: TAPE_ERROR: The JSON document has an improper structure");
    }

    Y_UNIT_TEST_F(BoolsValidation, TJsonParserFixture) {
        CheckSuccess(MakeParser({ { "a1", "[OptionalType; [DataType; String]]" }, { "a2", "[DataType; Bool]" } }));
        CheckColumnError(R"({"a1": true, "a2": false})", 0, EStatusId::PRECONDITION_FAILED,
            TStringBuilder() << "Failed to parse json string at offset " << FIRST_OFFSET
                             << ", got parsing error for column 'a1' with type [OptionalType; [DataType; String]] subissue: { <main>: Error: "
                                "Found unexpected bool value, expected data type String }");
        CheckColumnError(R"({"a1": "true", "a2": falce})", 1, EStatusId::BAD_REQUEST,
            TStringBuilder()
                << "Failed to parse json string at offset " << FIRST_OFFSET + 1
                << ", got parsing error for column 'a2' with type [DataType; Bool] subissue: { <main>: Error: Failed to extract json bool, "
                   "current token: 'falce', error: INCORRECT_TYPE: The JSON element does not have the requested type. }");
    }

    Y_UNIT_TEST_F(JsonStructureValidation, TJsonParserFixture) {
        CheckSuccess(MakeParser({ { "a1", "[OptionalType; [DataType; String]]" } }));
        CheckColumnError(R"({"a1": Yelse})", 0, EStatusId::BAD_REQUEST,
            TStringBuilder()
                << "Failed to parse json string at offset " << FIRST_OFFSET
                << ", got parsing error for column 'a1' with type [OptionalType; [DataType; String]] subissue: { <main>: Error: Failed to "
                   "extract json string, current token: 'Yelse', error: INCORRECT_TYPE: The JSON element does not have the requested type.");
        CheckBatchError(R"({"a1": "st""r"})", EStatusId::BAD_REQUEST,
            TStringBuilder() << "Failed to parse json message for offset " << FIRST_OFFSET + 1
                             << ", json item was corrupted: TAPE_ERROR: The JSON document has an improper structure");
        CheckBatchError(R"({)", EStatusId::BAD_REQUEST, "json batch truncated bytes");
    }

    Y_UNIT_TEST_F(SkipErrorsNotOptional, TJsonParserFixtureSkipErrors) {
        TVector<TSchemaColumn> columns = {
            { "a1", "[DataType; String]" },
            { "a2", "[DataType; Uint64]" },
            { "a3", "[DataType; Int64]" },
            { "a4", "[DataType; Int8]" },
            { "a5", "[DataType; Bool]" },
            { "a6", "[DataType; Double]" },
            { "a7", "[DataType; Utf8]" },
            { "a8", "[ListType; [DataType; Utf8]]" },
        };

        CheckSuccess(MakeParser(columns, [](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(8, result.size());
            UNIT_ASSERT_VALUES_EQUAL("hello1", TString(result[0][0].AsStringRef()));
            UNIT_ASSERT_VALUES_EQUAL(101, result[1][0].Get<ui64>());
            UNIT_ASSERT_VALUES_EQUAL(102, result[2][0].Get<i64>());
            UNIT_ASSERT_VALUES_EQUAL(-2, result[3][0].Get<i8>());
            UNIT_ASSERT_VALUES_EQUAL(true, result[4][0].Get<bool>());
            UNIT_ASSERT_VALUES_EQUAL("146.4", ToString(result[5][0].Get<double>()));
            UNIT_ASSERT_VALUES_EQUAL("hi", TString(result[6][0].AsStringRef()));
            UNIT_ASSERT_VALUES_EQUAL(0, result[7][0].GetListLength());
        }));
        PushToParser(FIRST_OFFSET,
            R"({"a1": "hello1", "a2": 101, "a3": 102, "a4": -2, "a5": true, "a6": 146.4, "a7": "hi", "a8":[],  "event": "event1"})");
    }

    Y_UNIT_TEST_F(SkipMissingRepeatedFieldsValidation, TJsonParserFixtureSkipErrors) {
        CheckSuccess(MakeParser({ "a1", "a2" }, "[DataType; Uint64]", [](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(2, result.size());
            UNIT_ASSERT_VALUES_EQUAL(105, result[0][0].Get<ui64>());
            UNIT_ASSERT_VALUES_EQUAL(106, result[1][0].Get<ui64>());
        }));
        ExpectedBatches++;
        ParserHandler->CurrentOffset = FIRST_OFFSET + 2;
        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"a1": 101, "a1": 102})"), GetRecord(FIRST_OFFSET + 1, R"({"a2": 103, "a2": 104})"),
            GetRecord(FIRST_OFFSET + 2, R"({"a1": 105, "a2": 106})") });
    }

    Y_UNIT_TEST_F(SkipErrorsOptional, TJsonParserFixtureSkipErrors) {
        TVector<TSchemaColumn> columns = {
            { "a1", "[OptionalType; [DataType; String]]" },
            { "a2", "[OptionalType; [DataType; Uint64]]" },
            { "a3", "[OptionalType; [DataType; Int64]]" },
            { "a4", "[OptionalType; [DataType; Int8]]" },
            { "a5", "[OptionalType; [DataType; Bool]]" },
            { "a6", "[OptionalType; [DataType; Double]]" },
            { "a7", "[OptionalType; [DataType; Utf8]]" },
            { "a8", "[OptionalType; [ListType; [DataType; Utf8]]]" },
        };

        CheckSuccess(MakeParser(columns, [](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(8, result.size());
            UNIT_ASSERT_VALUES_EQUAL("hello1", TString(result[0][0].AsStringRef()));
            UNIT_ASSERT_VALUES_EQUAL(101, result[1][0].Get<ui64>());
            UNIT_ASSERT_VALUES_EQUAL(102, result[2][0].Get<i64>());
            UNIT_ASSERT_VALUES_EQUAL(-2, result[3][0].Get<i8>());
            UNIT_ASSERT_VALUES_EQUAL(true, result[4][0].Get<bool>());
            UNIT_ASSERT_VALUES_EQUAL("146.4", ToString(result[5][0].Get<double>()));
            UNIT_ASSERT_VALUES_EQUAL("hi", TString(result[6][0].AsStringRef()));
            UNIT_ASSERT_VALUES_EQUAL(1, result[7][0].GetListLength());
        }));
        PushToParser(FIRST_OFFSET,
            R"({"a1": "hello1", "a2": 101, "a3": 102, "a4": -2, "a5": true, "a6": 146.4, "a7": "hi", "a8": ["a"],  "event": "event1"})");
    }

    Y_UNIT_TEST_F(SkipErrorsOptionalNull, TJsonParserFixtureSkipErrors) {
        TVector<TSchemaColumn> columns = {
            { "a1", "[OptionalType; [DataType; String]]" },
            { "a2", "[OptionalType; [DataType; Uint64]]" },
            { "a3", "[OptionalType; [DataType; Int64]]" },
            { "a4", "[OptionalType; [DataType; Int8]]" },
            { "a5", "[OptionalType; [DataType; Bool]]" },
            { "a6", "[OptionalType; [DataType; Double]]" },
            { "a7", "[OptionalType; [DataType; Utf8]]" },
            { "a8", "[OptionalType; [ListType; [DataType; Utf8]]]" },
        };

        CheckSuccess(MakeParser(columns, [](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(8, result.size());
            UNIT_ASSERT(!result[0][0]);
            UNIT_ASSERT(!result[1][0]);
            UNIT_ASSERT(!result[2][0]);
            UNIT_ASSERT(!result[3][0]);
            UNIT_ASSERT(!result[4][0]);
            UNIT_ASSERT(!result[5][0]);
            UNIT_ASSERT(!result[6][0]);
            UNIT_ASSERT(!result[7][0]);
        }));
        PushToParser(FIRST_OFFSET,
            R"({"a1": null, "a2": null, "a3": null, "a4": null, "a5": null, "a6": null, "a7": null, "a8": null, "event": "event1"})");
    }

    Y_UNIT_TEST_F(SkipErrors_StringValidation, TJsonParserFixtureSkipErrors) {
        ExpectedBatches = 1;
        CheckSuccess(
            MakeParser({ "a1", "a2" }, "[DataType; String]", [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(2, numberRows);
                UNIT_ASSERT_VALUES_EQUAL(2, result.size());
                for (size_t i = 0; i < numberRows; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL_C("hello1", TString(result[0][i].AsStringRef()), i);
                    UNIT_ASSERT_VALUES_EQUAL_C("101", TString(result[1][i].AsStringRef()), i);
                }
            }, false));

        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"a1": "hello1", "a2": "101", "event": "event1"})"),
            GetRecord(FIRST_OFFSET + 1, R"({"a1": "hello1", "a2": 999, "event": "event2"})"),
            GetRecord(FIRST_OFFSET + 2, R"({"a2": "101", "a1": "hello1", "event": "event3"})") });
    }

    Y_UNIT_TEST_F(SkipErrors_NoField, TJsonParserFixtureSkipErrors) {
        ExpectedBatches = 1;
        CheckSuccess(
            MakeParser({ "a1", "a2" }, "[DataType; String]", [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
                UNIT_ASSERT_VALUES_EQUAL(2, result.size());
                for (size_t i = 0; i < numberRows; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL_C("hello1", TString(result[0][i].AsStringRef()), i);
                    UNIT_ASSERT_VALUES_EQUAL_C("101", TString(result[1][i].AsStringRef()), i);
                }
            }, false));

        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, R"({"a1": "hello1", "event": "event1"})"),
            GetRecord(FIRST_OFFSET + 1, R"({"a1": "hello1", "a2": "101", "event": "event2"})") });
    }

    Y_UNIT_TEST_F(SkipErrors_NoJson, TJsonParserFixtureSkipErrors) {
        ExpectedBatches = 1;
        CheckSuccess(
            MakeParser({ "a1", "a2" }, "[DataType; String]", [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> /*result*/) {
                UNIT_ASSERT_VALUES_EQUAL(2, numberRows);
            }, false));

        Parser->ParseRecords({
            GetRecord(FIRST_OFFSET, R"({"a1": "hello0", "a2": "100"})"), GetRecord(FIRST_OFFSET + 1, "\x80"),
            GetRecord(FIRST_OFFSET + 2, R"(})"), GetRecord(FIRST_OFFSET + 3, R"(lalala)"),
            GetRecord(FIRST_OFFSET + 4, R"({"a1": "hello2", "a2": "102"})"), GetRecord(FIRST_OFFSET + 5, "\x80"),
        });
    }

    Y_UNIT_TEST_F(SkipErrors_Optional, TJsonParserFixtureSkipErrors) {
        ExpectedBatches = 1;
        CheckSuccess(MakeParser({
                                    { "a1", "[OptionalType; [DataType; String]]" },
                                    { "a2", "[OptionalType; [DataType; String]]" },
                                    { "a3", "[OptionalType; [ListType; [DataType; String]]]" },
                                }, [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(2, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(3, result.size());
            UNIT_ASSERT_VALUES_EQUAL("hello0", TString(result[0][0].AsStringRef()));
            UNIT_ASSERT(result[2][0]);
            UNIT_ASSERT_VALUES_EQUAL(result[2][0].GetListLength(), 2);
            UNIT_ASSERT_VALUES_EQUAL("100", TString(result[1][0].AsStringRef()));
            UNIT_ASSERT(!result[0][1]);
            UNIT_ASSERT_VALUES_EQUAL("102", TString(result[1][1].AsStringRef()));
            UNIT_ASSERT(!result[2][1]);
        }, false));

        Parser->ParseRecords({
            GetRecord(FIRST_OFFSET, R"({"a1": "hello0", "a2": "100", "a3": ["a", "b"]})"),
            GetRecord(FIRST_OFFSET + 1, R"({"a1": "hello1", "a2": 101})"),
            GetRecord(FIRST_OFFSET + 2, R"({"a1": "hello2", "a2": "100", "a3": 123})"),
            GetRecord(FIRST_OFFSET + 3, R"({"a1": "hello2", "a2": "100", "a3": [123]})"), GetRecord(FIRST_OFFSET + 4, R"({"a2": "102"})"),
            GetRecord(FIRST_OFFSET + 5, R"({"a1": "hello2", "a2": "100", "a3": {}})"),
        });
    }

    Y_UNIT_TEST_F(SkipErrors1JsonIn2Messages, TJsonParserFixtureSkipErrors) {
        ExpectedBatches = 1;
        CheckSuccess(MakeParser({ "a1", "a2" }, "[DataType; String]", [&](ui64 numberRows, auto result) {
            UNIT_ASSERT_VALUES_EQUAL(2, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(TString(result[0][0].AsStringRef()), "hello1");
            UNIT_ASSERT_VALUES_EQUAL(TString(result[0][1].AsStringRef()), "hello2");
            UNIT_ASSERT_VALUES_EQUAL(TString(result[1][0].AsStringRef()), "101");
            UNIT_ASSERT_VALUES_EQUAL(TString(result[1][1].AsStringRef()), "102");
            UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[0], FIRST_OFFSET + 2);
            UNIT_ASSERT_VALUES_EQUAL(Parser->GetOffsets()[1], FIRST_OFFSET + 3);
        }, false));

        Parser->ParseRecords({
            GetRecord(FIRST_OFFSET, R"({"a1": "hel)"), GetRecord(FIRST_OFFSET + 1, R"(lo0", "a2": "100"})"),
            GetRecord(FIRST_OFFSET + 2, R"({"a1": "hello1", "a2": "101"})"), GetRecord(FIRST_OFFSET + 3, R"({"a1": "hello2", "a2": "102"})"),
        });
    }
}

Y_UNIT_TEST_SUITE(TestRawParser) {
    Y_UNIT_TEST_F(MemoryQuotaLimitsParsedStrings, TRawParserFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(1_MB, 1_MB);
        MemoryQuotaManager = manager;
        CheckSuccess(MakeParser({ "a1" }, "[DataType; String]", [](auto, auto) {
        }));
        ParserHandler->ExpectCommonError(EStatusId::OVERLOADED, "Row dispatcher memory limit exceeded");
        PushToParser(FIRST_OFFSET, TString(2_MB, 'a'));
        Parser.Reset();
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST_F(Simple, TRawParserFixture) {
        CheckSuccess(MakeParser(
            { { "data", "[OptionalType; [DataType; String]]" } }, [](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
                UNIT_ASSERT_VALUES_EQUAL(1, result.size());

                NYql::NUdf::TUnboxedValue value = result[0][0].GetOptionalValue();
                UNIT_ASSERT_VALUES_EQUAL(R"({"a1": "hello1__large_str", "a2": 101, "event": "event1"})", TString(value.AsStringRef()));
            }));
        PushToParser(FIRST_OFFSET, R"({"a1": "hello1__large_str", "a2": 101, "event": "event1"})");
    }

    Y_UNIT_TEST_F(ManyValues, TRawParserFixture) {
        TVector<TString> data = { R"({"a1": "hello1", "a2": "101", "event": "event1"})", R"({"a1": "hello1", "a2": "101", "event": "event2"})",
            R"({"a2": "101", "a1": "hello1", "event": "event3"})" };
        ExpectedBatches = data.size();

        int i = 0;
        CheckSuccess(MakeParser({ "a1" }, "[DataType; String]", [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
            UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
            UNIT_ASSERT_VALUES_EQUAL(1, result.size());
            UNIT_ASSERT_VALUES_EQUAL(data[i], TString(result[0][0].AsStringRef()));
            i++;
        }));

        Parser->ParseRecords({ GetRecord(FIRST_OFFSET, data[0]), GetRecord(FIRST_OFFSET + 1, data[1]), GetRecord(FIRST_OFFSET + 2, data[2]) });
    }

    Y_UNIT_TEST_F(ChangeParserSchema, TRawParserFixture) {
        CheckSuccess(MakeParser(
            { { "data", "[OptionalType; [DataType; String]]" } }, [](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
                UNIT_ASSERT_VALUES_EQUAL(1, result.size());

                NYql::NUdf::TUnboxedValue value = result[0][0].GetOptionalValue();
                UNIT_ASSERT_VALUES_EQUAL(R"({"a1": "hello1__large_str", "a2": 101, "event": "event1"})", TString(value.AsStringRef()));
            }));

        PushToParser(FIRST_OFFSET, R"({"a1": "hello1__large_str", "a2": 101, "event": "event1"})");

        ExpectedBatches = 0;
        CheckSuccess(Parser->ChangeConsumer(MakeIntrusive<TParsedDataConsumer>(*this, TVector<TSchemaColumn>{ { "data", "[DataType; String]" } },
            [&](ui64 numberRows, TVector<std::span<NYql::NUdf::TUnboxedValue>> result) {
                UNIT_ASSERT_VALUES_EQUAL(1, numberRows);
                UNIT_ASSERT_VALUES_EQUAL(1, result.size());

                NYql::NUdf::TUnboxedValue value = result[0][0];
                UNIT_ASSERT_VALUES_EQUAL(R"({"a1": "hello2__large_str", "a2": 101, "event": "event2"})", TString(value.AsStringRef()));
            })));

        PushToParser(FIRST_OFFSET, R"({"a1": "hello2__large_str", "a2": 101, "event": "event2"})");
    }

    Y_UNIT_TEST_F(TypeKindsValidation, TRawParserFixture) {
        CheckError(MakeParser({ { "a1", "[DataType; String]" }, { "a2", "[DataType; String]" } }), EStatusId::INTERNAL_ERROR,
            "Expected only one column for raw format, but got 2");
        CheckError(MakeParser({ { "a1", "[[BAD TYPE]]" } }), EStatusId::INTERNAL_ERROR,
            "Failed to create raw parser for column 'a1' : [[BAD TYPE]] subissue: { <main>: Error: Failed to parse type from yson: Failed to "
            "parse scheme from YSON:");
        CheckError(MakeParser({ { "a1", "[ListType; [DataType; String]]" } }), EStatusId::UNSUPPORTED,
            "Failed to create raw parser for column 'a1' : [ListType; [DataType; String]] subissue: { <main>: Error: Unsupported type kind for "
            "raw format: List }");
    }
}

}   // namespace NFq::NRowDispatcher::NTests

namespace NFq::NRowDispatcher::NTests {
Y_UNIT_TEST_SUITE(TestJsonParserDelivery) {
    Y_UNIT_TEST_F(MultipleRowsAdvanceOffsetAfterWholeMessage, TJsonParserDeliveryFixture) {
        Handler->ParseRecords({
            GetRecord(42, R"({"col":"first"}{"col":"second"})"), GetRecord(43, R"([{"col":"third"},{"col":"fourth"}])"),
        });
        UNIT_ASSERT_VALUES_EQUAL(Client->Rows, 4);
        UNIT_ASSERT_VALUES_EQUAL(Client->NextOffset, 44);
        auto batches = Handler->ExtractClientData(Client->GetClientId(), MAX_BATCH_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(batches.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Offsets, (TVector<ui64>{ 42, 42, 43, 43 }));
        CheckMessageBatch(std::move(batches.front().SerializedData),
            {
                TRow().AddString("first"), TRow().AddString("second"), TRow().AddString("third"), TRow().AddString("fourth"),
            });
        // Replayed messages must still be ignored.
        Handler->ParseRecords({
            GetRecord(43, R"({"col":"replayed"})"), GetRecord(44, R"({"col":"fifth"}{"col":"sixth"})"),
        });
        UNIT_ASSERT_VALUES_EQUAL(Client->Rows, 6);
        UNIT_ASSERT_VALUES_EQUAL(Client->NextOffset, 45);
    }

    Y_UNIT_TEST_F(LargeMessageIsNotSplitAcrossBatches, TJsonParserDeliveryFixture) {
        const TString large(MAX_BATCH_SIZE + 1, 'x');
        Handler->ParseRecords({ GetRecord(42, TStringBuilder() << R"({"col":")" << large << R"("}{"col":"last"})") });
        UNIT_ASSERT_VALUES_EQUAL(Client->Rows, 2);
        UNIT_ASSERT_VALUES_EQUAL(Client->NextOffset, 43);
        auto batches = Handler->ExtractClientData(Client->GetClientId(), MAX_BATCH_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(batches.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Offsets, (TVector<ui64>{ 42, 42 }));
        CheckMessageBatch(std::move(batches.front().SerializedData), { TRow().AddString(large), TRow().AddString("last") });
    }

    Y_UNIT_TEST_F(PredicateWithLastRowFiltered, TJsonParserDeliveryFixture) {
        MakeClient(R"(col != "skip")");
        Handler->ParseRecords({ GetRecord(42, R"([{"col":"first"},{"col":"second"},{"col":"skip"}])") });
        UNIT_ASSERT_VALUES_EQUAL(Client->Rows, 2);
        UNIT_ASSERT_VALUES_EQUAL(Client->NextOffset, 43);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications[0].Offset, 42);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications[0].Rows, 2);
        UNIT_ASSERT_GT(Client->DataSize, 0);
        const ui64 firstDataSize = Client->DataSize;
        auto batches = Handler->ExtractClientData(Client->GetClientId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(batches.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Offsets, (TVector<ui64>{ 42, 42 }));
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Rows, 2);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().DataSize, firstDataSize);
        UNIT_ASSERT(!batches.front().Watermark);
        CheckMessageBatch(std::move(batches.front().SerializedData), { TRow().AddString("first"), TRow().AddString("second") });

        Handler->ParseRecords({ GetRecord(43, R"({"col":"skip"}{"col":"skip"})") });
        UNIT_ASSERT_VALUES_EQUAL(Client->NextOffset, 44);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(Client->DataSize, firstDataSize);
        UNIT_ASSERT(!Handler->HasClientData(Client->GetClientId()));

        Handler->ParseRecords({ GetRecord(42, R"({"col":"replayed"})"), GetRecord(44, R"({"col":"third"}{"col":"skip"})") });
        UNIT_ASSERT_VALUES_EQUAL(Client->Rows, 3);
        UNIT_ASSERT_VALUES_EQUAL(Client->NextOffset, 45);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications[1].Offset, 44);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications[1].Rows, 1);
        batches = Handler->ExtractClientData(Client->GetClientId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(batches.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Offsets, (TVector<ui64>{ 44 }));
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Rows, 1);
        UNIT_ASSERT_GT(batches.front().DataSize, 0);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().DataSize, Client->Notifications[1].DataSize);
        UNIT_ASSERT_VALUES_EQUAL(firstDataSize + batches.front().DataSize, Client->DataSize);
        CheckMessageBatch(std::move(batches.front().SerializedData), { TRow().AddString("third") });
    }

    Y_UNIT_TEST_F(OversizedMessageWithLastRowFiltered, TJsonParserDeliveryFixture) {
        MakeClient(R"(col != "skip")");
        const TString large(MAX_BATCH_SIZE + 1, 'x');
        Handler->ParseRecords({ GetRecord(42, TStringBuilder() << R"({"col":")" << large << R"("}{"col":"last"}{"col":"skip"})") });
        UNIT_ASSERT_VALUES_EQUAL(Client->Rows, 2);
        UNIT_ASSERT_VALUES_EQUAL(Client->NextOffset, 43);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications[0].Offset, 42);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications[0].Rows, 2);
        UNIT_ASSERT_GT(Client->DataSize, MAX_BATCH_SIZE);
        auto batches = Handler->ExtractClientData(Client->GetClientId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(batches.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Offsets, (TVector<ui64>{ 42, 42 }));
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Rows, 2);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().DataSize, Client->DataSize);
        CheckMessageBatch(std::move(batches.front().SerializedData), { TRow().AddString(large), TRow().AddString("last") });
        UNIT_ASSERT(!Handler->HasClientData(Client->GetClientId()));
    }

    Y_UNIT_TEST_F(FilteredLastRowContributesWatermark, TJsonParserDeliveryFixture) {
        MakeClient(R"(col != "1970-01-01T00:00:44Z")", R"(CAST(col AS Timestamp?))");
        Handler->ParseRecords(
            { GetRecord(42, R"([{"col":"1970-01-01T00:00:42Z"},{"col":"1970-01-01T00:00:43Z"},{"col":"1970-01-01T00:00:44Z"}])") });
        UNIT_ASSERT_VALUES_EQUAL(Client->Rows, 2);
        UNIT_ASSERT_VALUES_EQUAL(Client->NextOffset, 43);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications[0].Offset, 42);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications[0].Rows, 2);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications[0].Watermark, TInstant::Seconds(44));
        auto batches = Handler->ExtractClientData(Client->GetClientId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(batches.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Offsets, (TVector<ui64>{ 42, 42 }));
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Rows, 2);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().DataSize, Client->DataSize);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Watermark, TInstant::Seconds(44));
        CheckMessageBatch(
            std::move(batches.front().SerializedData), { TRow().AddString("1970-01-01T00:00:42Z"), TRow().AddString("1970-01-01T00:00:43Z") });
    }

    Y_UNIT_TEST_F(AllRowsFilteredStillAdvanceWatermark, TJsonParserDeliveryFixture) {
        MakeClient("FALSE", R"(CAST(col AS Timestamp?))");
        Handler->ParseRecords(
            { GetRecord(42, R"({"col":"1970-01-01T00:00:42Z"}{"col":"1970-01-01T00:00:45Z"}{"col":"1970-01-01T00:00:43Z"})") });
        UNIT_ASSERT_VALUES_EQUAL(Client->Rows, 0);
        UNIT_ASSERT_VALUES_EQUAL(Client->NextOffset, 43);
        UNIT_ASSERT_VALUES_EQUAL(Client->DataSize, 0);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications[0].Offset, 42);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications[0].Rows, 0);
        UNIT_ASSERT_VALUES_EQUAL(Client->Notifications[0].Watermark, TInstant::Seconds(45));
        UNIT_ASSERT(Handler->HasClientData(Client->GetClientId()));
        auto batches = Handler->ExtractClientData(Client->GetClientId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(batches.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Offsets, (TVector<ui64>{ 42 }));
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Rows, 0);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().DataSize, 0);
        UNIT_ASSERT_VALUES_EQUAL(batches.front().Watermark, TInstant::Seconds(45));
        UNIT_ASSERT(!Handler->HasClientData(Client->GetClientId()));
    }

    Y_UNIT_TEST_F(EmptyMessagesAdvanceOffsetWithoutRows, TJsonParserDeliveryFixture) {
        Handler->ParseRecords({ GetRecord(42, ""), GetRecord(44, " \n"), GetRecord(47, "[]") });
        UNIT_ASSERT_VALUES_EQUAL(Client->Rows, 0);
        UNIT_ASSERT_VALUES_EQUAL(Client->NextOffset, 48);
        UNIT_ASSERT(!Handler->HasClientData(Client->GetClientId()));
    }

    Y_UNIT_TEST_F(TrailingEmptyMessagesAdvanceOffset, TJsonParserDeliveryFixture) {
        Handler->ParseRecords({ GetRecord(42, R"({"col":"first"})"), GetRecord(43, "[]"), GetRecord(45, " ") });
        UNIT_ASSERT_VALUES_EQUAL(Client->Rows, 1);
        UNIT_ASSERT_VALUES_EQUAL(Client->NextOffset, 46);
    }
}
}   // namespace NFq::NRowDispatcher::NTests
