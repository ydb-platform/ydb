#include <library/cpp/testing/unittest/registar.h>

#include <yql/essentials/public/purecalc/interface/interface.h>
#include <yql/essentials/public/purecalc/io_specs/arrow/spec.h>
#include <yql/essentials/public/purecalc/abi/serialization/arrow.h>
#include <yql/essentials/public/purecalc/ut/lib/helpers.h>

#include <yql/essentials/public/udf/arrow/udf_arrow_helpers.h>
#include <arrow/array/builder_primitive.h>

#include <utility>

namespace {

enum class ETestBlockMode { Disable,
                            Auto,
                            Force };

#define Y_UNIT_TEST_ADD_BLOCK_TEST(N, MODE)             \
    TCurrentTest::AddTest(#N ":BlockEngineMode=" #MODE, \
                          static_cast<void (*)(NUnitTest::TTestContext&)>(&N<ETestBlockMode::MODE>), false);

#define Y_UNIT_TEST_BLOCKS(N)                                                                  \
    template <ETestBlockMode BlockEngineMode>                                                  \
    void N(NUnitTest::TTestContext&);                                                          \
    struct TTestRegistration##N {                                                              \
        TTestRegistration##N() {                                                               \
            Y_UNIT_TEST_ADD_BLOCK_TEST(N, Disable)                                             \
            Y_UNIT_TEST_ADD_BLOCK_TEST(N, Auto)                                                \
            Y_UNIT_TEST_ADD_BLOCK_TEST(N, Force)                                               \
        }                                                                                      \
    };                                                                                         \
    static TTestRegistration##N testRegistration##N; /* NOLINT(misc-use-anonymous-namespace)*/ \
    template <ETestBlockMode BlockEngineMode>                                                  \
    void N(NUnitTest::TTestContext&)

NYql::NPureCalc::TProgramFactoryOptions TestOptions(ETestBlockMode mode) {
    static const TMap<ETestBlockMode, const TString> Mode2settings = {
        {ETestBlockMode::Disable, "disable"},
        {ETestBlockMode::Auto, "auto"},
        {ETestBlockMode::Force, "force"},
    };
    auto options = NYql::NPureCalc::TProgramFactoryOptions();
    options.SetBlockEngineSettings(Mode2settings.at(mode));
    return options;
}

template <typename T>
struct TVectorStream: public NYql::NPureCalc::IStream<T*> {
    TVector<T> Data;
    size_t Index = 0;

public:
    explicit TVectorStream(TVector<T> items)
        : Data(std::move(items))
    {
    }

    T* Fetch() override {
        return Index < Data.size() ? &Data[Index++] : nullptr;
    }
};

template <typename T, typename U = T>
struct TVectorConsumer: public NYql::NPureCalc::IConsumer<T*> {
    using TConverter = std::function<void(TVector<U>&, const T&)>;

    TVector<U>& Data;
    const TConverter Converter;
    size_t Index = 0;

public:
    TVectorConsumer(TVector<U>& items, TConverter converter)
        : Data(items)
        , Converter(std::move(converter))
    {
    }

    void OnObject(T* t) override {
        Index++;
        Converter(Data, *t);
    }

    void OnFinish() override {
        UNIT_ASSERT_GT(Index, 0);
    }
};

template <typename TBuilder>
arrow::Datum MakeArrayDatumFromVector(
    const TVector<typename TBuilder::value_type>& data,
    const TVector<bool>& valid) {
    TBuilder builder;
    ARROW_OK(builder.Reserve(data.size()));
    ARROW_OK(builder.AppendValues(data, valid));
    return arrow::Datum(ARROW_RESULT(builder.Finish()));
}

template <typename TValue>
TVector<TValue> MakeVectorFromArrayDatum(
    const arrow::Datum& datum,
    const int64_t dsize) {
    Y_ENSURE(datum.is_array(), "ExecBatch layout doesn't respect the schema");

    const auto& array = *datum.array();
    Y_ENSURE(array.length == dsize,
             "Array Datum size differs from the given ExecBatch size");
    Y_ENSURE(array.GetNullCount() == 0,
             "Null values conversion is not supported");
    Y_ENSURE(array.buffers.size() == 2,
             "Array Datum layout doesn't respect the schema");

    const TValue* adata1 = array.GetValuesSafe<TValue>(1);
    return TVector<TValue>(adata1, adata1 + dsize);
}

arrow::compute::ExecBatch MakeBatch(ui64 bsize, i64 value, ui64 init = 1) {
    TVector<uint64_t> data1(bsize);
    TVector<int64_t> data2(bsize);
    TVector<bool> valid(bsize);
    std::iota(data1.begin(), data1.end(), init);
    std::fill(data2.begin(), data2.end(), value);
    std::fill(valid.begin(), valid.end(), true);

    TVector<arrow::Datum> batchArgs = {
        MakeArrayDatumFromVector<arrow::UInt64Builder>(data1, valid),
        MakeArrayDatumFromVector<arrow::Int64Builder>(data2, valid)};

    return arrow::compute::ExecBatch(std::move(batchArgs), bsize);
}

void AddBatch(TVector<std::tuple<ui64, i64>>& result, const arrow::compute::ExecBatch& batch) {
    const auto bsize = batch.length;

    const auto& avec1 = MakeVectorFromArrayDatum<ui64>(batch.values[0], bsize);
    const auto& avec2 = MakeVectorFromArrayDatum<i64>(batch.values[1], bsize);

    for (auto i = 0; i < bsize; i++) {
        result.push_back(std::make_tuple(avec1[i], avec2[i]));
    }
}

TVector<std::tuple<ui64, i64>> CanonBatches(const TVector<std::tuple<ui64, i64>>& input) {
    auto result = input;
    Sort(result);
    return result;
}

TVector<std::tuple<ui64, i64>> CanonLiteralBatches(const TVector<arrow::compute::ExecBatch>& batches) {
    TVector<std::tuple<ui64, i64>> data;
    for (const auto& batch : batches) {
        AddBatch(data, batch);
    }

    return CanonBatches(data);
}

using TExecBatchStreamImpl = TVectorStream<arrow::compute::ExecBatch>;
struct TExecBatchConsumerImpl: public TVectorConsumer<arrow::compute::ExecBatch, std::tuple<ui64, i64>> {
public:
    explicit TExecBatchConsumerImpl(TVector<std::tuple<ui64, i64>>& output)
        : TVectorConsumer(output, &AddBatch)
    {
    }
};

template <bool PullList>
auto MakeChainedProgram(ETestBlockMode mode) {
    using namespace NYql::NPureCalc;
    auto columns = NYT::TNode::CreateList();
    for (const auto& [name, type] : {std::pair{"uint64", "Uint64"}, std::pair{"int64", "Int64"}}) {
        columns.Add(NYT::TNode::CreateList().Add(name).Add(NYT::TNode::CreateList().Add("DataType").Add(type)));
    }
    const auto schema = NYT::TNode::CreateList().Add("StructType").Add(columns);
    auto factory = MakeProgramFactory(TestOptions(mode));
    if constexpr (PullList) {
        return factory->MakePullListProgram(TArrowInputSpec({schema}), TArrowOutputSpec(schema, /*untrackBatches=*/true), "SELECT uint64 + 1 AS uint64, int64 FROM Input", ETranslationMode::SQL);
    } else {
        return factory->MakePullStreamProgram(TArrowInputSpec({schema}), TArrowOutputSpec(schema, /*untrackBatches=*/true), "SELECT uint64 + 1 AS uint64, int64 FROM Input", ETranslationMode::SQL);
    }
}

TVector<arrow::compute::ExecBatch> RetainBatches(
    NYql::NPureCalc::IStream<arrow::compute::ExecBatch*>& stream,
    ui32 fetchLimit, TVector<std::tuple<ui64, i64>>& expected) {
    TVector<arrow::compute::ExecBatch> retained;
    for (ui32 index = 0; index < fetchLimit; ++index) {
        auto* batch = stream.Fetch();
        if (!batch) {
            break;
        }
        AddBatch(expected, *batch);
        retained.push_back(*batch);
    }
    return retained;
}

template <bool PullList>
void CheckChainedLifetime(ETestBlockMode mode) {
    auto first = MakeChainedProgram<PullList>(mode);
    auto second = MakeChainedProgram<PullList>(mode);
    for (const ui64 size : {0, 1, 9}) {
        for (const ui32 fetchLimit : {0, 1, 3}) {
            TVector<arrow::compute::ExecBatch> batches{MakeBatch(size, 19), MakeBatch(size, 23)};
            TVector<std::tuple<ui64, i64>> expected;
            TVector<arrow::compute::ExecBatch> retained;
            {
                auto input = MakeHolder<TExecBatchStreamImpl>(batches);
                auto output = second->Apply(first->Apply(std::move(input)));
                retained = RetainBatches(*output, fetchLimit, expected);
            }
            UNIT_ASSERT_EQUAL(CanonLiteralBatches(retained), CanonBatches(expected));
            if (fetchLimit == 3) {
                UNIT_ASSERT_EQUAL(CanonBatches(expected), CanonLiteralBatches({MakeBatch(size, 19, 3), MakeBatch(size, 23, 3)}));
            }
        }
    }
    auto empty = second->Apply(first->Apply(MakeHolder<TExecBatchStreamImpl>(TVector<arrow::compute::ExecBatch>{})));
    UNIT_ASSERT(!empty->Fetch());
}

} // namespace

Y_UNIT_TEST_SUITE(TestSimplePullListArrowIO) {

Y_UNIT_TEST(ChunkedDatumAbiRoundTrip) {
    for (const size_t count : {0, 1, 16}) {
        std::vector<std::shared_ptr<arrow::Array>> chunks;
        chunks.reserve(count);
        for (size_t index = 0; index < count; ++index) {
            chunks.push_back(MakeArrayDatumFromVector<arrow::Int64Builder>({static_cast<i64>(index)}, {true}).make_array());
        }
        const auto original = ARROW_RESULT(arrow::ChunkedArray::Make(chunks, arrow::int64()));
        NYql::NPureCalc::NAbi::TArrowDatum exported{arrow::Datum(original)};
        UNIT_ASSERT_VALUES_EQUAL(exported.Get()->ChunkCount, count);
        const auto imported = NYql::NPureCalc::NAbi::ImportArrowDatum(*exported.Get());
        UNIT_ASSERT(imported.chunked_array()->Equals(*original));
    }
}
Y_UNIT_TEST_BLOCKS(TestSingleInput) {
    using namespace NYql::NPureCalc;

    TVector<TString> fields = {"uint64", "int64"};
    auto schema = NYql::NPureCalc::NPrivate::GetSchema(fields);

    auto factory = MakeProgramFactory(TestOptions(BlockEngineMode));

    try {
        auto program = factory->MakePullListProgram(
            TArrowInputSpec({schema}),
            TArrowOutputSpec(schema),
            "SELECT * FROM Input",
            ETranslationMode::SQL);

        const TVector<arrow::compute::ExecBatch> input({MakeBatch(9, 19)});
        const auto canonInput = CanonLiteralBatches(input);
        TExecBatchStreamImpl items(input);

        auto stream = program->Apply(&items);

        TVector<std::tuple<ui64, i64>> output;
        while (arrow::compute::ExecBatch* batch = stream->Fetch()) {
            AddBatch(output, *batch);
        }
        const auto canonOutput = CanonBatches(output);
        UNIT_ASSERT_EQUAL(canonInput, canonOutput);
    } catch (const TCompileError& error) {
        UNIT_FAIL(error.GetIssues());
    }
}

Y_UNIT_TEST_BLOCKS(TestMultiInput) {
    using namespace NYql::NPureCalc;

    TVector<TString> fields = {"uint64", "int64"};
    auto schema = NYql::NPureCalc::NPrivate::GetSchema(fields);

    auto factory = MakeProgramFactory(TestOptions(BlockEngineMode));

    try {
        auto program = factory->MakePullListProgram(
            TArrowInputSpec({schema, schema}),
            TArrowOutputSpec(schema),
            R"(
                    SELECT * FROM Input0
                    UNION ALL
                    SELECT * FROM Input1
                )",
            ETranslationMode::SQL);

        TVector<arrow::compute::ExecBatch> inputs = {
            MakeBatch(9, 19),
            MakeBatch(7, 17)};
        const auto canonInputs = CanonLiteralBatches(inputs);

        TExecBatchStreamImpl items0({inputs[0]});
        TExecBatchStreamImpl items1({inputs[1]});

        const TVector<IStream<arrow::compute::ExecBatch*>*> items({&items0, &items1});

        auto stream = program->Apply(items);

        TVector<std::tuple<ui64, i64>> output;
        while (arrow::compute::ExecBatch* batch = stream->Fetch()) {
            AddBatch(output, *batch);
        }
        const auto canonOutput = CanonBatches(output);
        UNIT_ASSERT_EQUAL(canonInputs, canonOutput);
    } catch (const TCompileError& error) {
        UNIT_FAIL(error.GetIssues());
    }
}
} // Y_UNIT_TEST_SUITE(TestSimplePullListArrowIO)

Y_UNIT_TEST_SUITE(TestMorePullListArrowIO) {
Y_UNIT_TEST_BLOCKS(TestInc) {
    using namespace NYql::NPureCalc;

    TVector<TString> fields = {"uint64", "int64"};
    auto schema = NYql::NPureCalc::NPrivate::GetSchema(fields);

    auto factory = MakeProgramFactory(TestOptions(BlockEngineMode));

    try {
        auto program = factory->MakePullListProgram(
            TArrowInputSpec({schema}),
            TArrowOutputSpec(schema),
            R"(SELECT
                    uint64 + 1 as uint64,
                    int64  - 2  as int64,
                FROM Input)",
            ETranslationMode::SQL);

        const TVector<arrow::compute::ExecBatch> input({MakeBatch(9, 19)});
        const auto canonInput = CanonLiteralBatches(input);
        TExecBatchStreamImpl items(input);

        auto stream = program->Apply(&items);

        TVector<std::tuple<ui64, i64>> output;
        while (arrow::compute::ExecBatch* batch = stream->Fetch()) {
            AddBatch(output, *batch);
        }
        const auto canonOutput = CanonBatches(output);
        const TVector<arrow::compute::ExecBatch> check({MakeBatch(9, 17, 2)});
        const auto canonCheck = CanonLiteralBatches(check);
        UNIT_ASSERT_EQUAL(canonCheck, canonOutput);
    } catch (const TCompileError& error) {
        UNIT_FAIL(error.GetIssues());
    }
}
} // Y_UNIT_TEST_SUITE(TestMorePullListArrowIO)

Y_UNIT_TEST_SUITE(TestSimplePullStreamArrowIO) {
Y_UNIT_TEST_BLOCKS(TestSingleInput) {
    using namespace NYql::NPureCalc;

    TVector<TString> fields = {"uint64", "int64"};
    auto schema = NYql::NPureCalc::NPrivate::GetSchema(fields);

    auto factory = MakeProgramFactory(TestOptions(BlockEngineMode));

    try {
        auto program = factory->MakePullStreamProgram(
            TArrowInputSpec({schema}),
            TArrowOutputSpec(schema),
            "SELECT * FROM Input",
            ETranslationMode::SQL);

        const TVector<arrow::compute::ExecBatch> input({MakeBatch(9, 19)});
        const auto canonInput = CanonLiteralBatches(input);
        TExecBatchStreamImpl items(input);

        auto stream = program->Apply(&items);

        TVector<std::tuple<ui64, i64>> output;
        while (arrow::compute::ExecBatch* batch = stream->Fetch()) {
            AddBatch(output, *batch);
        }

        const auto canonOutput = CanonBatches(output);
        UNIT_ASSERT_EQUAL(canonInput, canonOutput);
    } catch (const TCompileError& error) {
        UNIT_FAIL(error.GetIssues());
    }
}
} // Y_UNIT_TEST_SUITE(TestSimplePullStreamArrowIO)

Y_UNIT_TEST_SUITE(TestMorePullStreamArrowIO) {
Y_UNIT_TEST_BLOCKS(TestInc) {
    using namespace NYql::NPureCalc;

    TVector<TString> fields = {"uint64", "int64"};
    auto schema = NYql::NPureCalc::NPrivate::GetSchema(fields);

    auto factory = MakeProgramFactory(TestOptions(BlockEngineMode));

    try {
        auto program = factory->MakePullStreamProgram(
            TArrowInputSpec({schema}),
            TArrowOutputSpec(schema),
            R"(SELECT
                    uint64 + 1 as uint64,
                    int64  - 2  as int64,
                FROM Input)",
            ETranslationMode::SQL);

        const TVector<arrow::compute::ExecBatch> input({MakeBatch(9, 19)});
        const auto canonInput = CanonLiteralBatches(input);
        TExecBatchStreamImpl items(input);

        auto stream = program->Apply(&items);

        TVector<std::tuple<ui64, i64>> output;
        while (arrow::compute::ExecBatch* batch = stream->Fetch()) {
            AddBatch(output, *batch);
        }

        const auto canonOutput = CanonBatches(output);
        const TVector<arrow::compute::ExecBatch> check({MakeBatch(9, 17, 2)});
        const auto canonCheck = CanonLiteralBatches(check);
        UNIT_ASSERT_EQUAL(canonCheck, canonOutput);
    } catch (const TCompileError& error) {
        UNIT_FAIL(error.GetIssues());
    }
}
} // Y_UNIT_TEST_SUITE(TestMorePullStreamArrowIO)

Y_UNIT_TEST_SUITE(TestPushStreamArrowIO) {
Y_UNIT_TEST_BLOCKS(TestAllColumns) {
    using namespace NYql::NPureCalc;

    TVector<TString> fields = {"uint64", "int64"};
    auto schema = NYql::NPureCalc::NPrivate::GetSchema(fields);

    auto factory = MakeProgramFactory(TestOptions(BlockEngineMode));

    try {
        auto program = factory->MakePushStreamProgram(
            TArrowInputSpec({schema}),
            TArrowOutputSpec(schema),
            "SELECT * FROM Input",
            ETranslationMode::SQL);

        arrow::compute::ExecBatch input = MakeBatch(9, 19);
        const auto canonInput = CanonLiteralBatches({input});
        TVector<std::tuple<ui64, i64>> output;

        auto consumer = program->Apply(MakeHolder<TExecBatchConsumerImpl>(output));

        auto emptyBatch = MakeBatch(0, 0);
        UNIT_ASSERT_NO_EXCEPTION([&]() { consumer->OnObject(&emptyBatch); }());
        UNIT_ASSERT_NO_EXCEPTION([&]() { consumer->OnObject(&input); }());
        UNIT_ASSERT_NO_EXCEPTION([&]() { consumer->OnObject(&emptyBatch); }());
        UNIT_ASSERT_NO_EXCEPTION([&]() { consumer->OnFinish(); }());

        const auto canonOutput = CanonBatches(output);
        UNIT_ASSERT_EQUAL(canonInput, canonOutput);
    } catch (const TCompileError& error) {
        UNIT_FAIL(error.GetIssues());
    }
}
} // Y_UNIT_TEST_SUITE(TestPushStreamArrowIO)

Y_UNIT_TEST_SUITE(TestMorePushStreamArrowIO) {
Y_UNIT_TEST_BLOCKS(TestInc) {
    using namespace NYql::NPureCalc;

    TVector<TString> fields = {"uint64", "int64"};
    auto schema = NYql::NPureCalc::NPrivate::GetSchema(fields);

    auto factory = MakeProgramFactory(TestOptions(BlockEngineMode));

    try {
        auto program = factory->MakePushStreamProgram(
            TArrowInputSpec({schema}),
            TArrowOutputSpec(schema),
            R"(SELECT
                    uint64 + 1 as uint64,
                    int64  - 2  as int64,
                FROM Input)",
            ETranslationMode::SQL);

        arrow::compute::ExecBatch input = MakeBatch(9, 19);
        const auto canonInput = CanonLiteralBatches({input});
        TVector<std::tuple<ui64, i64>> output;

        auto consumer = program->Apply(MakeHolder<TExecBatchConsumerImpl>(output));

        auto emptyBatch = MakeBatch(0, 0);
        UNIT_ASSERT_NO_EXCEPTION([&]() { consumer->OnObject(&emptyBatch); }());
        UNIT_ASSERT_NO_EXCEPTION([&]() { consumer->OnObject(&input); }());
        UNIT_ASSERT_NO_EXCEPTION([&]() { consumer->OnObject(&emptyBatch); }());
        UNIT_ASSERT_NO_EXCEPTION([&]() { consumer->OnFinish(); }());

        const auto canonOutput = CanonBatches(output);
        const TVector<arrow::compute::ExecBatch> check({MakeBatch(9, 17, 2)});
        const auto canonCheck = CanonLiteralBatches(check);
        UNIT_ASSERT_EQUAL(canonCheck, canonOutput);
    } catch (const TCompileError& error) {
        UNIT_FAIL(error.GetIssues());
    }
}
} // Y_UNIT_TEST_SUITE(TestMorePushStreamArrowIO)

Y_UNIT_TEST_SUITE(TestArrowLifetime) {
Y_UNIT_TEST_BLOCKS(TestChainedPullList) {
    CheckChainedLifetime<true>(BlockEngineMode);
}
Y_UNIT_TEST_BLOCKS(TestChainedPullStream) {
    CheckChainedLifetime<false>(BlockEngineMode);
}
} // Y_UNIT_TEST_SUITE(TestArrowLifetime)
