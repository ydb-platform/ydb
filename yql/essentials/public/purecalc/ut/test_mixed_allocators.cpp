#include <library/cpp/testing/unittest/registar.h>

#include <yql/essentials/public/purecalc/io_specs/protobuf/spec.h>
#include <yql/essentials/public/purecalc/ut/protos/test_structs.pb.h>
#include <yql/essentials/public/purecalc/ut/empty_stream.h>
#include <yql/essentials/public/udf/service/dispatch/udf_service_dispatch.h>
#include <yql/essentials/public/udf/udf_registrator.h>

#include <util/generic/scope.h>

#include <utility>

using namespace NYql::NPureCalc;

namespace {

// TODO(YQL-20095): Explore real problem to fix this.
// NOLINTNEXTLINE(bugprone-exception-escape)
class TStatelessInputSpec: public TInputSpecBase {
public:
    TStatelessInputSpec()
        : Schemas_({NYT::TNode::CreateList()
                        .Add("StructType")
                        .Add(NYT::TNode::CreateList()
                                 .Add(NYT::TNode::CreateList()
                                          .Add("InputValue")
                                          .Add(NYT::TNode::CreateList()
                                                   .Add("DataType")
                                                   .Add("Utf8"))))})
    {};

    const TVector<NYT::TNode>& GetSchemas() const override {
        return Schemas_;
    }

private:
    const TVector<NYT::TNode> Schemas_;
};

class TStatelessInputConsumer: public IConsumer<const NYql::NUdf::TUnboxedValue&> {
public:
    explicit TStatelessInputConsumer(TWorkerHolder<IPushStreamWorker> worker)
        : Worker_(std::move(worker))
    {
    }

    void OnObject(const NYql::NUdf::TUnboxedValue& value) override {
        {
            auto guard = Worker_->BindAllocator();
            NYql::NUdf::TUnboxedValue* items = nullptr;
            NYql::NUdf::TUnboxedValue result = Worker_->GetValueBuilder()->NewArray(ui32(1), items);

            items[0] = value;

            Worker_->Push(std::move(result));

            // Clear graph after each object because
            // values allocated on another allocator and should be released
            Worker_->Invalidate();
        }
    }

    void OnFinish() override {
        {
            auto guard = Worker_->BindAllocator();
            Worker_->OnFinish();
        }
    }

private:
    TWorkerHolder<IPushStreamWorker> Worker_;
};

class TAllocatorOutputSpec: public TOutputSpecBase {
public:
    const NYT::TNode& GetSchema() const override {
        static const auto Schema = NYT::TNode::CreateEntity();
        return Schema;
    }
};

class TStatelessConsumer: public IConsumer<NPureCalcProto::TStringMessage*> {
    const TString ExpectedData_;
    const ui64 ExpectedRows_;
    ui64 RowId_ = 0;

public:
    TStatelessConsumer(TString expectedData, ui64 expectedRows)
        : ExpectedData_(std::move(expectedData))
        , ExpectedRows_(expectedRows)
    {
    }

    void OnObject(NPureCalcProto::TStringMessage* message) override {
        UNIT_ASSERT_VALUES_EQUAL_C(ExpectedData_, message->GetX(), RowId_);
        RowId_++;
    }

    void OnFinish() override {
        UNIT_ASSERT_VALUES_EQUAL(ExpectedRows_, RowId_);
    }
};
} // namespace

template <>
struct TInputSpecTraits<TStatelessInputSpec> {
    static constexpr bool IsPartial = false;
    static constexpr bool SupportPushStreamMode = true;

    using TConsumerType = THolder<IConsumer<const NYql::NUdf::TUnboxedValue&>>;

    static TConsumerType MakeConsumer(const TStatelessInputSpec&, TWorkerHolder<IPushStreamWorker> worker) {
        return MakeHolder<TStatelessInputConsumer>(std::move(worker));
    }
};

template <>
struct TOutputSpecTraits<TAllocatorOutputSpec> {
    static constexpr bool IsPartial = false;
    static constexpr bool SupportPullListMode = true;
    using TPullListReturnType = TWorkerHolder<IPullListWorker>;

    static TPullListReturnType ConvertPullListWorkerToOutputType(const TAllocatorOutputSpec&, TPullListReturnType worker) {
        return worker;
    }
};

Y_UNIT_TEST_SUITE(TestMixedAllocators) {
Y_UNIT_TEST(UdfServiceSymbolsFollowWorkerAllocator) {
    const auto factory = MakeProgramFactory();
    const auto program = factory->MakePullListProgram(
        TProtobufInputSpec<NPureCalcProto::TStringMessage>(), TAllocatorOutputSpec(), "SELECT X FROM Input");
    const auto worker = program->Apply(EmptyStream<NPureCalcProto::TStringMessage*>());
    const auto nestedWorker = program->Apply(EmptyStream<NPureCalcProto::TStringMessage*>());
    const NYql::NUdf::TStaticSymbols hostSymbols{};
    const auto* previous = YqlUdfExchangeThreadSymbols(&hostSymbols);
    Y_DEFER {
        YqlUdfExchangeThreadSymbols(previous);
    };
    {
        auto guard = worker->BindAllocator();
        const auto* workerSymbols = YqlUdfGetSymbols();
        UNIT_ASSERT(workerSymbols);
        UNIT_ASSERT(workerSymbols != &hostSymbols);
        UNIT_ASSERT(workerSymbols->UdfAllocateWithSizeFunc);
        {
            auto nestedGuard = worker->BindAllocator();
            UNIT_ASSERT_VALUES_EQUAL(YqlUdfGetSymbols(), workerSymbols);
        }
        {
            const auto nestedSymbols = *workerSymbols;
            NYql::NUdf::TScopedUdfServiceSymbols symbolsGuard(&YqlUdfExchangeThreadSymbols, &nestedSymbols);
            {
                auto nestedGuard = nestedWorker->BindAllocator();
                UNIT_ASSERT_VALUES_EQUAL(YqlUdfGetSymbols(), workerSymbols);
            }
            UNIT_ASSERT_VALUES_EQUAL(YqlUdfGetSymbols(), &nestedSymbols);
        }
        UNIT_ASSERT_VALUES_EQUAL(YqlUdfGetSymbols(), workerSymbols);
    }
    UNIT_ASSERT_VALUES_EQUAL(YqlUdfGetSymbols(), &hostSymbols);
}

Y_UNIT_TEST(TestPushStream) {
    const auto targetString = "large string >= 14 bytes";
    const auto factory = MakeProgramFactory();
    const auto sql = TStringBuilder() << "SELECT InputValue AS X FROM Input WHERE InputValue = \"" << targetString << "\";";

    const auto program = factory->MakePushStreamProgram(
        TStatelessInputSpec(),
        TProtobufOutputSpec<NPureCalcProto::TStringMessage>(),
        sql);

    const ui64 numberRows = 5;
    const auto inputConsumer = program->Apply(MakeHolder<TStatelessConsumer>(targetString, numberRows));
    const auto donorProgram = factory->MakePullListProgram(
        TProtobufInputSpec<NPureCalcProto::TStringMessage>(), TAllocatorOutputSpec(), "SELECT X FROM Input");
    const auto donor = donorProgram->Apply(EmptyStream<NPureCalcProto::TStringMessage*>());

    const auto pushString = [&](TString inputValue) {
        NYql::NUdf::TUnboxedValue stringValue;
        {
            auto guard = donor->BindAllocator();
            stringValue = donor->GetValueBuilder()->NewString(NYql::NUdf::TStringRef(inputValue.data(), inputValue.size()));
        }
        const auto originalRefs = stringValue.LockRef();

        inputConsumer->OnObject(stringValue);

        {
            auto guard = donor->BindAllocator();
            stringValue.UnlockRef(originalRefs);
            stringValue.Clear();
        }
    };

    for (ui64 i = 0; i < numberRows; ++i) {
        pushString(targetString);
        pushString("another large string >= 14 bytes");
    }
    inputConsumer->OnFinish();
}
} // Y_UNIT_TEST_SUITE(TestMixedAllocators)
