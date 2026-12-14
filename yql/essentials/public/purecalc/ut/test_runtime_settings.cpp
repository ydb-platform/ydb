#include <yql/essentials/public/purecalc/purecalc.h>
#include <yql/essentials/public/purecalc/io_specs/protobuf/spec.h>
#include <yql/essentials/public/purecalc/ut/protos/test_structs.pb.h>
#include <yql/essentials/public/purecalc/ut/empty_stream.h>

#include <library/cpp/testing/unittest/registar.h>

namespace {

class TWorkerHolderOutputSpec: public NYql::NPureCalc::TOutputSpecBase {
public:
    const NYT::TNode& GetSchema() const override {
        static const NYT::TNode Entity = NYT::TNode::CreateEntity();
        return Entity;
    }
};

} // namespace

template <>
struct NYql::NPureCalc::TOutputSpecTraits<TWorkerHolderOutputSpec> {
    static const constexpr bool IsPartial = false;
    static const constexpr bool SupportPullListMode = true;

    using TPullListReturnType = const void*;

    static TPullListReturnType ConvertPullListWorkerToOutputType(
        const TWorkerHolderOutputSpec&,
        NYql::NPureCalc::TWorkerHolder<NYql::NPureCalc::IPullListWorker> worker)
    {
        return worker->RuntimeSettings;
    }
};

Y_UNIT_TEST_SUITE(TestRuntimeSettings) {

Y_UNIT_TEST(DefaultRuntimeSettings) {
    using namespace NYql::NPureCalc;

    auto factory = MakeProgramFactory();

    auto program = factory->MakePullListProgram(
        TProtobufInputSpec<NPureCalcProto::TStringMessage>(),
        TWorkerHolderOutputSpec(),
        "SELECT X FROM Input",
        ETranslationMode::SQL);

    auto otherFactory = MakeProgramFactory();
    auto otherProgram = otherFactory->MakePullListProgram(
        TProtobufInputSpec<NPureCalcProto::TStringMessage>(),
        TWorkerHolderOutputSpec(), "SELECT X FROM Input");
    const auto* settings = program->Apply(EmptyStream<NPureCalcProto::TStringMessage*>());
    UNIT_ASSERT(settings);
    UNIT_ASSERT_EQUAL(settings, otherProgram->Apply(EmptyStream<NPureCalcProto::TStringMessage*>()));
}

} // Y_UNIT_TEST_SUITE(TestRuntimeSettings)
