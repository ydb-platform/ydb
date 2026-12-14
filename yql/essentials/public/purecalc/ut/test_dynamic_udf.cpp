#include <yql/essentials/public/purecalc/purecalc.h>
#include <yql/essentials/public/purecalc/io_specs/protobuf/spec.h>
#include <yql/essentials/public/purecalc/helpers/stream/stream_from_vector.h>
#include <yql/essentials/public/purecalc/ut/protos/test_structs.pb.h>
#include <library/cpp/testing/common/env.h>
#include <library/cpp/testing/unittest/registar.h>

Y_UNIT_TEST_SUITE(TestDynamicUdf) {
Y_UNIT_TEST(LoadFromDirectory) {
    using namespace NYql::NPureCalc;
    TProgramFactoryOptions options;
    options.UdfsDir = BinaryPath("yql/essentials/udfs/common/math/impl");
    auto factory = MakeProgramFactory(options);
    auto program = factory->MakePullStreamProgram(
        TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(),
        TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(),
        "SELECT CAST(Math::Sqrt(CAST(X AS Double)) AS Int32) ?? 0 AS X FROM Input");
    TVector<NPureCalcProto::TSimpleMessage> input(3);
    input[0].SetX(0);
    input[1].SetX(4);
    input[2].SetX(81);
    auto output = program->Apply(StreamFromVector(std::move(input)));
    for (const int expected : {0, 2, 9}) {
        const auto* row = output->Fetch();
        UNIT_ASSERT(row);
        UNIT_ASSERT_VALUES_EQUAL(row->GetX(), expected);
    }
    UNIT_ASSERT(!output->Fetch());
}
} // Y_UNIT_TEST_SUITE(TestDynamicUdf)
