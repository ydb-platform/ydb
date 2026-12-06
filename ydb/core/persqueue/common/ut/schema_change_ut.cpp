#include <ydb/core/persqueue/common/schema_change.h>
#include <ydb/core/protos/pqconfig.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NPQ {

Y_UNIT_TEST_SUITE(TSchemaChangeInfoTest) {

Y_UNIT_TEST(ParseAndSerializeRoundTrip) {
    NKikimrPQ::TSchemaChangeInfo proto;
    proto.SetStep(7);
    proto.SetTxId(9);
    proto.SetData("schema");
    proto.SetSeqNo(17);

    const TSchemaChangeInfo parsed = TSchemaChangeInfo::Parse(proto);
    UNIT_ASSERT_VALUES_EQUAL(parsed.Version.Step, 7u);
    UNIT_ASSERT_VALUES_EQUAL(parsed.Version.TxId, 9u);
    UNIT_ASSERT_VALUES_EQUAL(parsed.Data, "schema");
    UNIT_ASSERT_VALUES_EQUAL(parsed.SeqNo, 17u);

    NKikimrPQ::TSchemaChangeInfo out;
    parsed.Serialize(out);
    UNIT_ASSERT_VALUES_EQUAL(out.GetStep(), 7u);
    UNIT_ASSERT_VALUES_EQUAL(out.GetTxId(), 9u);
    UNIT_ASSERT_VALUES_EQUAL(out.GetData(), "schema");
    UNIT_ASSERT_VALUES_EQUAL(out.GetSeqNo(), 17u);
}

} // Y_UNIT_TEST_SUITE(TSchemaChangeInfoTest)

} // namespace NKikimr::NPQ
