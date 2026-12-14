#include <ydb/core/persqueue/pqtablet/partition/key_range_partition_key.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>

#include <library/cpp/testing/gtest/gtest.h>

using namespace NKikimr;
using namespace NKikimr::NPQ;

namespace {

const NPg::ITypeDesc* GetPgNumericTypeDesc() {
    return NPg::TypeDescFromPgTypeName("pgnumeric");
}

TString MakeKey(const TCell& cell) {
    const TVector<TCell> cells = {cell};
    return TSerializedCellVec::Serialize(cells);
}

TString MakePgKey(const TString& binary) {
    return MakeKey(TCell(binary.data(), binary.size()));
}

TString MakePgNumericKey(const TString& text) {
    const auto binary = NPg::PgNativeBinaryFromNativeText(text, GetPgNumericTypeDesc());
    Y_ENSURE(!binary.Error, *binary.Error);
    return MakePgKey(binary.Str);
}

} // anonymous

TEST(TKeyRangePartitionKeyTest, ShouldParseKeyWhenPgValueIsValid) {
    // given
    const TVector<NScheme::TTypeInfo> keyTypes = {NScheme::TTypeInfo(GetPgNumericTypeDesc())};
    const auto key = MakePgNumericKey("5");

    // when
    const auto partitionKey = TKeyRangePartitionKey::Parse(key, keyTypes);

    // then
    ASSERT_TRUE(partitionKey.has_value());
    EXPECT_EQ(partitionKey->GetBuffer(), key);
}

TEST(TKeyRangePartitionKeyTest, ShouldParseKeyWhenPgValueIsNull) {
    // given
    const TVector<NScheme::TTypeInfo> keyTypes = {NScheme::TTypeInfo(GetPgNumericTypeDesc())};
    const auto key = MakeKey(TCell());

    // when
    const auto partitionKey = TKeyRangePartitionKey::Parse(key, keyTypes);

    // then
    ASSERT_TRUE(partitionKey.has_value());
    EXPECT_TRUE(partitionKey->GetCells()[0].IsNull());
}

TEST(TKeyRangePartitionKeyTest, ShouldNotParseKeyWhenPgValueIsMalformed) {
    // given
    const TVector<NScheme::TTypeInfo> keyTypes = {NScheme::TTypeInfo(GetPgNumericTypeDesc())};
    const auto key = MakePgKey("\xff\xff\xff");

    // when
    const auto partitionKey = TKeyRangePartitionKey::Parse(key, keyTypes);

    // then
    EXPECT_FALSE(partitionKey.has_value());
}
