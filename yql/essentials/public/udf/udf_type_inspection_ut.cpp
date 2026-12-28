#include "udf_type_inspection.h"

#include <yql/essentials/minikql/mkql_type_builder.h>
#include <library/cpp/testing/unittest/registar.h>

#include <type_traits>

namespace {

void CheckMemberLookup(const TVector<TString>& names, const TVector<TString>& missingNames) {
    NKikimr::NMiniKQL::TScopedAlloc allocator(__LOCATION__);
    NKikimr::NMiniKQL::TTypeEnvironment environment(allocator);
    NKikimr::NMiniKQL::TTypeInfoHelper helper;
    auto* memberType = environment.GetUi64Lazy();
    TVector<std::pair<TString, NKikimr::NMiniKQL::TType*>> members;
    for (const auto& name : names) {
        members.emplace_back(name, memberType);
    }
    const auto* structure = NKikimr::NMiniKQL::TStructType::Create(members.data(), members.size(), environment);
    const NYql::NUdf::TStructTypeInspector inspector(helper, structure);
    UNIT_ASSERT(inspector);
    UNIT_ASSERT_VALUES_EQUAL(inspector.GetMembersCount(), names.size());
    static_assert(std::is_same_v<decltype(inspector.GetMemberNames()), const NYql::NUdf::TStringRef*>);
    for (ui32 index = 0; index < names.size(); ++index) {
        UNIT_ASSERT(inspector.GetMemberNames()[index] == NYql::NUdf::TStringRef(names[index]));
        UNIT_ASSERT_VALUES_EQUAL(inspector.GetMemberIndex(names[index]), index);
        UNIT_ASSERT(inspector.GetMemberType(index) == memberType);
    }
    for (const auto& name : missingNames) {
        UNIT_ASSERT_VALUES_EQUAL(inspector.GetMemberIndex(name), Max<ui32>());
    }
}

} // namespace

Y_UNIT_TEST_SUITE(TUdfTypeInspection) {
Y_UNIT_TEST(EmptyStructMemberLookup) {
    CheckMemberLookup({}, {"", "a"});
}

Y_UNIT_TEST(SingleStructMemberLookup) {
    CheckMemberLookup({"a"}, {"", "A", "aa", "b"});
}

Y_UNIT_TEST(StructMemberLookup) {
    CheckMemberLookup(
        {"A", "a", TString("a\0", 2), "aa", "ab", "b", "z", "\x80", "\xff"},
        {"", "0", "B", TString("a\0x", 3), "aaa", "ac", "zz", "\x81", "\xffx"});
}
} // Y_UNIT_TEST_SUITE(TUdfTypeInspection)
