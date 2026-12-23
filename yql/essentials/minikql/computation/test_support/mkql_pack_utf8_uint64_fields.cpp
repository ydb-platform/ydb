#include "mkql_pack_utf8_uint64_fields.h"

#include <yql/essentials/minikql/mkql_string_util.h>

namespace NKikimr::NMiniKQL::NTest {

TVector<TType*> MakeUtf8AndUint64FieldTypes(TProgramBuilder& builder) {
    auto* text = builder.NewDataType(NUdf::TDataType<NUdf::TUtf8>::Id);
    auto* integer = builder.NewDataType(NUdf::TDataType<ui64>::Id);
    auto* optionalText = builder.NewOptionalType(text);
    auto* optionalInteger = builder.NewOptionalType(integer);
    return {text, optionalText, optionalText, integer, optionalInteger, optionalInteger};
}

TUnboxedValueVector MakeUtf8AndUint64FieldValues() {
    constexpr ui64 IntegerField = 12'345;
    TUnboxedValueVector values;
    values.emplace_back(MakeString("01234567890123456789"));
    values.emplace_back(MakeString("01234567890"));
    values.emplace_back(NUdf::TUnboxedValuePod());
    values.emplace_back(NUdf::TUnboxedValuePod(IntegerField));
    values.emplace_back(NUdf::TUnboxedValuePod());
    values.emplace_back(NUdf::TUnboxedValuePod(IntegerField));
    return values;
}

} // namespace NKikimr::NMiniKQL::NTest
