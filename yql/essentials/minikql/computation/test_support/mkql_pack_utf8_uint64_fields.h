#pragma once

#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_program_builder.h>

#include <util/generic/vector.h>

namespace NKikimr::NMiniKQL::NTest {

// Each type has one required field and two optional fields, one set and one empty.
TVector<TType*> MakeUtf8AndUint64FieldTypes(TProgramBuilder& builder);
TUnboxedValueVector MakeUtf8AndUint64FieldValues();

} // namespace NKikimr::NMiniKQL::NTest
