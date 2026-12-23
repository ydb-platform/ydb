#include "mkql_counting_test_stream.h"
#include "mkql_program_builder_test_utils.h"

#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_string_util.h>

#include <util/string/cast.h>

namespace NKikimr::NMiniKQL::NTest {

TType* MakeCountingStreamType(TProgramBuilder& builder) {
    return builder.NewStreamType(builder.NewTupleType({ConvertToMinikqlType<ui32>(builder), ConvertToMinikqlType<TStringBuf>(builder)}));
}

TCountingStream::TCountingStream(const THolderFactory& factory, ui32 rowCount)
    : TComputationValue(&factory.GetMemInfo())
    , Rows_(Reserve(rowCount))
{
    constexpr size_t TextRepeats = 5;
    for (ui32 index = 0; index < rowCount; ++index) {
        const ui32 key = index + 1;
        NUdf::TUnboxedValue* fields = nullptr;
        Rows_.push_back(factory.CreateDirectArrayHolder(2, fields));
        fields[0] = NUdf::TUnboxedValuePod(key);
        fields[1] = MakeString(ToString(key) * TextRepeats);
    }
}

NUdf::EFetchStatus TCountingStream::Fetch(NUdf::TUnboxedValue& result) {
    const auto index = FetchCount_++;
    if (index >= Rows_.size()) {
        return NUdf::EFetchStatus::Finish;
    }
    result = Rows_[index];
    return NUdf::EFetchStatus::Ok;
}

} // namespace NKikimr::NMiniKQL::NTest
