#pragma once

#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>
#include <yql/essentials/public/udf/udf_value.h>

#include <util/generic/vector.h>
#include <util/system/types.h>

namespace NKikimr::NMiniKQL {
class THolderFactory;
class TProgramBuilder;
class TType;
} // namespace NKikimr::NMiniKQL

namespace NKikimr::NMiniKQL::NTest {

TType* MakeCountingStreamType(TProgramBuilder& builder);

class TCountingStream final: public TComputationValue<TCountingStream> {
public:
    TCountingStream(const THolderFactory& factory, ui32 rowCount);

    void Rewind() {
        FetchCount_ = 0;
    }

    ui64 GetFetchCount() const {
        return FetchCount_;
    }

private:
    NUdf::EFetchStatus Fetch(NUdf::TUnboxedValue& result) override;

    TVector<NUdf::TUnboxedValue> Rows_;
    ui64 FetchCount_ = 0;
};

} // namespace NKikimr::NMiniKQL::NTest
