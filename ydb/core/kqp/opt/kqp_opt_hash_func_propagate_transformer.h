#pragma once

#include <util/generic/ptr.h>

namespace NYql {

struct TKikimrConfiguration;
class IGraphTransformer;

} // namespace NYql

namespace NKikimr::NKqp {

TAutoPtr<NYql::IGraphTransformer> CreateKqpTxsHashFuncPropagateTransformer(
    const TIntrusivePtr<NYql::TKikimrConfiguration>& config
);

} // namespace NKikimr::NKqp
