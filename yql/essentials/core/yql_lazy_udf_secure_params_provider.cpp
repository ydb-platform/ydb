#include "yql_lazy_udf_secure_params_provider.h"

#include <util/generic/hash_set.h>
#include <util/generic/string.h>

namespace NYql {
namespace {

class TLazyUdfSecureParamsProvider final: public NUdf::ISecureParamsProvider {
public:
    explicit TLazyUdfSecureParamsProvider(const TTypeAnnotationContext& types)
        : Types_(types)
    {
    }

    bool GetSecureParam(NUdf::TStringRef key, NUdf::TStringRef& value) const override {
        auto token = Types_.ResolveToken(TStringBuf(key));
        if (!token) {
            return false;
        }

        // Must keep returned string references valid for the lifetime of the provider.
        const auto stored = Values_.insert(std::move(*token)).first;
        value = TStringBuf(*stored);
        return true;
    }

private:
    const TTypeAnnotationContext& Types_;
    mutable THashSet<TString> Values_;
};

} // namespace

std::unique_ptr<NUdf::ISecureParamsProvider> MakeLazyUdfSecureParamsProvider(const TTypeAnnotationContext& types) {
    return std::make_unique<TLazyUdfSecureParamsProvider>(types);
}

} // namespace NYql
