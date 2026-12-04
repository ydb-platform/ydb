#define BUILD_UDF
#include <yql/essentials/public/udf/udf_registrator.h>

namespace {

struct TLocalException {
    int Value;
};

class TUnwindTestModule final: public NYql::NUdf::IUdfModule {
public:
    NYql::NUdf::TStringRef Name() const {
        return NYql::NUdf::TStringRef::Of("UnwindTest");
    }

    void GetAllFunctions(NYql::NUdf::IFunctionsSink&) const override {
    }

    void BuildFunctionTypeInfo(const NYql::NUdf::TStringRef&, NYql::NUdf::TType*,
                               const NYql::NUdf::TStringRef&, ui32, NYql::NUdf::IFunctionTypeInfoBuilder&) const override {
    }

    void CleanupOnTerminate() const override {
    }
};

} // namespace

REGISTER_MODULES(TUnwindTestModule)

extern "C" YQL_UDF_API int ThrowFromUdf() {
    // NOLINTNEXTLINE(hicpp-exception-baseclass): exercise unwinding with a UDF-local exception type.
    throw TLocalException{42};
}

extern "C" YQL_UDF_API int CatchOverJit(int (*invoke)()) {
    try {
        invoke();
        return -1;
    } catch (const TLocalException& error) {
        return error.Value;
    }
}
