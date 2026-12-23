#include "mkql_function_registry.h"

#include <library/cpp/testing/common/env.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NMiniKQL {

#if defined(_linux_) && defined(_x86_64_) && !defined(_ubsan_enabled_)
Y_UNIT_TEST_SUITE(TFunctionRegistryUnwind) {

Y_UNIT_TEST(DynamicUdfCallbackSurvivesClone) {
    auto registry = CreateFunctionRegistry(nullptr)->Clone();
    UNIT_ASSERT(registry->GetUnwindFrameCallbacks().empty());
    registry->LoadUdfs(BinaryPath("yql/essentials/minikql/codegen/ut/udf/libunwind_test_udf.so"), {});
    UNIT_ASSERT(registry->IsLoadedUdfModule("UnwindTest"));
    const auto callbacks = registry->GetUnwindFrameCallbacks();
    UNIT_ASSERT_VALUES_EQUAL(callbacks.size(), 1);
    UNIT_ASSERT(callbacks.front());
    UNIT_ASSERT(callbacks == registry->Clone()->GetUnwindFrameCallbacks());
}

} // Y_UNIT_TEST_SUITE(TFunctionRegistryUnwind)
#endif

} // namespace NKikimr::NMiniKQL
