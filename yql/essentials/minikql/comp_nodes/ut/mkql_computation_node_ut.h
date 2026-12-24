#pragma once

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_test_registrar.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_test_setup.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/string.h>
#include <util/string/printf.h>

#define UNBOXED_VALUE_STR_EQUAL(unboxed, expected)                                              \
    do {                                                                                        \
        const auto& v = (unboxed);                                                              \
        if (!(v.AsStringRef() == (expected))) {                                                 \
            UNIT_FAIL_IMPL(                                                                     \
                "equal assertion failed",                                                       \
                Sprintf("%s %s == %s", #unboxed, TString(v.AsStringRef()).c_str(), #expected)); \
        }                                                                                       \
    } while (0)
