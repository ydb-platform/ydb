
#pragma once

#include <yql/essentials/types/dynumber/dynumber.h>

#include <util/generic/string.h>
#include <util/generic/yexception.h>
#include <util/str_stl.h>

namespace NYql::NUdf::NTest {

struct TTestDyNumber {
    TString Value;

    TTestDyNumber()
        : Value("0")
    {
    }

    explicit TTestDyNumber(TStringBuf value)
        : Value(TString{value})
    {
    }

    explicit TTestDyNumber(const char* value)
        : Value(value)
    {
    }

    TString ToBytes() const {
        const auto bytes = NKikimr::NDyNumber::ParseDyNumberString(Value);
        Y_ENSURE(bytes, "Invalid DyNumber string: " << Value);
        return *bytes;
    }
};

} // namespace NYql::NUdf::NTest
