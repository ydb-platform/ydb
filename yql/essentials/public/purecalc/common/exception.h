#pragma once

#include <yql/essentials/public/purecalc/abi/interface/exception.h>
#include <yql/essentials/public/purecalc/interface/exception.h>
#include <yql/essentials/minikql/aligned_page_pool.h>
#include <yql/essentials/public/terminate_exception/terminate_exception.h>

namespace NYql::NPureCalc {

inline NAbi::EExceptionKindV1 ClassifyCurrentException(int32_t* systemStatus) noexcept {
    *systemStatus = 0;
    try {
        throw;
    } catch (const NKikimr::TMemoryLimitExceededException&) {
        return NAbi::EExceptionKindV1::Memory;
    } catch (const TMemoryException&) {
        return NAbi::EExceptionKindV1::Memory;
    } catch (const std::bad_alloc&) {
        return NAbi::EExceptionKindV1::Memory;
    } catch (const NKikimr::NMiniKQL::TTerminateException&) {
        return NAbi::EExceptionKindV1::Terminate;
    } catch (const TSystemError& error) {
        *systemStatus = error.Status();
        return NAbi::EExceptionKindV1::System;
    } catch (...) {
        return NAbi::EExceptionKindV1::Generic;
    }
}

inline TString DescribeCurrentException() {
    try {
        throw;
    } catch (const NKikimr::TMemoryLimitExceededException&) {
        return "Memory limit exceeded";
    } catch (...) {
        return CurrentExceptionMessage();
    }
}

} // namespace NYql::NPureCalc
