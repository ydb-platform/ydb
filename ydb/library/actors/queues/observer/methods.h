#pragma once

#include <concepts>

namespace NActors {

#define DEFINE_HAS_STATIC_METHOD_CONCEPT(STATIC_METHOD)   \
    template <typename T>                                 \
    concept HasStaticMethod ## STATIC_METHOD = requires { \
        { T:: STATIC_METHOD } -> std::same_as<void(&)()>; \
    };                                                    \
// DEFINE_HAS_STATIC_METHOD_CONCEPT
    DEFINE_HAS_STATIC_METHOD_CONCEPT(ObserveSuccessFastPush)
    DEFINE_HAS_STATIC_METHOD_CONCEPT(ObserveFailedPush)
    DEFINE_HAS_STATIC_METHOD_CONCEPT(ObserveSuccessFastPop)
    DEFINE_HAS_STATIC_METHOD_CONCEPT(ObserveSuccessOvertakenPop)
    DEFINE_HAS_STATIC_METHOD_CONCEPT(ObserveFailedFastPop)
    DEFINE_HAS_STATIC_METHOD_CONCEPT(ObserveLongPush10It)
    DEFINE_HAS_STATIC_METHOD_CONCEPT(ObserveLongPush100It)
    DEFINE_HAS_STATIC_METHOD_CONCEPT(ObserveLongPush1000It)

    // FOR DEBUG PURPOSES
    DEFINE_HAS_STATIC_METHOD_CONCEPT(ObserveAfterReserveSlotInFastPush)
    DEFINE_HAS_STATIC_METHOD_CONCEPT(ObserveAfterReserveSlotInFastPop)
#undef DEFINE_HAS_STATIC_METHOD_CONCEPT

}
