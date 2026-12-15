#pragma once

#include <concepts>
#include <type_traits>
#include <utility>

namespace NKikimr::NReplication::NController {

// A settings field the caller must set: an aggregate initializer that omits it does not compile.
template <typename T>
class TRequired {
public:
    // Instantiated only when an initializer leaves the field out.
    template <typename U = T>
    TRequired() {
        static_assert(sizeof(U) == 0, "a required settings field is not set");
    }

    template <typename U>
        requires (!std::same_as<std::remove_cvref_t<U>, TRequired> && std::constructible_from<T, U&&>)
    TRequired(U&& value)
        : Value(std::forward<U>(value))
    {
    }

    operator const T&() const {
        return Value;
    }

    const T& operator*() const {
        return Value;
    }

    const T* operator->() const {
        return &Value;
    }

private:
    T Value;
};

}
