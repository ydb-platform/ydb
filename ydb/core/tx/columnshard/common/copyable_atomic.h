#pragma once

#include <atomic>

namespace NKikimr::NOlap {

template <class T>
struct TCopyableAtomic: public std::atomic<T> {
    using std::atomic<T>::atomic;
    using std::atomic<T>::operator=;

    TCopyableAtomic(const TCopyableAtomic& other) noexcept
        : std::atomic<T>(other.load())
    {
    }

    TCopyableAtomic& operator=(const TCopyableAtomic& other) noexcept {
        this->store(other.load());
        return *this;
    }
};

}   // namespace NKikimr::NOlap
