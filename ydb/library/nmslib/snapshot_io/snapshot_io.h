#pragma once

#include <util/generic/yexception.h>
#include <util/system/byteorder.h>

#include <istream>
#include <ostream>
#include <type_traits>

namespace NHnswSnapshotIO {

    template <class T>
    void WriteWord(std::ostream& out, T value) {
        static_assert(std::is_unsigned_v<T>);
        const auto little = HostToLittle(value);
        out.write(reinterpret_cast<const char*>(&little), sizeof(little));
    }

    template <class T>
    T ReadWord(std::istream& in) {
        static_assert(std::is_unsigned_v<T>);
        T little;
        if (!in.read(reinterpret_cast<char*>(&little), sizeof(little))) {
            ythrow yexception() << "Truncated HNSW snapshot";
        }
        return LittleToHost(little);
    }

} // namespace NHnswSnapshotIO
