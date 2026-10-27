#pragma once

#include "defs.h"

namespace NKikimr {

// SST index record. Backported from main for the SST index forms; unlike main, Key and MemRec stay public
// (stream-nb-25-2 code reads them directly), and TLess is kept for the existing LowerBound callers.
#pragma pack(push, 4)
template <class TKey, class TMemRec>
struct TIndexRecord {
    TKey Key;
    TMemRec MemRec;

    TIndexRecord() = default;

    TIndexRecord(const TKey& key)
        : Key(key)
        , MemRec()
    {}

    TIndexRecord(const TKey& key, const TMemRec& memRec)
        : Key(key)
        , MemRec(memRec)
    {}

    TKey GetKey() const {
        return ReadUnaligned<TKey>(&Key);
    }

    TMemRec GetMemRec() const {
        return ReadUnaligned<TMemRec>(&MemRec);
    }

    bool operator <(const TKey& key) const {
        return GetKey() < key;
    }

    bool operator <(const TIndexRecord& rec) const {
        return GetKey() < rec.GetKey();
    }

    bool operator ==(const TIndexRecord& rec) const {
        return GetKey() == rec.GetKey();
    }

    struct TLess {
        bool operator ()(const TIndexRecord& x, const TKey& key) const {
            return x.GetKey() < key;
        }
    };

    using TVec = TVector<TIndexRecord>;
};
#pragma pack(pop)

} // NKikimr
