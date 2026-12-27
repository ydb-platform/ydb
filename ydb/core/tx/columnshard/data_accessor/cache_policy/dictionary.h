#pragma once

#include "policy.h"

#include "interning/pool.h"

namespace NKikimr::NOlap::NGeneralCache {

class TDictionaryStringInterner {
private:
    const NActors::TActorId OwnerActorId;
    TDictionaryStringPool Pool;

public:
    explicit TDictionaryStringInterner(const NActors::TActorId& ownerActorId);

    void VerifyActorContext() const;
    std::shared_ptr<const TString> Intern(const TString& value);
};

}   // namespace NKikimr::NOlap::NGeneralCache
