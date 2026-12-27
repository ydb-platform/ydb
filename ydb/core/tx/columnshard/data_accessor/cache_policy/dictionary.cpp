#include "dictionary.h"

namespace NKikimr::NOlap::NGeneralCache {

TDictionaryStringInterner::TDictionaryStringInterner(const NActors::TActorId& ownerActorId)
    : OwnerActorId(ownerActorId)
{
    YDB_LOG_ENSURE(!!OwnerActorId);
}

void TDictionaryStringInterner::VerifyActorContext() const {
    YDB_LOG_ENSURE(NActors::TlsActivationContext);
    YDB_LOG_ENSURE(NActors::TActorContext::AsActorContext().SelfID == OwnerActorId);
}

std::shared_ptr<const TString> TDictionaryStringInterner::Intern(const TString& value) {
    VerifyActorContext();
    return Pool.Intern(value);
}

}   // namespace NKikimr::NOlap::NGeneralCache
