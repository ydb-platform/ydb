#include "dictionary.h"

namespace NKikimr::NOlap::NGeneralCache {

TDictionaryStringInterner::TDictionaryStringInterner(const NActors::TActorId& ownerActorId)
    : OwnerActorId(ownerActorId)
{
    YDB_LOG_VERIFY(!!OwnerActorId);
}

void TDictionaryStringInterner::VerifyActorContext() const {
    YDB_LOG_VERIFY(NActors::TlsActivationContext);
    YDB_LOG_VERIFY(NActors::TActorContext::AsActorContext().SelfID == OwnerActorId);
}

std::shared_ptr<const TString> TDictionaryStringInterner::Intern(const TString& value) {
    VerifyActorContext();
    return Pool.Intern(value);
}

}   // namespace NKikimr::NOlap::NGeneralCache

namespace NKikimr::NOlap::NDataAccessorControl {

void TDictionaryCache::AskObjects(const EConsumer consumer, THashSet<TAddress>&& addresses, std::shared_ptr<ICallback>&& callback) {
    class TAdapterCallback: public TGeneralCache::ICallback {
    private:
        std::shared_ptr<TDictionaryCache::ICallback> Callback;

        bool DoIsAborted() const override {
            return Callback->IsAborted();
        }

        void DoOnResultReady(THashMap<TGeneralCache::TAddress, TGeneralCache::TObject>&& objects, THashSet<TGeneralCache::TAddress>&& removed,
            NKikimr::NGeneralCache::NPublic::TErrorAddresses<NGeneralCache::TPortionsMetadataCachePolicy>&& errors) override {
            THashMap<TDictionaryCache::TAddress, TDictionaryCache::TObject> dictionaryObjects;
            for (const auto& [address, object] : objects) {
                dictionaryObjects.emplace(address.GetDictionaryEntryAddressVerified(), object.InternDictionaryValue());
            }
            THashSet<TDictionaryCache::TAddress> dictionaryRemoved;
            for (const auto& address : removed) {
                dictionaryRemoved.emplace(address.GetDictionaryEntryAddressVerified());
            }
            THashMap<TDictionaryCache::TAddress, TString> dictionaryErrors;
            for (auto&& [address, error] : errors.GetErrors()) {
                dictionaryErrors.emplace(address.GetDictionaryEntryAddressVerified(), std::move(error));
            }
            Callback->OnResultReady(std::move(dictionaryObjects), std::move(dictionaryRemoved), std::move(dictionaryErrors));
        }

    public:
        explicit TAdapterCallback(std::shared_ptr<TDictionaryCache::ICallback>&& callback)
            : Callback(std::move(callback))
        {
        }
    };

    YDB_LOG_VERIFY(callback);
    THashSet<TGeneralCache::TAddress> cacheAddresses;
    for (const auto& address : addresses) {
        cacheAddresses.emplace(address);
    }
    TGeneralCache::AskObjects(consumer, std::move(cacheAddresses), std::make_shared<TAdapterCallback>(std::move(callback)));
}

}   // namespace NKikimr::NOlap::NDataAccessorControl
