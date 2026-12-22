#include <ydb/core/tx/schemeshard/common/validation.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSchemeShard::NValidation {

Y_UNIT_TEST_SUITE(TTableKeyValidationTests) {
    Y_UNIT_TEST(ValidateBoolTableKey) {
        const TVector<NScheme::TTypeInfo> keyTypes{NScheme::TTypeInfo(NScheme::NTypeIds::Bool)};
        TVector<TCell> key(1);

        UNIT_ASSERT(IsValidTableKey(key, keyTypes));
        key.front() = TCell::Make<ui8>(0);
        UNIT_ASSERT(IsValidTableKey(key, keyTypes));
        key.front() = TCell::Make<ui8>(1);
        UNIT_ASSERT(IsValidTableKey(key, keyTypes));
        key.front() = TCell::Make<ui8>(Max<ui8>());
        UNIT_ASSERT(!IsValidTableKey(key, keyTypes));
    }
}

} // namespace NKikimr::NSchemeShard::NValidation
