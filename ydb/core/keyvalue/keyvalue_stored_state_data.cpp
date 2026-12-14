#include "keyvalue_stored_state_data.h"
#include "keyvalue_helpers.h"
#include "keyvalue_const.h"

#include <algorithm>
#include <cstddef>
#include <cstring>

namespace NKikimr {
namespace NKeyValue {

// Older tablets validate the checksum of this prefix and skip trailing fields.
static constexpr size_t LegacyStateSize = offsetof(TKeyValueStoredStateData, DiskQuotaExceeded);
static_assert(LegacyStateSize == 50);

TKeyValueStoredStateData::TKeyValueStoredStateData() {
    Clear();
}

void TKeyValueStoredStateData::Clear() {
    DataHeader.ItemType = EIT_STATE;
    DataHeader.Checksum = 1;
    Version = KEYVALUE_VERSION;
    UserGeneration = 0;

    CollectGeneration = 0;
    CollectStep = 0;
    ChannelGeneration = 0;
    ChannelStep = 0;
    DiskQuotaExceeded = 0;
}

void TKeyValueStoredStateData::Load(TStringBuf value) {
    Y_ABORT_UNLESS(value.size() >= LegacyStateSize);
    DiskQuotaExceeded = 0;
    std::memcpy(this, value.data(), std::min(value.size(), sizeof(*this)));
    Y_ABORT_UNLESS(DataHeader.ItemType == EIT_STATE);
    Y_ABORT_UNLESS(CheckChecksum());
    Y_ABORT_UNLESS(DiskQuotaExceeded <= 1);
}

void TKeyValueStoredStateData::UpdateChecksum() {
    DataHeader.Checksum = 0;
    DataHeader.Checksum = THelpers::Checksum(0, LegacyStateSize, (const ui8*)this);
}

bool TKeyValueStoredStateData::CheckChecksum() const {
    ui8 sum = THelpers::Checksum(0, LegacyStateSize, (const ui8*)this);
    return (sum == 0);
}

} // NKeyValue
} // NKikimr
