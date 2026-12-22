#pragma once

#include "tz_types.h"

#include <util/stream/fwd.h>

namespace NYT::NTzTypes {

// Both the temporal value and the timezone ID must be valid.
void WriteTzDate(IOutputStream& out, TTZItem<ui16> date);
void WriteTzDatetime(IOutputStream& out, TTZItem<ui32> datetime);
void WriteTzTimestamp(IOutputStream& out, TTZItem<ui64> timestamp);
void WriteTzDate32(IOutputStream& out, TTZItem<i32> date);
void WriteTzDatetime64(IOutputStream& out, TTZItem<i64> datetime);
void WriteTzTimestamp64(IOutputStream& out, TTZItem<i64> timestamp);

} // namespace NYT::NTzTypes
