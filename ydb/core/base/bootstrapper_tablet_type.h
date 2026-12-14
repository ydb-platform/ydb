#pragma once

#include "tablet_types.h"

namespace NKikimr {

TTabletTypes::EType TryBootstrapperTypeToTabletType(ui32 type);

} // namespace NKikimr
