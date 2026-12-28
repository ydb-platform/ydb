#include "config.h"

namespace NYdb::NBS::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

bool TDataConfig::IsValid() const
{
    return MaxInflightRequests != 0 && MaxInflightBytes != 0;
}

}   // namespace NYdb::NBS::NBlockStore::NIcV2
