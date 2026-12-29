#pragma once

#include <memory>

namespace NYdb::NBS::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

struct IService;
using IServicePtr = std::shared_ptr<IService>;

}   // namespace NYdb::NBS::NBlockStore::NIcV2
