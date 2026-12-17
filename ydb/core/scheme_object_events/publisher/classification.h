#pragma once

#include <ydb/core/protos/schemeshard/operations.pb.h>

#include <optional>

namespace NKikimr::NSchemeObjectEvents {

enum class EOperationHandling {
    Published,
    Excluded,
    NotYetSupported,
};

std::optional<EOperationHandling> ClassifyOperation(NKikimrSchemeOp::EOperationType operationType);

}
