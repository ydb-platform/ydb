#pragma once

#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>

#include <util/generic/string.h>

#include <optional>

namespace NKikimr::NSchemeObjectEvents {

struct TSchemeTxPath {
    TPathId PathId;
    TString Path;
    ui64 Version = 0;

    bool operator==(const TSchemeTxPath& other) const = default;
};

struct TSchemeTxCompletion {
    ui64 SeqNo = 0;
    ui64 TxId = 0;
    ui64 PlanStep = 0;
    NKikimrSchemeOp::EOperationType OperationType = NKikimrSchemeOp::ESchemeOpMkDir;
    TSchemeTxPath Target;
    std::optional<TSchemeTxPath> Source;
    ui64 CreatedAtUs = 0;

    bool operator==(const TSchemeTxCompletion& other) const = default;
};

}
