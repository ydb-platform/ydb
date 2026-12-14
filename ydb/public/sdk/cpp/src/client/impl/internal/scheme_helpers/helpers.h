#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/api/protos/ydb_scheme.pb.h>
#include <vector>

namespace NYdb::inline Dev {

template<typename TFrom>
inline void PermissionToSchemeEntry(const TFrom& from, std::vector<NScheme::TPermissions>* to) {
    for (const auto& effPerm : from) {
        to->push_back(NScheme::TPermissions{effPerm.subject(), std::vector<std::string>()});
        for (const auto& permName : effPerm.permission_names()) {
            to->back().PermissionNames.push_back(permName);
        }
    }
}

namespace NScheme {

::Ydb::Scheme::Entry::Type SchemeEntryTypeToProto(ESchemeEntryType type);
ESchemeEntryType ConvertProtoEntryType(::Ydb::Scheme::Entry::Type entry);
void SchemeEntryToProto(const TSchemeEntry& entry, ::Ydb::Scheme::Entry* proto);

} // namespace NScheme

} // namespace NYdb
