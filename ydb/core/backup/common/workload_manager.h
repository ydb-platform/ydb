#pragma once

#include <util/generic/string.h>
#include <util/generic/strbuf.h>
#include <util/generic/hash.h>

#include <util/system/types.h>

namespace NKikimrSchemeOp { class TResourcePoolDescription; }
namespace Ydb { class ResultSet; }

namespace NKikimr::NBackup {

enum class EWorkloadObject : ui8 {
    None = 0,
    Pool = 1,
    Classifier = 2,
};

inline constexpr TStringBuf WorkloadDatabaseRoot = ".metadata/workload_manager/";
// An all-dots component is reserved in database paths.
inline constexpr TStringBuf WorkloadArchiveRoot = ".../workload_manager/";

inline TStringBuf WorkloadArchiveDirectory(bool classifier) {
    return classifier ? ".../workload_manager/classifiers/" : ".../workload_manager/pools/";
}

inline EWorkloadObject WorkloadObjectFromPath(TStringBuf path, TStringBuf root = WorkloadArchiveRoot) {
    if (!path.SkipPrefix(root)) {
        return EWorkloadObject::None;
    }
    for (auto kind : {EWorkloadObject::Pool, EWorkloadObject::Classifier}) {
        auto name = path;
        if (name.SkipPrefix(kind == EWorkloadObject::Classifier ? "classifiers/" : "pools/")
            && !name.empty() && !name.Contains('/')
            && (kind == EWorkloadObject::Classifier || (name != "." && name != ".."))) {
            return kind;
        }
    }
    return EWorkloadObject::None;
}

TString BuildResourcePoolQuery(const NKikimrSchemeOp::TResourcePoolDescription& pool);
void BuildClassifierQueries(const Ydb::ResultSet& result, THashMap<TString, TString>& queries);

}
