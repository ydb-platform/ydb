#pragma once

#include <ydb/core/protos/table_service_config.pb.h>

#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <memory>

namespace NKikimr::NKqp {

// Map logical SQL names to physical paths for one data query.
//
//   PRAGMA ydb.TableBindings = '{"version":1,"tables":{"__ydb_bind/0":"/Root/_temp/_pool_17"}}';
//   SELECT t.id FROM `__ydb_bind/0` AS t;
//
// For plan reuse, put the pragma first and bind only names used by the query.
// Each absolute path replaces the entire table path, including TablePathPrefix.
// Result columns keep their SQL qualifiers and aliases.
// Send DDL, SHOW CREATE, TRUNCATE and checksum publication without bindings.
class TTableBindings {
public:
    static constexpr TStringBuf Prefix = "__ydb_bind/";
    static constexpr long long CurrentVersion = 1;

    using TLimits = NKikimrConfig::TTableServiceConfig::TTableBindingsLimits;
    using TPtr = std::shared_ptr<const TTableBindings>;

    // Parses the JSON object. On failure returns nothing and describes the problem in `error`.
    static TPtr Parse(TStringBuf json, TString& error, const TLimits& limits = TLimits::default_instance());

    // Append the physical index suffix to the logical table name.
    static TMaybe<TString> IndexSlot(TStringBuf slot, TStringBuf tablePath, TStringBuf indexPath);

    // Logical name -> physical path, in the order of the logical names.
    const TMap<TString, TString>& Entries() const {
        return ByLogical;
    }

    // True when the path names a bound table or lies under one (an index implementation table).
    bool IsBound(TStringBuf path) const {
        return Locate(path).Defined();
    }

    // Strip the SQL path prefix, preserving the index suffix of a table parameter.
    TStringBuf ParameterName(TStringBuf path) const {
        const auto location = Locate(path);
        return location ? path.Tail(location->Begin) : TStringBuf{};
    }

    // The physical path of a bound path or of a path under it; any other path unchanged.
    // `<prefix>/__ydb_bind/0/by_v/indexImplTable` becomes `/Root/_temp/_pool_17/by_v/indexImplTable`.
    TString Resolve(TStringBuf path) const;

private:
    struct TLocation {
        size_t Begin;
        size_t End; // offset right after the logical name
        const TString* Physical;
    };

    TMaybe<TLocation> Locate(TStringBuf path) const;

    TMap<TString, TString> ByLogical;
};

} // namespace NKikimr::NKqp
