#pragma once

#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <memory>

namespace NKikimr::NKqp {

// Logical table names that a client binds to physical paths for one request. The SQL text names
// the logical tables, so queries that differ only in the bound tables share one text and one plan.
// FDW sends the map as the first pragma, followed by the remaining settings and SQL.
//
//   PRAGMA ydb.TableBindings = '{"version":1,"tables":{"__ydb_bind/0":"/Root/_temp/_pool_17","__ydb_bind/1":"/Root/_temp/_pool_93"}}';
//
// The JSON is an object with the format version (1) and the map `tables`; other top level fields are
// an error, so that a typo does not pass silently. A logical name is `__ydb_bind/` followed by letters,
// digits, underscores or hyphens (the schema uses unpadded Base64URL).
// A physical path replaces the whole translated path, including TablePathPrefix.
class TTableBindings {
public:
    // Only the canonical FDW spelling opts into generic plan reuse.
    static constexpr TStringBuf PragmaPrefix = "PRAGMA ydb.TableBindings = '";
    static constexpr TStringBuf Prefix = "__ydb_bind/";
    static constexpr TStringBuf Stem = "__ydb_bind"; // the prefix without its slash: what a JSON text with escaped slashes contains
    static constexpr size_t MaxBytes = 16 * 1024;
    static constexpr size_t MaxEntries = 256;
    static constexpr long long Version = 1;

    using TPtr = std::shared_ptr<const TTableBindings>;

    // Parses the JSON object. On failure returns nothing and describes the problem in `error`.
    static TMaybe<TTableBindings> Parse(TStringBuf json, TString& error);

    bool Empty() const {
        return ByLogical.empty();
    }

    size_t Size() const {
        return ByLogical.size();
    }

    // Logical name -> physical path, in the order of the logical names.
    const TMap<TString, TString>& Entries() const {
        return ByLogical;
    }

    const TString* FindPhysical(TStringBuf logical) const {
        return ByLogical.FindPtr(logical);
    }

    // True when the path names a bound table or lies under one (an index implementation table).
    bool IsBound(TStringBuf path) const {
        return Locate(path).Defined();
    }

    // The logical name inside a bound path, whatever prefix or tail surrounds it.
    TMaybe<TString> LogicalNameOf(TStringBuf path) const {
        const auto location = Locate(path);
        return location ? TMaybe<TString>(TString(path.SubStr(location->Begin, location->End - location->Begin))) : Nothing();
    }

    // The physical path of a bound path or of a path under it; any other path unchanged.
    // `<prefix>/__ydb_bind/0/by_v/indexImplTable` becomes `/Root/_temp/_pool_17/by_v/indexImplTable`.
    TString Resolve(TStringBuf path) const;

    // Replaces every logical name in a free text (an EXPLAIN plan, a result column name) with its
    // physical path. Display only: the physical path keeps the spelling of the bindings. JSON text
    // with escaped slashes (`__ydb_bind\/0`) is handled, the replacement is escaped the same way.
    TString Render(TStringBuf text) const;

    // Canonical JSON in the pragma format, with the entries in the order of the logical names.
    TString ToJson() const;

private:
    struct TLocation {
        size_t Begin; // offset of the logical name in the path
        size_t End; // offset right after the logical name
        const TString* Physical;
    };

    TMaybe<TLocation> Locate(TStringBuf path) const;

    TMap<TString, TString> ByLogical;
};

} // namespace NKikimr::NKqp
