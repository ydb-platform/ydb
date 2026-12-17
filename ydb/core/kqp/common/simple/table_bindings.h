#pragma once

#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <memory>

namespace NKikimr::NKqp {

// Logical table names that a client binds to physical paths for one request. The SQL text names
// the logical tables, so queries that differ only in the bound tables share one text and one plan.
// A client sends the map as the first pragma, followed by the remaining settings and SQL.
//
//   PRAGMA ydb.TableBindings = '{"version":1,"tables":{"__ydb_bind/0":"/Root/_temp/_pool_17","__ydb_bind/1":"/Root/_temp/_pool_93"}}';
//
// The JSON is an object with the format version (1) and the map `tables`; other top level fields are
// an error, so that a typo does not pass silently. A logical name is `__ydb_bind/` followed by letters,
// digits, underscores or hyphens (the schema uses unpadded Base64URL).
// A physical path replaces the whole translated path, including TablePathPrefix.
class TTableBindings {
public:
    // Only the canonical spelling opts into generic plan reuse.
    static bool HasPragma(TStringBuf sql) {
        return sql.StartsWith(PragmaPrefix);
    }

    // Keep every byte after the literal, including settings on the same line.
    static TStringBuf QueryBody(TStringBuf sql, size_t literalBytes);

    static constexpr TStringBuf Prefix = "__ydb_bind/";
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

    // Resolve only the qualifier of a result column. Leave literals and unrelated aliases alone.
    TMaybe<TString> ResolveColumn(TStringBuf column) const;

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

    // Canonical JSON in the pragma format, with the entries in the order of the logical names.
    TString ToJson() const;

private:
    static constexpr TStringBuf PragmaPrefix = "PRAGMA ydb.TableBindings = '";

    struct TLocation {
        size_t Begin; // offset of the logical name in the path
        size_t End; // offset right after the logical name
        const TString* Physical;
    };

    TMaybe<TLocation> Locate(TStringBuf path) const;

    TMap<TString, TString> ByLogical;
};

} // namespace NKikimr::NKqp
