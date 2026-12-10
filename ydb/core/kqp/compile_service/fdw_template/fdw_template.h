#pragma once

#include <util/generic/maybe.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimr::NKqp {

// A query text where every PostgreSQL FDW pool table is renamed to a slot, plus the original
// names. Queries that differ only in pool tables share one template, so a plan compiled for the
// template fits all of them once the slots are bound to the tables of the current query.
struct TFdwQueryTemplate {
    TString Text;
    // Original last path component of each slot, indexed by slot number.
    TVector<TString> PoolNames;
};

// Renames every backtick-quoted identifier that names a pool table to `<directory>/__fdw_slot_<N>`,
// consistently across the text, using the SQL lexer. String literals and comments stay as they are,
// so a pool path inside them keeps the template specific to that literal. Returns nothing when the
// text has no pool tables or cannot be renamed safely.
TMaybe<TFdwQueryTemplate> MakeFdwQueryTemplate(const TString& text);

} // namespace NKikimr::NKqp
