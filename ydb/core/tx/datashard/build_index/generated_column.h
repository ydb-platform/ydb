#pragma once

#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/scheme/scheme_tablecell.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include <util/generic/ptr.h>

namespace NKikimr::NDataShard {

struct TUserTable;

class IGeneratedColumnProgram : public TThrRefBase {
public:
    using TPtr = TIntrusivePtr<IGeneratedColumnProgram>;

    virtual bool Compile(NYql::TIssues& issues) = 0;
    // Thread-safe, and independent of the compiler actor's busy mailbox.
    // Marks the result for discarding; in-flight SQL compilation runs to completion.
    virtual void Cancel() = 0;
    virtual bool IsCancelled() const = 0;
    virtual TStringBuf GetQuery() const = 0;
    virtual TString Evaluate(TConstArrayRef<TCell> key, TConstArrayRef<TCell> row) = 0;
};

IGeneratedColumnProgram::TPtr CreateGeneratedColumnProgram(const TUserTable& table,
    const NKikimrIndexBuilder::TColumnBuildSetting& column, TVector<ui32>& scanTags);

}
