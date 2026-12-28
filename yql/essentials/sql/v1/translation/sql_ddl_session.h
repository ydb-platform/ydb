#pragma once

#include "ddl_session.h"
#include "sql_translation.h"

#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>

namespace NSQLTranslationV1 {

class TSessionTranslation final: public TSqlTranslation {
public:
    TSessionTranslation(TContext& ctx, NSQLTranslation::ESqlMode mode)
        : TSqlTranslation(ctx, mode)
    {
    }

    TNodePtr Build(const TRule_kill_session_stmt& rule);

private:
    TNodePtr ParseSessionId(const TRule_kill_session_stmt::TBlock3& target);
};

} // namespace NSQLTranslationV1
