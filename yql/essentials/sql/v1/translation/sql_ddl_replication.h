#pragma once

#include "ddl_replication.h"
#include "sql_translation.h"

namespace NSQLTranslationV1 {

class TReplicationTranslation final: public TSqlTranslation {
public:
    TReplicationTranslation(TContext& ctx, NSQLTranslation::ESqlMode mode)
        : TSqlTranslation(ctx, mode)
    {
    }

    TNodePtr Build(const TRule_create_replication_stmt& node);
    TNodePtr Build(const TRule_alter_replication_stmt& node);
    TNodePtr Build(const TRule_drop_replication_stmt& node);

private:
    bool ParseCluster(const TRule_object_ref& ref, TObjectOperatorContext& context);
};

} // namespace NSQLTranslationV1
