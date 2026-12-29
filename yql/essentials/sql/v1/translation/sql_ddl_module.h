#pragma once

#include "sql_translation.h"

namespace NSQLTranslationV1 {

class TModuleTranslation final: public TSqlTranslation {
public:
    TModuleTranslation(TContext& ctx, NSQLTranslation::ESqlMode mode)
        : TSqlTranslation(ctx, mode)
    {
    }

    TNodePtr Build(const TRule_create_module_stmt& node);
    TNodePtr Build(const TRule_drop_module_stmt& node);

private:
    TMaybe<TDeferredAtom> ModulePath(const TRule_object_ref& ref, TObjectOperatorContext& context);
    bool AddSetting(const TRule_table_settings_entry& entry, TObjectFeatureNode& features);
};

} // namespace NSQLTranslationV1
