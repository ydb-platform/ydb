#pragma once

#include "kqp_opt_join_tree_node.h"

#include <optional>

namespace NKikimr::NKqp {

// An absent Exchange defers the decision to materialization. An exchange
// with both flags clear explicitly reuses both inputs.
struct TJoinActions {
    std::optional<TJoinExchange> Exchange;
    // On cost ties prefer plans that use the primary edge throughout.
    bool Alternative = false;

    bool ShuffleLeft() const { return Exchange && Exchange->Left; }
    bool ShuffleRight() const { return Exchange && Exchange->Right; }

    void Apply(TJoinOptimizerNodeInternal& node) const {
        node.Exchange = Exchange;
    }
};

} // namespace NKikimr::NKqp
