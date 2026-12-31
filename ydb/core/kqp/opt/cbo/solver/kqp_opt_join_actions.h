#pragma once

#include "kqp_opt_join_tree_node.h"

#include <optional>

namespace NKikimr::NKqp {

// Property rules collect the physical actions for one join candidate here.
// The solver costs the complete set of actions, then each rule uses it to
// determine which properties the join delivers to its parent.
struct TJoinActions {
    // An absent Shuffle defers the decision to materialization. Clearing
    // both flags in a selected shuffle explicitly reuses both inputs.
    std::optional<TJoinShuffle> Shuffle;

    // On cost ties prefer plans that use the primary edge throughout.
    bool Alternative = false;

    bool ShuffleLeft() const { return Shuffle && Shuffle->Left; }
    bool ShuffleRight() const { return Shuffle && Shuffle->Right; }

    void Apply(TJoinOptimizerNodeInternal& node) const {
        node.Shuffle = Shuffle;
    }
};

} // namespace NKikimr::NKqp
