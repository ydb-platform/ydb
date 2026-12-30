/** @import { PointerDragKind, PointerDragLease } from './types/actions' */

/* Exclusive ownership shared by resize/reorder gestures, not their controllers. */

/** @type {{ readonly kind: PointerDragKind; readonly cancel: () => void } | null} */
let active = null;

/**
 * @param {PointerDragKind} [kind]
 * @returns {boolean}
 */
function pointerDragActive(kind) {
    return active !== null && (kind === undefined || active.kind === kind);
}

/**
 * @param {PointerDragKind} kind
 * @param {() => void} cancel
 * @returns {PointerDragLease}
 */
function claimPointerDrag(kind, cancel) {
    if (active !== null) throw new Error('A pointer drag already owns the viewer');
    const owner = { kind, cancel };
    active = owner;
    return {
        release: function() {
            if (active === owner) active = null;
        }
    };
}

function cancelPointerDrag() {
    const owner = active;
    active = null;
    owner?.cancel();
}

export { cancelPointerDrag, claimPointerDrag, pointerDragActive };
