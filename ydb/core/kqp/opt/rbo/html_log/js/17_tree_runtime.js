/** @import { TreeMaterializer } from './types/tree' */

// Mounted tree ownership is independent of rendering and highlight projection.
// Consumers can locate a materializer; only the view registers/disposes one.
const TreeMaterializers = (function() {
    /** @type {WeakMap<Element, TreeMaterializer>} */
    const byElement = new WeakMap();
    /** @type {Set<TreeMaterializer>} */
    const live = new Set();

    /**
     * @param {Element} element
     * @returns {TreeMaterializer | undefined}
     */
    function get(element) {
        return byElement.get(element);
    }

    /** @param {TreeMaterializer} materializer */
    function attach(materializer) {
        const { container, rootEl } = materializer.state;
        if (byElement.has(container) || byElement.has(rootEl)) {
            throw new Error('A tree element already has a materializer');
        }
        byElement.set(container, materializer);
        byElement.set(rootEl, materializer);
        live.add(materializer);
    }

    /** @param {TreeMaterializer} materializer */
    function dispose(materializer) {
        if (!live.delete(materializer)) return;
        const { container, rootEl } = materializer.state;
        byElement.delete(container);
        byElement.delete(rootEl);
        materializer.resizeObserver.disconnect();
        materializer.references.dispose();
        container.removeEventListener('scroll', materializer.scrollListener);
        container.classList.remove('large-tree-container');
    }

    /** @param {(materializer: TreeMaterializer) => void} callback */
    function forEach(callback) {
        // A callback may detach or replace a tree without extending this pass.
        for (const materializer of Array.from(live)) callback(materializer);
    }

    return Object.freeze({ get, attach, dispose, forEach });
})();

/**
 * @param {Element | null} container
 * @returns {TreeMaterializer | null}
 */
function treeMaterializerForContainer(container) {
    if (container === null) return null;
    const materializer = TreeMaterializers.get(container);
    return materializer?.state.container === container ? materializer : null;
}

export { TreeMaterializers, treeMaterializerForContainer };
