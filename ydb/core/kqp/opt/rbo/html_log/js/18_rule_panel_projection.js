import { InfoTargetController } from './09_info_target_controller.js';
import { ruleKey } from './12_trace_access.js';

/** @import { InfoScopeOptions, RuleRenderSignature } from './types/details' */
/** @import { RulePaneScrollPosition } from './types/layout' */

/* Disposable rule-panel signatures, geometry, and physical scroll projection. */

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function clearInlineRuleInfoRenderSignature(si, gi, ri) {
    clearRuleRenderSignature(infoContentElement(si, gi, ri));
}

const INFO_PANEL_RESIZE_MIN_HEIGHT = 60;

/** @returns {string} */
function infoPanelResizerHtml(visible = true) {
    return '<div class="info-panel-resizer' + (visible ? '' : ' hidden') + '" tabindex="0"' +
        ' role="separator" aria-orientation="horizontal" aria-label="Info panel height" aria-valuenow="0"' +
        ' title="Drag or use ↑ and ↓ to resize. Double-click or press Enter to reset."></div>';
}

/**
 * @param {HTMLElement} panel
 * @param {HTMLElement} resizer
 * @returns {number}
 */
function infoPanelResizeMaxHeight(panel, resizer) {
    const content = /** @type {HTMLElement | null} */ (panel.closest('.rule-content'));
    if (content === null) throw new Error('Rule info panel is outside rule content');
    const tree = /** @type {HTMLElement | null} */ (content.querySelector(':scope > .rule-tree-pane'));
    if (tree === null) throw new Error('Rule content has no tree pane');
    // Keep this minimum in sync with .rule-tree-pane.
    const treeMinimum = Math.min(216, content.clientHeight * 0.6);
    return Math.max(0, content.clientHeight - resizer.getBoundingClientRect().height - treeMinimum);
}

/**
 * @param {HTMLElement} panel
 * @returns {HTMLElement}
 */
function infoPanelResizer(panel) {
    const resizer = panel.previousElementSibling;
    if (!(resizer instanceof window.HTMLElement) ||
            !resizer.classList.contains('info-panel-resizer')) {
        throw new Error('Rule info panel has no resize handle');
    }
    return resizer;
}

/**
 * @param {HTMLElement} panel
 * @param {number | null} height
 */
function projectPreferredInfoPanelHeight(panel, height) {
    if (height === null) {
        delete panel.dataset.infoPreferredHeight;
        panel.style.height = '';
        panel.style.maxHeight = '';
    } else {
        panel.dataset.infoPreferredHeight = String(height);
    }
    projectMountedInfoPanelHeights(panel);
}

/** @param {ParentNode | HTMLElement[]} [root] */
function projectMountedInfoPanelHeights(root = document) {
    const selector = '.rule-info-panel.visible:not(.combined-details > *), .combined-details';
    /** @type {HTMLElement[]} */
    const panels = [];
    for (const host of Array.isArray(root) ? root : [root]) {
        if (host instanceof window.HTMLElement && host.matches(selector)) panels.push(host);
        panels.push(.../** @type {NodeListOf<HTMLElement>} */ (host.querySelectorAll(selector)));
    }

    // Batch the reads before writing. A short host constrains the displayed
    // height without changing the saved preference or the automatic height.
    const sizes = panels.map(panel => {
        if (!panel.getClientRects().length) return null;
        const handle = infoPanelResizer(panel);
        if (handle.classList.contains('resizing')) return null;
        const capacity = infoPanelResizeMaxHeight(panel, handle);
        const auto = panel.dataset.infoPreferredHeight === undefined;
        const height = auto ? panel.getBoundingClientRect().height :
            Math.min(capacity, Number(panel.dataset.infoPreferredHeight));
        return { panel, handle, capacity, height, auto };
    });
    for (const size of sizes) {
        if (!size) continue;
        const { panel, handle, capacity, height, auto } = size;
        if (!auto) {
            panel.style.height = height + 'px';
            panel.style.maxHeight = 'none';
        }
        handle.setAttribute('aria-valuemin', String(Math.round(Math.min(height, INFO_PANEL_RESIZE_MIN_HEIGHT))));
        handle.setAttribute('aria-valuemax', String(Math.round(Math.max(height, capacity))));
        handle.setAttribute('aria-valuenow', String(Math.round(height)));
        handle.setAttribute('aria-valuetext', Math.round(height) + ' pixels' + (auto ? ', automatic' : ''));
    }
}

/**
 * @param {number | undefined} preferredHeight
 * @returns {string}
 */
function infoPanelHeightHtmlAttributes(preferredHeight) {
    if (preferredHeight === undefined) return '';
    return ' data-info-preferred-height="' + preferredHeight + '" style="height:' + preferredHeight + 'px"';
}

const RuleRenderState = (function() {
    /** @type {WeakMap<HTMLElement, RuleRenderSignature>} */
    const signatures = new WeakMap();

    /**
     * @param {HTMLElement} container
     * @returns {RuleRenderSignature | null}
     */
    function read(container) {
        return signatures.get(container) ?? null;
    }

    /**
     * @param {HTMLElement} container
     * @param {RuleRenderSignature} signature
     */
    function write(container, signature) {
        signatures.set(container, signature);
    }

    /** @param {HTMLElement} container */
    function clear(container) {
        signatures.delete(container);
    }

    return Object.freeze({ clear, read, write });
})();

/**
 * @param {HTMLElement | null} container
 * @returns {RuleRenderSignature | null}
 */
function ruleRenderSignature(container) {
    return container ? RuleRenderState.read(container) : null;
}

/**
 * @param {HTMLElement} container
 * @param {RuleRenderSignature} signature
 */
function setRuleRenderSignature(container, signature) {
    RuleRenderState.write(container, signature);
}

/** @param {HTMLElement | null} container */
function clearRuleRenderSignature(container) {
    if (container) RuleRenderState.clear(container);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function clearInlineRuleTreeRenderSignature(si, gi, ri) {
    clearRuleRenderSignature(document.getElementById('tree-' + ruleKey(si, gi, ri)));
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function clearRuleRenderSignatures(si, gi, ri) {
    const key = ruleKey(si, gi, ri);
    clearInlineRuleTreeRenderSignature(si, gi, ri);
    clearRuleRenderSignature(document.getElementById('info-content-' + key));
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoScopeOptions} [options]
 * @returns {string}
 */
function infoRenderKey(
    si,
    gi,
    ri,
    options = {}
) {
    return (options.idScope ? options.idScope + '-' : '') + ruleKey(si, gi, ri);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoScopeOptions} [options]
 * @returns {HTMLElement | null}
 */
function infoContentElement(
    si,
    gi,
    ri,
    options = {}
) {
    return document.getElementById('info-content-' + infoRenderKey(si, gi, ri, options));
}

/**
 * @param {HTMLElement} container
 * @returns {HTMLElement | null}
 */
function infoScrollPaneForContent(container) {
    const panel = /** @type {HTMLElement | null} */ (container.closest('.rule-info-panel'));
    return panel ? effectiveInfoScrollPane(panel) : null;
}

/**
 * @param {number} value
 * @param {number} max
 * @returns {number}
 */
function clampInfoScroll(value, max) {
    max = Math.max(0, max);
    return Math.max(0, Math.min(max, value));
}

/**
 * @param {HTMLElement} el
 * @param {'left' | 'top'} axis
 * @returns {number}
 */
function infoScrollMax(el, axis) {
    if (axis === 'left') {
        return Math.max(0, el.scrollWidth - el.clientWidth);
    }
    return Math.max(0, el.scrollHeight - el.clientHeight);
}

// Definition jumps are transient and may move when a symbol table is
// filtered. Only an anchored info target can be pinned across remounts.
const linkSelector = '[data-trace-action="activate-info-target"][data-info-targets]';

/**
 * @param {HTMLElement} pane
 * @returns {RulePaneScrollPosition['selection']}
 */
function captureInfoSelection(pane) {
    const host = pane.querySelector('.info-target-selected');
    if (!host) return undefined;
    const index = Array.from(pane.querySelectorAll(linkSelector)).indexOf(host);
    if (index < 0) return undefined;
    const graph = host.closest('.info-graph-model');
    return {
        index, targets: host.getAttribute('data-info-targets'),
        graphLeft: graph?.scrollLeft ?? 0, graphTop: graph?.scrollTop ?? 0
    };
}

/**
 * @param {HTMLElement} pane
 * @param {boolean} includeLinks
 * @returns {RulePaneScrollPosition | null}
 */
function capturePanePosition(pane, includeLinks) {
    const left = Math.max(0, pane.scrollLeft);
    const top = Math.max(0, pane.scrollTop);
    // The tab's own reveal button lives in its header, outside the scroller.
    const selection = includeLinks ? captureInfoSelection(pane.closest('.rule-info-content') ?? pane) : undefined;
    const fieldKey = includeLinks && pane.dataset.fieldKey;
    // Explicitly scrolling back to the top is a meaningful position in Details.
    if (!left && !top && !selection && !fieldKey) return null;
    const position = selection ? { left, top, selection } : { left, top };
    return fieldKey ? { ...position, fieldKey } : position;
}

/** @param {HTMLElement} pane */
function revealCurrentInfoField(pane) {
    const target = pane.querySelector('.info-metadata-current');
    if (!target) return;
    const paneRect = pane.getBoundingClientRect();
    const targetRect = target.getBoundingClientRect();
    const margin = 6;
    const top = targetRect.top - paneRect.top - margin;
    const slack = pane.clientHeight - targetRect.height - margin * 2;
    // Leave readable rows alone. For an offscreen field retain context,
    // such as the input keys immediately above the selected decision.
    if (top < -1 || top > slack + 1) {
        const context = Math.min(72, Math.max(0, slack / 2));
        pane.scrollTop = clampInfoScroll(pane.scrollTop + top - context, infoScrollMax(pane, 'top'));
    }
}

/**
 * @param {HTMLElement} pane
 * @param {RulePaneScrollPosition} [snapshot]
 */
function restorePanePosition(pane, snapshot) {
    // All unpinned fields share a tab. Its offset only belongs to the field
    // that was open when we captured it, including on fullscreen transitions.
    if (pane.dataset.fieldKey !== snapshot?.fieldKey) {
        revealCurrentInfoField(pane);
        return;
    }
    if (!snapshot) return;
    pane.scrollLeft = clampInfoScroll(snapshot.left, infoScrollMax(pane, 'left'));
    pane.scrollTop = clampInfoScroll(snapshot.top, infoScrollMax(pane, 'top'));
    if (snapshot.selection) restoreInfoSelection(pane.closest('.rule-info-content') ?? pane, snapshot.selection);
}

/**
 * @param {HTMLElement} pane
 * @param {NonNullable<RulePaneScrollPosition['selection']>} selection
 */
function restoreInfoSelection(pane, selection) {
    const { index, targets, graphLeft, graphTop } = selection;
    const links = pane.querySelectorAll(linkSelector);
    if (index >= links.length) return;
    const host = links[index];
    // A switcher can replace the content of a tab without changing its id.
    if (host.getAttribute('data-info-targets') !== targets) return;
    const graph = host.closest('.info-graph-model');
    if (graph) {
        graph.scrollLeft = graphLeft;
        graph.scrollTop = graphTop;
    }
    // Painting the same selection again must not pan or refocus the plan.
    InfoTargetController.selectInitialLink(host, false);
}

// On fullscreen entry and exit the other projection is still mounted.
// Move just its pin. Each panel keeps its own tab scroll position.

/**
 * @param {HTMLElement} from
 * @param {HTMLElement} to
 */
function moveInfoSelection(from, to) {
    const selection = captureInfoSelection(from);
    if (!selection) return;
    InfoTargetController.clearSelection(from);
    InfoTargetController.clearSelection(to);
    restoreInfoSelection(to, selection);
}

/**
 * @param {HTMLElement | null} panel
 * @returns {HTMLElement | null}
 */
function effectiveInfoScrollPane(panel) {
    if (panel === null) return null;
    if (panel.classList.contains('info-panel-tabbed')) {
        const tab = /** @type {HTMLElement | null} */ (panel.querySelector('.info-tab-panel'));
        if (tab === null) throw new Error('Tabbed info panel is missing its active tab');
        return tab;
    }
    return panel;
}

export {
    INFO_PANEL_RESIZE_MIN_HEIGHT,
    capturePanePosition,
    clampInfoScroll,
    clearInlineRuleInfoRenderSignature,
    clearInlineRuleTreeRenderSignature,
    clearRuleRenderSignature,
    clearRuleRenderSignatures,
    effectiveInfoScrollPane,
    infoContentElement,
    infoPanelHeightHtmlAttributes,
    infoPanelResizerHtml,
    infoPanelResizeMaxHeight,
    infoScrollMax,
    infoScrollPaneForContent,
    moveInfoSelection,
    projectMountedInfoPanelHeights,
    projectPreferredInfoPanelHeight,
    restorePanePosition,
    revealCurrentInfoField,
    ruleRenderSignature,
    setRuleRenderSignature
};
