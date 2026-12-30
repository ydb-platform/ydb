import {
    RULE_WIDTH_MAX_ABSOLUTE,
    RULE_WIDTH_MAX_VIEWPORT_RATIO,
    RULE_WIDTH_MIN
} from './12_trace_field_preferences.js';

/* Width policy for the active trace projection. */

const RULE_COLLAPSED_WIDTH = 16;
const RULE_GAP_WIDTH = 1;
const STAGE_COLLAPSED_WIDTH = 28;
const STAGE_GAP_WIDTH = 3;
// Side border of an expanded stage's `.rules-row` (trace_view.css).
const STAGE_ROW_FRAME_WIDTH = 1;
const EMPTY_STAGE_EXPANDED_WIDTH = 390;
// A few combined queries can already span dozens of screens.
const STAGE_SHELL_VIRTUALIZATION_THRESHOLD = 24;
const STAGE_SHELL_OVERSCAN_SCREENS = 0.75;
const STAGE_SHELL_MAX_MOUNTED = 120;
// A complete stage must fit in a 320px preview, including its trailing gap.
const COMPACT_RULE_MIN = 320 - 2 * (10 + STAGE_ROW_FRAME_WIDTH) - STAGE_GAP_WIDTH;

/**
 * @param {number} width
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function clampRuleWidth(width, traceEl) {
    return Math.min(ruleWidthMax(traceEl), Math.max(RULE_WIDTH_MIN, Math.round(width)));
}

/**
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function ruleWidthMax(traceEl) {
    // Keep an entire rule and its actions visible on phones. This is a
    // projection only, so returning to a wider window restores the preference.
    const viewport = traceEl.clientWidth;
    const inset = 2 * (10 + STAGE_ROW_FRAME_WIDTH);
    if (viewport >= COMPACT_RULE_MIN && viewport < RULE_WIDTH_MIN + inset) {
        return Math.max(COMPACT_RULE_MIN, viewport - inset);
    }
    return Math.max(
        RULE_WIDTH_MIN,
        Math.min(
            RULE_WIDTH_MAX_ABSOLUTE,
            Math.round(viewport * RULE_WIDTH_MAX_VIEWPORT_RATIO)
        )
    );
}

const VIEWPORT_ANCHOR_EPSILON = 0.5;

export {
    COMPACT_RULE_MIN,
    clampRuleWidth,
    EMPTY_STAGE_EXPANDED_WIDTH,
    RULE_COLLAPSED_WIDTH,
    RULE_GAP_WIDTH,
    STAGE_COLLAPSED_WIDTH,
    STAGE_GAP_WIDTH,
    STAGE_ROW_FRAME_WIDTH,
    STAGE_SHELL_MAX_MOUNTED,
    STAGE_SHELL_OVERSCAN_SCREENS,
    STAGE_SHELL_VIRTUALIZATION_THRESHOLD,
    VIEWPORT_ANCHOR_EPSILON
};
