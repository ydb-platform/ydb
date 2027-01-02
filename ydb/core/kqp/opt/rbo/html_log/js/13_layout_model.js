import { currentTraceGeneration } from './12_runtime.js';
import {
    currentStageCount,
    effectiveRuleOpen,
    effectiveStageOpen,
    groupCount,
    groupRuleCount,
    ruleKey,
    stageHasRules,
    traceStageName,
    traceStageRuleCount
} from './12_trace_access.js';
import { stageVisible } from './12_trace_field_preferences.js';
import {
    COMPACT_RULE_MIN,
    EMPTY_STAGE_EXPANDED_WIDTH,
    RULE_COLLAPSED_WIDTH,
    RULE_GAP_WIDTH,
    STAGE_COLLAPSED_WIDTH,
    STAGE_GAP_WIDTH,
    STAGE_ROW_FRAME_WIDTH
} from './12_trace_geometry.js';
import { virtualRuntime } from './14_projection_state.js';
import { requiredShellElement, stageHeaderHtml } from './16_html_shell.js';

/** @import { StageHeaderMeasurements, TraceLayoutItem, TraceLayoutModel, TraceLayoutRange } from './types/layout' */
/** @import { TraceLayoutRow, TraceRuleLayoutInterval, TraceRuleLayoutItem } from './types/layout' */
/** @import { TraceRuleLayoutItemInput, TraceStageLayout, TraceVisibleStageLayout } from './types/layout' */

/* Horizontal layout measurement and the canonical virtual layout model. */

function clearTraceLayoutModel() {
    const runtime = virtualRuntime();
    runtime.traceLayoutModel = null;
    runtime.traceScrollWidthCache = null;
    runtime.lastVirtualRefresh = null;
}

/** @type {StageHeaderMeasurements | null} */
let stageHeaderMeasurements = null;

function invalidateStageHeaderMeasurements() {
    stageHeaderMeasurements = null;
}

/** @returns {ReadonlyMap<number, number>} */
function measureStageHeaderWidths() {
    /** @type {number[]} */
    const stages = [];
    for (let si = 0; si < currentStageCount(); si++) {
        if (stageVisible(si) && effectiveStageOpen(si)) stages.push(si);
    }
    if (stages.length === 0) return new Map();
    // One empty header supplies actual chrome and inherited fonts. Text widths
    // are cached by generation/font metrics, never by mounted stage geometry:
    // virtualization must not change the horizontal range while scrolling.
    const representative = stages.find(stageHasRules) ?? stages[0];
    const surface = document.createElement('div');
    surface.className = 'stage-header-measure';
    surface.inert = true;
    surface.setAttribute('aria-hidden', 'true');
    surface.innerHTML = stageHeaderHtml(representative);
    const header = /** @type {HTMLElement} */ (surface.firstElementChild);
    const name = /** @type {HTMLElement | null} */ (header.querySelector('.stage-hdr-name'));
    const count = /** @type {HTMLElement | null} */ (header.querySelector('.stage-hdr-count'));
    if (!name || !count) throw new Error('Stage header measurement is missing its text elements');
    name.textContent = '';
    count.textContent = '';
    document.body.appendChild(surface);
    try {
        const nameStyle = window.getComputedStyle(name);
        const countStyle = window.getComputedStyle(count);
        const toggle = /** @type {HTMLElement | null} */ (header.querySelector('.stage-toggle-btn'));
        const toggleStyle = toggle ? window.getComputedStyle(toggle) : null;
        const toggleWidth = toggle && toggleStyle ? toggle.getBoundingClientRect().width +
            parseFloat(toggleStyle.marginLeft) + parseFloat(toggleStyle.marginRight) : 0;
        const chrome = header.getBoundingClientRect().width - toggleWidth;
        const fontMetrics = /** @param {CSSStyleDeclaration} style @returns {readonly string[]} */ (style) =>
            [style.fontStyle, style.fontWeight, style.fontSize, style.fontFamily, style.fontStretch,
                style.fontKerning, style.fontVariant, style.fontFeatureSettings, style.letterSpacing];
        const signature = JSON.stringify([fontMetrics(nameStyle), fontMetrics(countStyle), chrome, toggleWidth]);
        const generation = currentTraceGeneration();
        if (stageHeaderMeasurements?.generation !== generation || stageHeaderMeasurements.signature !== signature) {
            stageHeaderMeasurements = { generation, signature, widths: new Map() };
        }
        const widths = stageHeaderMeasurements.widths;
        const missing = stages.filter(si => !widths.has(si));
        // DOM shaping agrees with the displayed header in every engine,
        // including ligatures, CJK fallback fonts and variable font weights.
        // Bound temporary nodes, and finish each batch's writes before reads.
        for (let start = 0; start < missing.length; start += 128) {
            const batch = missing.slice(start, start + 128).map(si => {
                const title = document.createElement('span'), total = document.createElement('span');
                title.className = 'stage-hdr-name';
                total.className = 'stage-hdr-count';
                title.style.cssText = total.style.cssText = 'position:absolute;display:block;width:max-content';
                title.textContent = traceStageName(si);
                total.textContent = '(' + traceStageRuleCount(si) + ')';
                header.append(title, total);
                return { si, title, total };
            });
            for (const { si, title, total } of batch) {
                widths.set(si, Math.ceil(chrome + (stageHasRules(si) ? toggleWidth : 0) +
                    title.getBoundingClientRect().width + total.getBoundingClientRect().width) + 1);
            }
            for (const { title, total } of batch) {
                title.remove();
                total.remove();
            }
        }
        return widths;
    } finally {
        surface.remove();
    }
}

/**
 * @param {number} globalLeft
 * @returns {TraceLayoutRow}
 */
function createLayoutRow(globalLeft) {
    return {
        globalLeft,
        width: 0,
        items: []
    };
}

/**
 * @param {TraceLayoutRow} row
 * @param {TraceRuleLayoutItemInput} item
 * @param {number} gapAfter
 */
function addLayoutRowItem(row, item, gapAfter) {
    /** @type {TraceLayoutItem} */
    const positioned = {
        ...item,
        globalLeft: row.globalLeft + row.width,
        gapAfter
    };
    row.items.push(positioned);
    row.width += positioned.width + positioned.gapAfter;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {number} ruleWidth
 * @returns {TraceRuleLayoutItemInput}
 */
function ruleRowItem(si, gi, ri, ruleWidth) {
    return {
        kind: 'rule',
        si,
        gi,
        ri,
        key: ruleKey(si, gi, ri),
        width: effectiveRuleOpen(si, gi, ri) ? ruleWidth : RULE_COLLAPSED_WIDTH
    };
}

/**
 * @param {number} si
 * @param {number} globalLeft
 * @param {number} ruleWidth
 * @returns {TraceLayoutRow}
 */
function buildStageRuleRowModel(si, globalLeft, ruleWidth) {
    const row = createLayoutRow(globalLeft);
    const groupsInStage = groupCount(si);

    for (let gi = 0; gi < groupsInStage; gi++) {
        const count = groupRuleCount(si, gi);
        for (let ri = 0; ri < count; ri++) {
            const last = gi === groupsInStage - 1 && ri === count - 1;
            addLayoutRowItem(row, ruleRowItem(si, gi, ri, ruleWidth), last ? 0 : RULE_GAP_WIDTH);
        }
    }
    return row;
}

/**
 * @param {TraceRuleLayoutItem} item
 * @returns {TraceRuleLayoutInterval}
 */
function ruleIntervalForItem(item) {
    return {
        si: item.si,
        gi: item.gi,
        ri: item.ri,
        left: item.globalLeft,
        right: item.globalLeft + item.width,
        width: item.width
    };
}

/** @returns {TraceLayoutModel} */
function buildTraceLayoutModel() {
    const headerWidths = measureStageHeaderWidths();
    const ruleWidth = currentRuleWidthPx();
    const paddingLeft = tracePaddingPx('left');
    const paddingRight = tracePaddingPx('right');
    /** @type {TraceStageLayout[]} */
    const stages = [];
    /** @type {TraceVisibleStageLayout[]} */
    const visibleStages = [];
    /** @type {Map<string, TraceRuleLayoutInterval>} */
    const rules = new Map();
    let left = paddingLeft;

    for (let si = 0; si < currentStageCount(); si++) {
        if (!stageVisible(si)) {
            stages.push({
                hidden: true,
                si,
                open: false,
                left,
                width: 0,
                row: null
            });
            continue;
        }

        const open = effectiveStageOpen(si);
        const hasRules = stageHasRules(si);
        const row = open && hasRules
            ? buildStageRuleRowModel(si, left + STAGE_ROW_FRAME_WIDTH, ruleWidth)
            : null;
        // The measured row already includes every rule and gap. Never
        // compute a second width from a snapshot of expansion flags.
        const width = open ? Math.max(headerWidths.get(si) ?? 0,
            row ? row.width + 2 * STAGE_ROW_FRAME_WIDTH : EMPTY_STAGE_EXPANDED_WIDTH)
            : STAGE_COLLAPSED_WIDTH;

        /** @type {TraceVisibleStageLayout} */
        const stage = open
            ? { hidden: false, si, open: true, left, width, row }
            : { hidden: false, si, open: false, left, width, row: null };
        stages.push(stage);
        visibleStages.push(stage);
        if (row) for (const item of row.items) rules.set(item.key, ruleIntervalForItem(item));
        left += width + STAGE_GAP_WIDTH;
    }

    return {
        stages,
        visibleStages,
        rules,
        paddingLeft,
        paddingRight,
        totalWidth: left + paddingRight
    };
}

/** @returns {TraceLayoutModel} */
function rebuildTraceLayoutModel() {
    const model = buildTraceLayoutModel();
    virtualRuntime().traceLayoutModel = model;
    return model;
}

/** @returns {TraceLayoutModel} */
function getTraceLayoutModel() {
    return virtualRuntime().traceLayoutModel ?? rebuildTraceLayoutModel();
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {TraceRuleLayoutInterval | null}
 */
function ruleLayoutInterval(si, gi, ri) {
    return getTraceLayoutModel().rules.get(ruleKey(si, gi, ri)) ?? null;
}

/**
 * @param {string} value
 * @param {string} property
 * @returns {number}
 */
function requiredCssPixels(value, property) {
    const pixels = parseFloat(value);
    if (!Number.isFinite(pixels)) {
        throw new Error('Required CSS length ' + property + ' is not numeric');
    }
    return pixels;
}

/** @returns {number} */
function currentRuleWidthPx() {
    const raw = window.getComputedStyle(document.documentElement)
        .getPropertyValue('--rule-width');
    return Math.max(COMPACT_RULE_MIN, Math.round(requiredCssPixels(raw, '--rule-width')));
}

/**
 * @param {'left' | 'right'} side
 * @returns {number}
 */
function tracePaddingPx(side) {
    const style = window.getComputedStyle(/** @type {HTMLElement} */ (requiredShellElement('trace-canvas')));
    const property = side === 'right' ? 'padding-right' : 'padding-left';
    return requiredCssPixels(style.getPropertyValue(property), property);
}

/**
 * @param {Pick<TraceLayoutItem, 'globalLeft' | 'width'>} item
 * @param {TraceLayoutRange} range
 * @returns {boolean}
 */
function itemIntersectsRange(item, range) {
    return item.globalLeft + item.width >= range.left && item.globalLeft <= range.right;
}

export {
    clearTraceLayoutModel,
    invalidateStageHeaderMeasurements,
    getTraceLayoutModel,
    rebuildTraceLayoutModel,
    ruleLayoutInterval,
    currentRuleWidthPx,
    tracePaddingPx,
    itemIntersectsRange
};
