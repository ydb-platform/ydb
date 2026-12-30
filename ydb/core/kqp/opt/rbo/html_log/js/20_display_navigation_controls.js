import { TraceStore } from './02_trace_store.js';
import { TraceState } from './03_trace_state.js';
import { traceBrowserStorage, traceStorageGet, traceStorageSet } from './04_core_services.js';
import { currentUiState } from './12_runtime.js';
import {
    currentStageCount,
    currentTraceStore,
    effectiveRuleOpen,
    effectiveStageOpen,
    ruleKey,
    ruleRef
} from './12_trace_access.js';
import { getTraceLayoutModel } from './13_layout_model.js';
import { invalidateTraceLayout } from './13_layout_updates.js';
import { shouldVirtualizeStageShellsForCurrentTrace } from './14_projection_state.js';
import { refreshVirtualRowsNow, scheduleVirtualRowsRefresh } from './14_virtual_update.js';
import {
    ruleVisibleEnoughForNavigation,
    scrollRuleIntoView,
    withLayoutViewportStability,
    withTraceHorizontalScrollLock
} from './15_trace_viewport_anchor.js';
import { cycleLabels, requiredShellElement } from './16_html_shell.js';
import {
    requestRuleTreeRenderIfVisible,
    scheduleRuleVisibilityCheck,
    scheduleStageRuleVisibilityChecks,
    scheduleVisibleRuleRenderScan
} from './18_rule_render_scheduler.js';
import { updateBulkDetailControls, updateRuleFeatureButtons } from './18_rule_ui_controls.js';
import { syncFullscreenOverlay } from './19_fullscreen_overlay.js';
import { currentSearchQuery } from './21_runtime_search.js';
import { refreshSearchStateForCurrentLayout, thawSearchMatches } from './21_search_results.js';
import { scheduleDiffMoveArrows } from './22_diff_view_arrows.js';

/** @import { TraceLayoutTransactionAdapter } from './types/actions' */
/** @import { TraceLayoutRange } from './types/layout' */
/** @import { GlobalCycleState, LayoutTransitionDisplayOptions, RuntimeDisposerOwner } from './types/runtime' */
/** @import { ThemeName, ThemeSelection, TraceLayoutSnapshot, TraceLocalLayoutCommand } from './types/runtime' */
/** @import { TraceRevealLayoutCommand, TraceStableLayoutCommand, TraceTransitionSummary } from './types/runtime' */

/* ══════════════════════════════════════════════════════════════
   Display updates (expand/collapse for stage, group, rule)
   ══════════════════════════════════════════════════════════════ */

/** @param {number} si */
function updateStageDisplay(si) {
    const colEl = document.getElementById('stage-col-' + si);
    const expEl = document.getElementById('stage-exp-' + si);
    if (colEl === null || expEl === null) return;
    const open = effectiveStageOpen(si);
    colEl.style.display = open ? 'none' : 'flex';
    expEl.style.display = open ? 'flex' : 'none';
    scheduleVirtualRowsRefresh();
    scheduleDiffMoveArrows();
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function updateRuleDisplay(si, gi, ri) {
    // The row reconciler owns both the cell classes and their contents.
    // Keep the old DOM intact until its scroll state has been captured.
    if (effectiveRuleOpen(si, gi, ri)) {
        scheduleRuleVisibilityCheck(si, gi, ri);
    }
    scheduleVirtualRowsRefresh();
    scheduleDiffMoveArrows();
}

/** @returns {boolean} */
function useVirtualizedDisplayRefresh() {
    return shouldVirtualizeStageShellsForCurrentTrace();
}

function updateAllDisplays() {
    invalidateTraceLayout();
    if (!useVirtualizedDisplayRefresh()) {
        for (let si = 0; si < currentStageCount(); si++) {
            updateStageDisplay(si);
        }
    }
    refreshVirtualRowsNow();
    scheduleVisibleRuleRenderScan();
    updateCycleButtonLabel();
    scheduleDiffMoveArrows();
    syncFullscreenOverlay();
}

/**
 * @param {TraceTransitionSummary} change
 * @returns {boolean}
 */
function refreshLayoutTransition(change) {
    if (!change.changed) return false;
    invalidateTraceLayout();
    if (useVirtualizedDisplayRefresh()) {
        scheduleVirtualRowsRefresh();
        return true;
    }

    const store = currentTraceStore();
    change.stages.forEach(function(stageId) {
        const si = TraceStore.requiredStageIndex(store, stageId);
        updateStageDisplay(si);
        if (effectiveStageOpen(si)) scheduleStageRuleVisibilityChecks(si);
    });
    change.rules.forEach(function(handle) {
        const ref = TraceStore.requiredLocationByHandle(store, handle).ref;
        updateRuleDisplay(ref.si, ref.gi, ref.ri);
        updateRuleFeatureButtons(ref.si, ref.gi, ref.ri);
    });
    return true;
}

/**
 * @param {TraceTransitionSummary} change
 * @param {LayoutTransitionDisplayOptions} [options]
 */
function refreshLayoutTransitionDisplays(
    change,
    options = {}
) {
    if (!refreshLayoutTransition(change)) return;
    refreshVirtualRowsNow();
    scheduleVisibleRuleRenderScan();
    if (options.deferDiffMoveArrows) {
        updateCycleButtonLabel();
        return;
    }
    updateCycleButtonLabel();
    scheduleDiffMoveArrows();
}

/* Where a toggled stage or rule lies after its layout change. */

/**
 * @param {TraceLocalLayoutCommand} command
 * @returns {TraceLayoutRange | null}
 */
function localCommandInterval(command) {
    const store = currentTraceStore();
    const model = getTraceLayoutModel();
    switch (command.type) {
        case 'toggle-rule': {
            const ref = TraceStore.requiredLocationByHandle(store, command.ruleHandle).ref;
            return model.rules.get(ruleKey(ref.si, ref.gi, ref.ri)) ?? null;
        }
        case 'toggle-stage':
        case 'toggle-stage-rules': {
            const stage = model.stages.at(TraceStore.requiredStageIndex(store, command.stageId));
            return stage === undefined || stage.hidden ? null : { left: stage.left, right: stage.left + stage.width };
        }
    }
}

/** @type {TraceLayoutTransactionAdapter} */
const TraceLayoutCommit = (function() {
    /**
     * @param {TraceLocalLayoutCommand} command
     * @returns {boolean}
     */
    function local(command) {
        thawSearchMatches();
        const changed = withTraceHorizontalScrollLock(/** @returns {boolean} */ function() {
            return TraceState.commitLayoutCommand(
                currentUiState(),
                command,
                refreshLayoutTransition
            );
        }, () => localCommandInterval(command));
        if (changed) {
            refreshSearchStateForCurrentLayout();
            updateCycleButtonLabel();
        }
        return changed;
    }

    /**
     * @param {TraceStableLayoutCommand} command
     * @returns {boolean}
     */
    function stable(command) {
        thawSearchMatches();
        return withLayoutViewportStability(function() {
            return TraceState.commitLayoutCommand(
                currentUiState(),
                command,
                /** @param {TraceTransitionSummary} change @returns {boolean} */ function(change) {
                    refreshLayoutTransitionDisplays(change);
                    return change.changed;
                }
            );
        });
    }

    /**
     * @param {TraceRevealLayoutCommand} command
     * @returns {boolean}
     */
    function reveal(command) {
        return TraceState.commitLayoutCommand(
            currentUiState(),
            command,
            /** @param {TraceTransitionSummary} change @returns {boolean} */ function(change) {
                if (!refreshLayoutTransition(change)) return false;
                refreshVirtualRowsNow();
                updateCycleButtonLabel();
                scheduleDiffMoveArrows();
                return true;
            }
        );
    }

    return Object.freeze({ local, reveal, stable });
})();

/* ══════════════════════════════════════════════════════════════
   Navigation
   ══════════════════════════════════════════════════════════════ */

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function ensureRuleVisible(si, gi, ri) {
    TraceLayoutCommit.reveal({
        type: 'open-rule-path',
        ruleHandle: TraceStore.ruleHandle(currentTraceStore(), si, gi, ri)
    });
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function settleNavigatedRule(si, gi, ri) {
    if (!ruleVisibleEnoughForNavigation(ruleRef(si, gi, ri))) {
        scrollRuleIntoView(ruleRef(si, gi, ri));
    }
    requestRuleTreeRenderIfVisible(si, gi, ri, currentSearchQuery(), false);
}

/* ══════════════════════════════════════════════════════════════
   Global cycle (expand/collapse all)
   ══════════════════════════════════════════════════════════════ */

function updateCycleButtonLabel() {
    const btn = /** @type {HTMLButtonElement} */ (requiredShellElement('cycle-button'));
    const labelEl = /** @type {HTMLElement} */ (requiredShellElement('cycle-label'));
    const numEl = /** @type {HTMLElement} */ (requiredShellElement('cycle-number'));
    /** @type {GlobalCycleState} */
    const nextState = TraceState.nextGlobalCycleState(currentUiState());
    const label = cycleLabels[nextState];
    labelEl.textContent = label;
    numEl.textContent = String(nextState);
    btn.setAttribute('title', label);
    btn.setAttribute('aria-label', label);
}

const themeFamilies = /** @type {const} */ ([
    { id: 'stone', light: 'stone-light', dark: 'stone-dark' },
    { id: 'slate', light: 'slate-light', dark: 'slate-dark' },
    { id: 'monokai', light: 'monokai-light', dark: 'monokai' },
    { id: 'modus', light: 'modus-operandi', dark: 'modus-vivendi' }
]);

/** @typedef {(typeof themeFamilies)[number]} ThemeFamily */

/** @type {readonly ThemeName[]} */
const themeNames = themeFamilies.flatMap(function(family) {
    return [family.light, family.dark];
});
/** @type {readonly ThemeSelection[]} */
const themeSelections = themeFamilies.flatMap(function(family) {
    return [family.id, family.light, family.dark];
});
// A family id follows the OS color scheme; a theme name is an explicit mode.
/** @type {ThemeSelection} */
let themeSelection = themeFamilies[0].id;

/** @returns {boolean} */
function systemPrefersDarkTheme() {
    return typeof window.matchMedia !== 'function' ||
        window.matchMedia('(prefers-color-scheme: dark)').matches;
}

/**
 * @param {ThemeSelection} theme
 * @returns {ThemeFamily}
 */
function themeFamilyForTheme(theme) {
    for (const family of themeFamilies) {
        if (theme === family.id || theme === family.light || theme === family.dark) {
            return family;
        }
    }
    throw new Error('Unknown optimizer trace theme: ' + theme);
}

/** @returns {ThemeName} */
function currentAppliedTheme() {
    for (const theme of themeNames) {
        if (document.body.classList.contains('theme-' + theme)) {
            return theme;
        }
    }
    throw new Error('The optimizer trace theme class is missing');
}

/**
 * @param {ThemeName} theme
 * @returns {boolean}
 */
function isThemeDark(theme) {
    return themeFamilyForTheme(theme).dark === theme;
}

/**
 * @param {ThemeSelection} theme
 * @param {boolean} darkPreferred
 * @returns {ThemeName}
 */
function themeForSelection(theme, darkPreferred) {
    const family = themeFamilyForTheme(theme);
    if (theme === family.light || theme === family.dark) {
        return theme;
    }
    return darkPreferred ? family.dark : family.light;
}

/**
 * @param {string | null} value
 * @returns {ThemeSelection}
 */
function themeFromStorage(value) {
    for (const theme of themeSelections) {
        if (value === theme) return theme;
    }
    return themeFamilies[0].id;
}

/** @param {ThemeName} theme */
function updateThemeControls(theme) {
    const select = /** @type {HTMLSelectElement} */ (requiredShellElement('theme-select'));
    const lightBtn = /** @type {HTMLButtonElement} */ (requiredShellElement('theme-light-button'));
    const darkBtn = /** @type {HTMLButtonElement} */ (requiredShellElement('theme-dark-button'));
    const family = themeFamilyForTheme(theme);
    const darkActive = theme === family.dark;

    select.value = family.id;
    lightBtn.classList.toggle('active', !darkActive);
    lightBtn.setAttribute('aria-pressed', darkActive ? 'false' : 'true');
    lightBtn.title = 'Use light mode';
    darkBtn.classList.toggle('active', darkActive);
    darkBtn.setAttribute('aria-pressed', darkActive ? 'true' : 'false');
    darkBtn.title = 'Use dark mode';
}

/**
 * @param {ThemeSelection} selection
 * @param {boolean} persist
 */
function applyTheme(selection, persist) {
    const theme = themeForSelection(selection, systemPrefersDarkTheme());
    themeSelection = selection;
    for (const name of themeNames) {
        document.body.classList.remove('theme-' + name);
    }
    document.body.classList.add('theme-' + theme);
    invalidateTraceLayout();
    scheduleVirtualRowsRefresh();

    updateThemeControls(theme);

    if (persist) {
        traceStorageSet(traceBrowserStorage('localStorage'), 'optimizerTraceTheme', selection);
    }
}

/** @returns {boolean} */
function themeFollowsSystem() {
    return themeFamilyForTheme(themeSelection).id === themeSelection;
}

function followSystemTheme() {
    if (themeFollowsSystem()) applyTheme(themeSelection, false);
}

/** @param {RuntimeDisposerOwner} listeners */
function initTheme(listeners) {
    const savedTheme = traceStorageGet(
        traceBrowserStorage('localStorage'),
        'optimizerTraceTheme'
    );
    applyTheme(themeFromStorage(savedTheme), false);
    if (typeof window.matchMedia !== 'function') return;
    const query = window.matchMedia('(prefers-color-scheme: dark)');
    query.addEventListener('change', followSystemTheme);
    listeners.add(function disposeSystemThemeListener() {
        query.removeEventListener('change', followSystemTheme);
    });
}

/* ══════════════════════════════════════════════════════════════
   Layout state save/restore (for search and diff)
   ══════════════════════════════════════════════════════════════ */

/** @returns {TraceLayoutSnapshot} */
function saveLayoutState() {
    return TraceState.snapshotLayout(currentUiState());
}

/**
 * @param {TraceLayoutSnapshot} snapshot
 * @returns {TraceTransitionSummary}
 */
function applyLayoutState(snapshot) {
    const change = TraceState.applyLayoutState(currentUiState(), snapshot);
    updateBulkDetailControls();
    return change;
}

export {
    applyLayoutState,
    applyTheme,
    currentAppliedTheme,
    ensureRuleVisible,
    initTheme,
    isThemeDark,
    refreshLayoutTransitionDisplays,
    saveLayoutState,
    settleNavigatedRule,
    themeFamilyForTheme,
    themeFollowsSystem,
    themeForSelection,
    TraceLayoutCommit,
    updateAllDisplays,
    updateCycleButtonLabel,
    updateRuleDisplay,
    updateStageDisplay,
    useVirtualizedDisplayRefresh
};
