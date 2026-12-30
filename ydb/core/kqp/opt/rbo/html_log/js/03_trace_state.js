/** @import { RuleHandle, RuleRef, StageId, TraceRule } from './types/model' */
/** @import { FullscreenMode, FullscreenUiState, GlobalCycleState, RuleFeature, RuleUiState } from './types/runtime' */
/** @import { TraceLayoutCommand, TraceLayoutSnapshot, TraceLayoutTransitionCommit } from './types/runtime' */
/** @import { TraceStoreData, TraceTransitionSummary, TraceUiState } from './types/runtime' */

const TraceState = (function() {
    /**
     * @param {TraceRule} rule
     * @returns {RuleUiState}
     */
    function ruleState(rule) {
        return {
            handle: rule.handle,
            kind: rule.type,
            open: false,
            fields: false,
            // The producer's pinned flag describes only its initial keys.
            // A different field selection can have values on other steps.
            pinned: rule.features.fields,
            info: rule.features.info && !(rule.features.tree && rule.features.infoCollapsed)
        };
    }

    /**
     * @param {TraceStoreData} store
     * @returns {TraceUiState}
     */
    function createInitialUiState(store) {
        const stages = store.stages.map(function(stage) {
            return {
                id: stage.id,
                open: stage.groups.length > 0,
                groups: stage.groups.map(function(group) {
                    return {
                        id: group.id,
                        rules: group.rules.map(ruleState)
                    };
                })
            };
        });
        /** @type {Map<StageId, number>} */
        const stageIndex = new Map();
        /** @type {Map<RuleHandle, RuleRef>} */
        const ruleIndex = new Map();
        stages.forEach(function(stage, si) {
            stageIndex.set(stage.id, si);
            stage.groups.forEach(function(group, gi) {
                group.rules.forEach(function(rule, ri) {
                    ruleIndex.set(rule.handle, { si, gi, ri });
                });
            });
        });
        return {
            stages,
            stageIndex,
            ruleIndex,
            fullscreen: { mode: null, currentRule: null }
        };
    }

    /**
     * @param {TraceUiState} uiState
     * @param {StageId} stageId
     * @returns {number}
     */
    function requiredStageIndex(uiState, stageId) {
        const si = uiState.stageIndex.get(stageId);
        if (si === undefined) throw new Error('Unknown trace stage identity: ' + stageId);
        return si;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {RuleHandle} handle
     * @returns {RuleRef}
     */
    function requiredRuleRef(uiState, handle) {
        const ref = uiState.ruleIndex.get(handle);
        if (ref === undefined) throw new Error('Unknown trace rule identity: ' + handle);
        return ref;
    }

    /**
     * @param {TraceUiState} uiState
     * @returns {TraceLayoutSnapshot}
     */
    function snapshotLayout(uiState) {
        return uiState.stages.map(function(stage) {
            return {
                id: stage.id,
                open: stage.open,
                groups: stage.groups.map(function(group) {
                    return {
                        id: group.id,
                        rules: group.rules.map(function(rule) {
                            return {
                                handle: rule.handle,
                                kind: rule.kind,
                                open: rule.open,
                                fields: rule.fields,
                                pinned: rule.pinned,
                                info: rule.info
                            };
                        })
                    };
                })
            };
        });
    }

    /** @returns {TraceTransitionSummary} */
    function transitionSummary() {
        return {
            changed: false,
            stages: /** @type {Set<StageId>} */ (new Set()),
            rules: /** @type {Set<RuleHandle>} */ (new Set())
        };
    }

    /**
     * @param {TraceTransitionSummary | null} target
     * @param {TraceTransitionSummary} source
     * @returns {TraceTransitionSummary}
     */
    function mergeTransitionSummary(target, source) {
        if (target === null) return source;

        target.changed = target.changed || source.changed;
        for (const si of source.stages) target.stages.add(si);
        for (const key of source.rules) target.rules.add(key);
        return target;
    }

    /**
     * @param {TraceTransitionSummary} change
     * @param {TraceUiState} uiState
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     */
    function markRule(change, uiState, si, gi, ri) {
        change.rules.add(uiState.stages[si].groups[gi].rules[ri].handle);
    }

    /**
     * @param {TraceTransitionSummary} change
     * @param {TraceUiState} uiState
     * @param {number} si
     * @param {boolean} open
     * @returns {boolean}
     */
    function setStageOpen(change, uiState, si, open) {
        const stage = uiState.stages[si];
        if (stage.open === open) return false;
        stage.open = open;
        change.changed = true;
        change.stages.add(stage.id);
        return true;
    }

    /**
     * @param {TraceTransitionSummary} change
     * @param {TraceUiState} uiState
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {boolean} open
     * @returns {boolean}
     */
    function setRuleOpen(change, uiState, si, gi, ri, open) {
        const rule = uiState.stages[si].groups[gi].rules[ri];
        if (rule.open === open) return false;
        rule.open = open;
        change.changed = true;
        markRule(change, uiState, si, gi, ri);
        return true;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {number} si
     * @returns {TraceTransitionSummary}
     */
    function toggleStage(uiState, si) {
        const change = transitionSummary();
        const stage = uiState.stages[si];
        setStageOpen(change, uiState, si, !stage.open);
        return change;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {number} si
     * @returns {boolean}
     */
    function stageAnyRuleOpen(uiState, si) {
        const stage = uiState.stages[si];
        for (const group of stage.groups) {
            for (const rule of group.rules) {
                if (rule.open) return true;
            }
        }
        return false;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {number} si
     * @returns {TraceTransitionSummary}
     */
    function toggleStageRules(uiState, si) {
        const change = transitionSummary();
        const stage = uiState.stages[si];
        if (stage.groups.length === 0) return change;

        const open = !stageAnyRuleOpen(uiState, si);
        for (let gi = 0; gi < stage.groups.length; gi++) {
            const group = stage.groups[gi];
            for (let ri = 0; ri < group.rules.length; ri++) {
                setRuleOpen(change, uiState, si, gi, ri, open);
            }
        }
        return change;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @returns {TraceTransitionSummary}
     */
    function toggleRule(uiState, si, gi, ri) {
        const change = transitionSummary();
        const rule = uiState.stages[si].groups[gi].rules[ri];
        setRuleOpen(change, uiState, si, gi, ri, !rule.open);
        return change;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {boolean} open
     * @returns {TraceTransitionSummary}
     */
    function setLayoutPanelsOpen(uiState, open) {
        const change = transitionSummary();
        for (let si = 0; si < uiState.stages.length; si++) {
            const stage = uiState.stages[si];
            setStageOpen(change, uiState, si, stage.groups.length > 0 && open);
            for (let gi = 0; gi < stage.groups.length; gi++) {
                const group = stage.groups[gi];
                for (let ri = 0; ri < group.rules.length; ri++) {
                    setRuleOpen(change, uiState, si, gi, ri, open);
                }
            }
        }
        return change;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @returns {TraceTransitionSummary}
     */
    function openRulePath(uiState, si, gi, ri) {
        return openRulePathForSearchMatch(uiState, si, gi, ri, true);
    }

    /**
     * @param {TraceUiState} uiState
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {boolean} expandRule
     * @returns {TraceTransitionSummary}
     */
    function openRulePathForSearchMatch(uiState, si, gi, ri, expandRule) {
        const change = transitionSummary();
        setStageOpen(change, uiState, si, true);
        if (expandRule) setRuleOpen(change, uiState, si, gi, ri, true);
        return change;
    }

    /**
     * @param {TraceUiState} uiState
     * @returns {GlobalCycleState}
     */
    function nextGlobalCycleState(uiState) {
        if (uiState.stages.some(stage => stage.groups.length && !stage.open)) return 1;
        return uiState.stages.some(stage => stage.groups.some(group =>
            group.rules.some(rule => !rule.open))) ? 2 : 0;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {GlobalCycleState} state
     * @returns {TraceTransitionSummary}
     */
    function applyGlobalCycleState(
        uiState,
        state,
        exact = false
    ) {
        if (state !== 1) return setLayoutPanelsOpen(uiState, state === 2);
        // Cycling preserves individually opened steps. The explicit "Stages
        // only" choice always folds them.
        const change = exact ? setLayoutPanelsOpen(uiState, false) : transitionSummary();
        uiState.stages.forEach((stage, si) => setStageOpen(change, uiState, si, stage.groups.length > 0));
        return change;
    }

    /**
     * @param {TraceTransitionSummary} change
     * @param {TraceUiState} uiState
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {RuleFeature} feature
     * @param {boolean} value
     * @returns {boolean}
     */
    function setRuleFeatureValue(change, uiState, si, gi, ri, feature, value) {
        const rule = uiState.stages[si].groups[gi].rules[ri];
        if (rule[feature] === value) return false;
        rule[feature] = value;
        change.changed = true;
        markRule(change, uiState, si, gi, ri);
        return true;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {RuleFeature} feature
     * @param {boolean} value
     * @returns {TraceTransitionSummary}
     */
    function setRuleFeature(uiState, si, gi, ri, feature, value) {
        const change = transitionSummary();
        setRuleFeatureValue(change, uiState, si, gi, ri, feature, value);
        return change;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {RuleFeature} feature
     * @returns {TraceTransitionSummary}
     */
    function toggleRuleFeature(uiState, si, gi, ri, feature) {
        const rule = uiState.stages[si].groups[gi].rules[ri];
        return setRuleFeature(uiState, si, gi, ri, feature, !rule[feature]);
    }

    /**
     * @param {TraceUiState} uiState
     * @returns {FullscreenUiState}
     */
    function fullscreenState(uiState) {
        return uiState.fullscreen;
    }

    /**
     * @param {TraceUiState} uiState
     * @returns {RuleRef | null}
     */
    function fullscreenCurrentRule(uiState) {
        const state = fullscreenState(uiState);
        return state.mode === null ? null : state.currentRule;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {FullscreenUiState} next
     */
    function setFullscreenState(uiState, next) {
        uiState.fullscreen = next;
    }

    /** @param {TraceUiState} uiState */
    function clearFullscreen(uiState) {
        uiState.fullscreen = { mode: null, currentRule: null };
    }

    /**
     * @param {TraceUiState} uiState
     * @param {FullscreenMode} mode
     * @returns {boolean}
     */
    function syncFullscreenMode(uiState, mode) {
        const state = uiState.fullscreen;
        if (state.mode === null || state.mode === mode) return false;
        uiState.fullscreen = { mode, currentRule: state.currentRule };
        return true;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {TraceLayoutSnapshot} snapshot
     * @returns {TraceTransitionSummary}
     */
    function applyLayoutState(uiState, snapshot) {
        const change = transitionSummary();
        const savedStages = new Map(snapshot.map(function(stage) {
            return /** @type {const} */ ([stage.id, stage]);
        }));
        for (let si = 0; si < uiState.stages.length; si++) {
            const liveStage = uiState.stages[si];
            const savedStage = savedStages.get(liveStage.id);
            if (savedStage === undefined) continue;
            setStageOpen(change, uiState, si, savedStage.open);

            const savedGroups = new Map(savedStage.groups.map(function(group) {
                return /** @type {const} */ ([group.id, group]);
            }));
            for (let gi = 0; gi < liveStage.groups.length; gi++) {
                const liveGroup = liveStage.groups[gi];
                const savedGroup = savedGroups.get(liveGroup.id);
                if (savedGroup === undefined) continue;

                const savedRules = new Map(savedGroup.rules.map(function(rule) {
                    return /** @type {const} */ ([rule.handle, rule]);
                }));
                for (let ri = 0; ri < liveGroup.rules.length; ri++) {
                    const liveRule = liveGroup.rules[ri];
                    const savedRule = savedRules.get(liveRule.handle);
                    if (savedRule === undefined || savedRule.kind !== liveRule.kind) continue;
                    setRuleOpen(change, uiState, si, gi, ri, savedRule.open);
                    setRuleFeatureValue(
                        change,
                        uiState,
                        si,
                        gi,
                        ri,
                        'fields',
                        savedRule.fields
                    );
                    setRuleFeatureValue(
                        change,
                        uiState,
                        si,
                        gi,
                        ri,
                        'pinned',
                        savedRule.pinned
                    );
                    setRuleFeatureValue(
                        change,
                        uiState,
                        si,
                        gi,
                        ri,
                        'info',
                        savedRule.info
                    );
                }
            }
        }
        return change;
    }

    /**
     * @param {TraceUiState} uiState
     * @param {TraceLayoutCommand} command
     * @param {TraceLayoutTransitionCommit} commit
     * @returns {boolean}
     */
    function commitLayoutCommand(uiState, command, commit) {
        switch (command.type) {
            case 'toggle-stage': {
                return commit(toggleStage(
                    uiState,
                    requiredStageIndex(uiState, command.stageId)
                ));
            }
            case 'toggle-stage-rules': {
                return commit(toggleStageRules(
                    uiState,
                    requiredStageIndex(uiState, command.stageId)
                ));
            }
            case 'toggle-rule': {
                const ref = requiredRuleRef(uiState, command.ruleHandle);
                return commit(toggleRule(uiState, ref.si, ref.gi, ref.ri));
            }
            case 'open-rule-path': {
                const ref = requiredRuleRef(uiState, command.ruleHandle);
                return commit(openRulePath(uiState, ref.si, ref.gi, ref.ri));
            }
            case 'apply-global-cycle-state':
                return commit(applyGlobalCycleState(uiState, command.state, command.exact));
        }
    }

    return {
        applyLayoutState,
        applyGlobalCycleState,
        clearFullscreen,
        commitLayoutCommand,
        createInitialUiState,
        fullscreenCurrentRule,
        fullscreenState,
        mergeTransitionSummary,
        nextGlobalCycleState,
        openRulePath,
        openRulePathForSearchMatch,
        setFullscreenState,
        setRuleFeature,
        setLayoutPanelsOpen,
        snapshotLayout,
        syncFullscreenMode,
        toggleRuleFeature
    };
})();

export { TraceState };
