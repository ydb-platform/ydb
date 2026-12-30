import { TraceModel } from './01_trace_data.js';
import { TraceStore } from './02_trace_store.js';
import { createRuntimeOwner } from './12_runtime_jobs.js';
import { currentTraceStore, ruleRef, traceRuleInfo, validRuleRef } from './12_trace_access.js';
import { ViewSessionStore } from './12_view_sessions.js';

/** @import { FieldDetailsInfoTabView, FieldDetailsState, InfoFieldDetailsTableRow } from './types/details' */
/** @import { InfoRenderOptions, InfoRenderOptionsInput, InfoTabView, InfoTabsModel } from './types/details' */
/** @import { InitialInfoLink, PinnedFieldDetails, RenderedInfoSection, RuleInfoTabSession } from './types/details' */
/** @import { RulePanelLazyRuntime } from './types/details' */
/** @import { InfoGraphTarget, InfoTab, PlanNode, PlanNodeId, RuleRef } from './types/model' */
/** @import { ViewSessionScopePolicy } from './types/runtime' */

/* Rule-panel render state and info-tab session models. */

const INFO_FIELD_DETAILS_TAB_KEY = 'details:draft';
const INFO_FIELD_DETAILS_PINNED_TAB_PREFIX = 'details:pinned:';

/**
 * @template {FieldDetailsState} T
 * @param {T} state
 * @returns {T}
 */
function cloneFieldDetailsState(state) {
    return { ...state };
}

/**
 * @param {RuleInfoTabSession} session
 * @returns {RuleInfoTabSession}
 */
function cloneRuleInfoTabSession(session) {
    return {
        ...session,
        fieldDetails: session.fieldDetails === null
            ? null
            : cloneFieldDetailsState(session.fieldDetails),
        pinnedFieldDetails: session.pinnedFieldDetails.map(cloneFieldDetailsState),
        switchers: new Map(session.switchers)
    };
}

/**
 * @param {RuleInfoTabSession} session
 * @param {boolean} columnsOnly
 * @returns {RuleInfoTabSession}
 */
function reconcileRuleInfoTabSession(session, columnsOnly) {
    const next = emptyRuleInfoTabSession();
    next.preferredHeight = session.preferredHeight;
    if (columnsOnly) {
        // Producer tabs keep their identity. Field details refer to nodes
        // from the previous projection and must be opened on the new nodes.
        if (session.activeTabKey.startsWith('producer:')) next.activeTabKey = session.activeTabKey;
        if (session.initialLink) next.initialLink = session.initialLink;
        next.switchers = session.switchers;
        if (session.symbols) next.symbols = session.symbols;
    }
    return next;
}

const RuleInfoTabSessions =
    ViewSessionStore.createRuleScope(
        'rule-info-tabs',
        /** @type {ViewSessionScopePolicy<RuleInfoTabSession>} */ ({
            clone: cloneRuleInfoTabSession,
            reconcileDocument: reconcileRuleInfoTabSession
        })
    );

const RulePanelLazyRuntimeOwner = createRuntimeOwner(/** @returns {RulePanelLazyRuntime} */ function createState() {
    return {
        ruleRenderQueue: [],
        queuedRuleRenders: Object.create(null),
        pendingVisibleRuleChecks: Object.create(null)
    };
});

/**
 * @param {InfoRenderOptionsInput} [options]
 * @returns {InfoRenderOptions}
 */
function normalizeInfoRenderOptions(
    options = {}
) {
    return {
        idScope: options.idScope ?? '',
        disableSectionIds: options.disableSectionIds ?? false,
        sharedSectionIndex: options.sharedSectionIndex ?? null,
        embedded: options.embedded ?? false,
        domIndex: options.domIndex ?? null,
        switcherPath: options.switcherPath ?? '',
        switcherDepth: options.switcherDepth ?? 0
    };
}

/** @returns {RulePanelLazyRuntime} */
function rulePanelLazyRuntime() {
    return RulePanelLazyRuntimeOwner.read();
}

/** @returns {RuleInfoTabSession} */
function emptyRuleInfoTabSession() {
    return {
        activeTabKey: '',
        fieldDetails: null,
        pinnedFieldDetails: [],
        preferredHeight: null,
        switchers: /** @type {Map<string, number>} */ (new Map())
    };
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {RuleInfoTabSession}
 */
function ruleInfoTabSession(si, gi, ri) {
    return RuleInfoTabSessions.getOrCreate(
        ruleRef(si, gi, ri),
        emptyRuleInfoTabSession
    );
}

/**
 * @param {RuleRef} ref
 * @param {InitialInfoLink} link
 */
function seedInfoLink(ref, link) {
    const session = ruleInfoTabSession(ref.si, ref.gi, ref.ri);
    session.activeTabKey = 'producer:' + link.tab;
    if (link.symbol) session.symbols = { filter: link.symbol, page: 0 };
    if (!link.tabOnly) session.initialLink = link;
}

/**
 * @param {RuleRef} ref
 * @param {InfoTab[]} tabs
 * @returns {InitialInfoLink | undefined}
 */
function takeInitialInfoLink(ref, tabs) {
    const session = existingRuleInfoTabSession(ref.si, ref.gi, ref.ri);
    if (!session?.initialLink) return;
    const link = session.initialLink;
    delete session.initialLink;
    if (session.activeTabKey !== 'producer:' + link.tab) return;
    const section = tabs.at(link.tab)?.sections.at(link.section);
    const id = link.graphNode ?? link.graphEdge;
    if (id !== undefined && section?.type === 'switcher') {
        const paths = TraceModel.infoGraphPaths(section, link.graphNode !== undefined ? 'graphNode' : 'graphEdge', id);
        if (paths.length !== 1) return;
        let key = infoSwitcherSectionPath(session.activeTabKey, link.section);
        for (const step of paths[0]) {
            session.switchers.set(key, step.option);
            key = infoSwitcherSectionPath(infoSwitcherDescendantPath(key, step.option), step.section);
        }
    }
    return link;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {RuleInfoTabSession | null}
 */
function existingRuleInfoTabSession(si, gi, ri) {
    return RuleInfoTabSessions.get(ruleRef(si, gi, ri));
}

/**
 * @param {RuleRef} ref
 * @returns {number | null}
 */
function ruleInfoPanelPreferredHeight(ref) {
    return existingRuleInfoTabSession(ref.si, ref.gi, ref.ri)?.preferredHeight ?? null;
}

/**
 * @param {RuleRef} ref
 * @param {number | null} height
 */
function setRuleInfoPanelPreferredHeight(ref, height) {
    ruleInfoTabSession(ref.si, ref.gi, ref.ri).preferredHeight = height;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {Map<string, number>}
 */
function ruleInfoSwitcherSession(si, gi, ri) {
    return ruleInfoTabSession(si, gi, ri).switchers;
}

/**
 * @param {PlanNodeId} nodeId
 * @param {number} metaIndex
 * @returns {string}
 */
function infoFieldDetailsContentKey(nodeId, metaIndex) {
    return nodeId + ':' + metaIndex;
}

/**
 * @param {PlanNodeId} nodeId
 * @param {number} metaIndex
 * @returns {string}
 */
function infoFieldDetailsPinnedTabKey(nodeId, metaIndex) {
    return INFO_FIELD_DETAILS_PINNED_TAB_PREFIX +
        infoFieldDetailsContentKey(nodeId, metaIndex);
}

/**
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function ruleHasOpenInfoDetails(ref) {
    const session = existingRuleInfoTabSession(ref.si, ref.gi, ref.ri);
    if (!session) return false;

    return session.fieldDetails !== null || session.pinnedFieldDetails.length > 0;
}

/**
 * @param {InfoTabsModel | null} model
 * @param {string} tabKey
 * @returns {boolean}
 */
function modelHasInfoTabKey(model, tabKey) {
    if (!model) return false;
    for (let i = 0; i < model.tabs.length; i++) {
        if (model.tabs[i].key === tabKey) return true;
    }
    return false;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {PlanNode} node
 * @param {number} metaIndex
 */
function setRuleInfoFieldDetails(si, gi, ri, node, metaIndex) {
    const session = ruleInfoTabSession(si, gi, ri);
    const previous = session.activeTabKey && session.activeTabKey !== INFO_FIELD_DETAILS_TAB_KEY
        ? session.activeTabKey
        : (session.fieldDetails ? session.fieldDetails.previousTabKey : '');
    session.fieldDetails = {
        key: INFO_FIELD_DETAILS_TAB_KEY,
        node: node,
        metaIndex: metaIndex,
        previousTabKey: previous,
        pinned: false
    };
    session.activeTabKey = INFO_FIELD_DETAILS_TAB_KEY;

}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} tabKey
 * @returns {boolean}
 */
function pinRuleInfoFieldDetails(si, gi, ri, tabKey) {
    if (!validRuleRef(si, gi, ri)) return false;

    if (tabKey !== INFO_FIELD_DETAILS_TAB_KEY) return false;

    const session = ruleInfoTabSession(si, gi, ri);
    const draft = session.fieldDetails;
    if (!draft) return false;

    /** @type {PinnedFieldDetails} */
    const pinned = {
        key: infoFieldDetailsPinnedTabKey(draft.node.id, draft.metaIndex),
        node: draft.node,
        metaIndex: draft.metaIndex,
        previousTabKey: draft.previousTabKey,
        pinned: true
    };

    let found = false;
    for (let i = 0; i < session.pinnedFieldDetails.length; i++) {
        if (session.pinnedFieldDetails[i].key === pinned.key) {
            found = true;
            break;
        }
    }
    if (!found) session.pinnedFieldDetails.push(pinned);

    session.fieldDetails = null;
    session.activeTabKey = pinned.key;

    return true;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} tabKey
 * @returns {boolean}
 */
function closeRuleInfoFieldDetails(si, gi, ri, tabKey) {
    if (!validRuleRef(si, gi, ri)) return false;

    const session = ruleInfoTabSession(si, gi, ri);

    const activeBefore = session.activeTabKey;
    if (!tabKey) return false;

    /** @type {FieldDetailsState | null} */
    let removed = null;
    if (tabKey === INFO_FIELD_DETAILS_TAB_KEY) {
        removed = session.fieldDetails;
        if (!removed) return false;
        session.fieldDetails = null;
    } else {
        const pinned = session.pinnedFieldDetails;
        for (let i = 0; i < pinned.length; i++) {
            const candidate = pinned[i];
            if (candidate.key === tabKey) {
                removed = candidate;
                pinned.splice(i, 1);
                break;
            }
        }
        if (!removed) return false;
    }

    const previous = removed.previousTabKey;
    const sections = traceRuleInfo(si, gi, ri);
    const model = infoTabsModel(sections, si, gi, ri);
    if (activeBefore !== removed.key && modelHasInfoTabKey(model, activeBefore)) {
        session.activeTabKey = activeBefore;
    } else if (modelHasInfoTabKey(model, previous)) {
        session.activeTabKey = previous;
    } else {
        session.activeTabKey = model ? model.tabs[0].key : '';
    }

    return true;
}

/**
 * @param {string} parentPath
 * @param {number} sectionIndex
 * @returns {string}
 */
function infoSwitcherSectionPath(parentPath, sectionIndex) {
    return parentPath + '/' + sectionIndex;
}

/**
 * @param {string} switcherPath
 * @param {number} optionIndex
 * @returns {string}
 */
function infoSwitcherDescendantPath(switcherPath, optionIndex) {
    return switcherPath + '@' + optionIndex;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} switcherKey
 * @returns {number}
 */
function activeInfoSwitcherIndex(si, gi, ri, switcherKey) {
    return ruleInfoSwitcherSession(si, gi, ri).get(switcherKey) ?? 0;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} switcherKey
 * @param {number} optionIndex
 * @returns {boolean}
 */
function setRuleInfoSwitcher(si, gi, ri, switcherKey, optionIndex) {
    if (!validRuleRef(si, gi, ri)) return false;

    const session = ruleInfoSwitcherSession(si, gi, ri);
    if ((session.get(switcherKey) ?? 0) === optionIndex) return false;
    session.set(switcherKey, optionIndex);

    return true;
}

/**
 * @param {PlanNode} node
 * @returns {RenderedInfoSection[]}
 */
function infoFieldDetailsSections(node) {
    const rows = TraceStore.nodeFieldRows(currentTraceStore(), node);
    /** @type {InfoFieldDetailsTableRow[]} */
    const plainRows = [];
    /** @type {RenderedInfoSection[]} */
    const sections = [{
        type: 'fieldDetailsHeader',
        label: node.op,
        // The complete label, which cards and tree rows may truncate.
        node
    }];

    for (let i = 0; i < rows.length; i++) {
        const row = rows[i];
        if (TraceStore.fieldRowHasDetails(row)) {
            sections.push({
                type: 'fieldDetailsGroup',
                key: TraceStore.fieldRowKey(row),
                metaIndex: i,
                details: TraceStore.fieldRowDetails(row)
            });
        } else {
            plainRows.push({
                key: TraceStore.fieldRowKey(row),
                value: TraceStore.fieldRowValue(row),
                metaIndex: i
            });
        }
    }

    if (plainRows.length) {
        sections.splice(1, 0, {
            type: 'fieldDetailsTable',
            node,
            rows: plainRows
        });
    }
    return sections;
}

/**
 * @param {FieldDetailsState} state
 * @returns {FieldDetailsInfoTabView}
 */
function infoFieldDetailsTab(state) {
    const node = state.node;
    /** @type {InfoGraphTarget} */
    const target = { type: 'node', nodeId: node.id };
    return {
        kind: 'field-details',
        key: state.key,
        switcherRootKey: 'field:' + infoFieldDetailsContentKey(node.id, state.metaIndex),
        title: node.op,
        state,
        targets: [target],
        primaryTarget: target,
        hoverMode: 'preview',
        sections: infoFieldDetailsSections(node)
    };
}

/**
 * @param {InfoTab[]} sections
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {InfoTabsModel | null}
 */
function infoTabsModel(sections, si, gi, ri) {
    /** @type {InfoTabView[]} */
    const tabs = [];
    for (let i = 0; i < sections.length; i++) {
        const section = sections[i];
        if (!TraceModel.infoSectionsHaveContent(section.sections)) continue;
        tabs.push({
            kind: 'producer',
            key: 'producer:' + i,
            switcherRootKey: 'producer:' + i,
            title: section.title,
            sections: section.sections,
            targets: section.targets ?? [],
            primaryTarget: section.primaryTarget ?? null,
            hoverMode: section.hoverMode,
            topIndex: i
        });
    }

    const session = ruleInfoTabSession(si, gi, ri);
    for (const pinned of session.pinnedFieldDetails) {
        tabs.push(infoFieldDetailsTab(pinned));
    }
    if (session.fieldDetails) tabs.push(infoFieldDetailsTab(session.fieldDetails));
    return tabs.length ? { tabs: [tabs[0], ...tabs.slice(1)] } : null;
}

/**
 * @param {InfoTabsModel} model
 * @param {string} tabKey
 * @returns {InfoTabView}
 */
function infoTabByKey(model, tabKey) {
    for (let i = 0; i < model.tabs.length; i++) {
        if (model.tabs[i].key === tabKey) return model.tabs[i];
    }
    throw new Error('Active info tab is not part of its model');
}

/**
 * @param {InfoTabsModel} model
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {InfoTabView}
 */
function activeInfoTab(model, si, gi, ri) {
    const session = ruleInfoTabSession(si, gi, ri);
    if (session.activeTabKey && modelHasInfoTabKey(model, session.activeTabKey)) {
        return infoTabByKey(model, session.activeTabKey);
    }
    const active = model.tabs[0];
    session.activeTabKey = active.key;
    return active;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} tabKey
 * @returns {boolean}
 */
function setRuleInfoTab(si, gi, ri, tabKey) {
    if (!validRuleRef(si, gi, ri)) return false;
    const sections = traceRuleInfo(si, gi, ri);
    const model = infoTabsModel(sections, si, gi, ri);
    if (!model) return false;

    if (!modelHasInfoTabKey(model, tabKey)) return false;

    const session = ruleInfoTabSession(si, gi, ri);
    if (session.activeTabKey === tabKey) return false;
    session.activeTabKey = tabKey;

    return true;
}

export {
    RulePanelLazyRuntimeOwner,
    activeInfoSwitcherIndex,
    activeInfoTab,
    closeRuleInfoFieldDetails,
    infoSwitcherDescendantPath,
    infoSwitcherSectionPath,
    infoTabsModel,
    normalizeInfoRenderOptions,
    pinRuleInfoFieldDetails,
    ruleHasOpenInfoDetails,
    ruleInfoPanelPreferredHeight,
    ruleInfoTabSession,
    rulePanelLazyRuntime,
    seedInfoLink,
    takeInitialInfoLink,
    setRuleInfoFieldDetails,
    setRuleInfoPanelPreferredHeight,
    setRuleInfoSwitcher,
    setRuleInfoTab
};
