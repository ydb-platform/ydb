import { createTraceActionContext } from './08_action_00_context.js';
import { createTraceLayoutActions } from './08_action_10_layout.js';
import { createTraceDetailActions } from './08_action_20_detail.js';
import { createTraceFullscreenNavigationActions } from './08_action_30_fullscreen_navigation.js';
import { createTraceDiffActions } from './08_action_40_diff.js';
import { createTraceTopBarActionOwner } from './08_action_50_top_bar.js';
import { createTraceSearchActions } from './08_action_60_search.js';
import { createTraceSelectionActions } from './08_action_70_trace.js';
import { createTraceThemeTreeActions } from './08_action_80_theme_tree.js';
import { createTracePlanActions } from './08_action_85_plan.js';

function createTraceActions() {
    const context = createTraceActionContext();
    const layoutActions = createTraceLayoutActions(context);
    const detailActions = createTraceDetailActions(context);
    const fullscreenNavigation = createTraceFullscreenNavigationActions(context);
    const diffActions = createTraceDiffActions(context, fullscreenNavigation);
    const topBarOwner = createTraceTopBarActionOwner(context);
    const searchActions = createTraceSearchActions(context, topBarOwner);
    const traceActions = createTraceSelectionActions(context, topBarOwner);
    const themeTreeActions = createTraceThemeTreeActions(context);

    return Object.freeze({
        detail: Object.freeze(detailActions),
        diff: Object.freeze(diffActions),
        fullscreen: Object.freeze(fullscreenNavigation.fullscreen),
        layout: Object.freeze(layoutActions),
        navigation: Object.freeze(fullscreenNavigation.navigation),
        plan: Object.freeze(createTracePlanActions(context)),
        search: Object.freeze(searchActions),
        theme: Object.freeze(themeTreeActions.theme),
        topBar: Object.freeze(topBarOwner.actions),
        trace: Object.freeze(traceActions),
        tree: Object.freeze(themeTreeActions.tree)
    });
}

const TraceActions = createTraceActions();

export { TraceActions };
