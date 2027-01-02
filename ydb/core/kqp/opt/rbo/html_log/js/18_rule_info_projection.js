import { htmlEscape } from './04_core_services.js';
import { traceIconSvg } from './06_icons.js';
import { operatorClass, planLabelSyntax, symbolSyntax } from './06_syntax.js';
import { traceRuleInfo } from './12_trace_access.js';
import { infoContentElement } from './18_rule_panel_projection.js';
import { InfoTargetController } from './09_info_target_controller.js';
import { TraceSearchMarkup, symbolSourceAttrs } from './16_search_markup.js';
import { InfoGraphModel } from './10_info_graph_model.js';
import { TraceActionBoundary } from './11_action_contracts.js';
import {
    activeInfoSwitcherIndex,
    activeInfoTab,
    infoSwitcherDescendantPath,
    infoSwitcherSectionPath,
    infoTabsModel,
    normalizeInfoRenderOptions,
    ruleInfoTabSession
} from './18_rule_panel_state.js';

/** @import { InfoFieldDetailsGroupSection, InfoFieldDetailsHeaderSection } from './types/details' */
/** @import { InfoFieldDetailsTableSection, InfoRenderOptions, InfoRenderOptionsInput } from './types/details' */
/** @import { InfoScopeOptions, InfoTabView, InfoTabsModel, InfoTargetSummary } from './types/details' */
/** @import { RenderedInfoSection } from './types/details' */
/** @import { InfoGraphSection, InfoGraphTarget, InfoGraphTargetOwner, InfoListSection } from './types/model' */
/** @import { InfoSection, InfoSwitcherOption, InfoSwitcherSection, InfoSymbolSection, InfoTab } from './types/model' */
/** @import { InfoTableSection, InfoTextSection, InfoWarningSection, InfoWarningSeverity } from './types/model' */
/** @import { WireInfoHypergraphWidget } from './types/model' */

/* Info-panel HTML projection: no payload scheduling or DOM mutation. */

/**
 * @param {InfoTabsModel} model
 * @param {string} activeKey
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoTabBarHtml(model, activeKey, si, gi, ri, options) {
    let html = '<div class="info-tabs-head"><div class="info-tabs" role="tablist">';
    let reveal = '';
    for (const tab of model.tabs) {
        const active = tab.key === activeKey;
        const fieldDetails = tab.kind === 'field-details';
        const pinned = fieldDetails && tab.state.pinned;
        let targetAttrs = infoTargetDataAttrs(tab.targets, tab.primaryTarget, options);
        if (targetAttrs) {
            targetAttrs += ' data-info-target-hover-mode="' + tab.hoverMode + '"';
        }
        if (active && (tab.primaryTarget || tab.targets.length === 1)) {
            // A tab click always switches content. Jumping to its operator
            // is a separate action, including on touch and keyboard.
            reveal = '<button type="button" class="info-tab-reveal"' +
                TraceActionBoundary.actionAttr('activate-info-target', si, gi, ri) + targetAttrs +
                ' aria-label="Show ' + htmlEscape(tab.title) + ' in plan">' +
                '<svg aria-hidden="true" width="14" height="14" viewBox="0 0 16 16" fill="none" ' +
                'stroke="currentColor" stroke-width="1.3" stroke-linecap="round">' +
                '<circle cx="8" cy="8" r="5"/><path d="M8 1v3m0 8v3M1 8h3m8 0h3"/>' +
                '<circle cx="8" cy="8" r="1" fill="currentColor"/></svg></button>';
        }
        html += '<span class="info-tab-item' +
            (fieldDetails && !pinned ? ' temporary' : '') +
            (fieldDetails ? ' field-details' : '') +
            (pinned ? ' pinned' : '') +
            (active ? ' active' : '') + '" role="presentation">';
        html += '<button type="button" class="info-tab' + (active ? ' active' : '') + '"' +
                ' id="' + htmlEscape(infoTabId(tab, si, gi, ri, options)) + '"' +
                (active ? ' aria-controls="' + htmlEscape(infoTabPanelId(tab, si, gi, ri, options)) + '"' : ' tabindex="-1"') +
                TraceActionBoundary.actionAttr('set-info-tab', si, gi, ri) +
                targetAttrs +
                ' data-tab-key="' + htmlEscape(tab.key) + '"' +
                ' role="tab" aria-selected="' + (active ? 'true' : 'false') + '">' +
                (fieldDetails
                    ? '<span class="info-tab-label field-details-label">' +
                            traceIconSvg('info') +
                        '<span class="info-tab-title">' +
                            htmlEscape(tab.title) +
                        '</span></span>'
                    : '<span class="info-tab-title">' + htmlEscape(tab.title) + '</span>') +
                '</button>';
        if (fieldDetails) {
            if (pinned) {
                html += '<button type="button" class="info-tab-pin pinned" disabled ' +
                    'title="Pinned details" aria-label="Pinned details">' +
                    traceIconSvg('drawing-pin-filled') + '</button>';
            } else {
                html += '<button type="button" class="info-tab-pin" ' +
                    TraceActionBoundary.actionAttr('pin-info-metadata-details', si, gi, ri) +
                    ' data-tab-key="' + htmlEscape(tab.key) + '"' +
                    ' title="Pin details" aria-label="Pin details">' +
                    traceIconSvg('drawing-pin') + '</button>';
            }
            html += '<button type="button" class="info-tab-close" ' +
                TraceActionBoundary.actionAttr('close-info-metadata-details', si, gi, ri) +
                ' data-tab-key="' + htmlEscape(tab.key) + '"' +
                ' title="Close details" aria-label="Close details">' +
                traceIconSvg('cross') + '</button>';
        }
        html += '</span>';
    }
    const graph = options.graphControlInHeader && model.tabs.find(tab => tab.key === activeKey)?.sections[0];
    const hint = graph && graph.type === 'graphModel' && graph.comparisonKey
        ? '<span class="info-graph-summary" aria-hidden="true"></span>' : '';
    html += '</div>' + hint + (options.graphControlInHeader ? infoGraphScaleHtml() : '') + reveal + '</div>';
    return html;
}

/**
 * @param {InfoGraphTarget | InfoGraphTarget[]} value
 * @returns {string}
 */
function infoTargetAttrValue(value) {
    return htmlEscape(JSON.stringify(value));
}

/**
 * @param {InfoGraphTarget[]} targets
 * @param {InfoGraphTarget | null} primary
 * @param {InfoScopeOptions} [options]
 * @returns {string}
 */
function infoTargetDataAttrs(
    targets,
    primary,
    options = {}
) {
    if (!targets.length && !primary) return '';

    let attrs = ' data-info-targets="' + infoTargetAttrValue(targets) + '"';
    if (primary) {
        attrs += ' data-info-primary-target="' + infoTargetAttrValue(primary) + '"';
    }
    if (options.idScope) {
        attrs += ' data-info-id-scope="' + htmlEscape(options.idScope) + '"';
    }
    return attrs;
}

/**
 * @param {InfoGraphTargetOwner} section
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoSectionTargetAttrs(section, si, gi, ri, options) {
    const targets = section.targets ?? [];
    const primary = section.primaryTarget ?? null;
    if (!targets.length && !primary) return '';

    return TraceActionBoundary.actionAttr('activate-info-target', si, gi, ri) +
        infoTargetDataAttrs(targets, primary, options);
}

/**
 * @param {string} title
 * @param {string} classes
 * @param {string} attrs
 * @returns {string}
 */
function infoWidgetTitle(title, classes, attrs) {
    return '<div class="' + classes + (attrs ? ' info-target-action' : '') + '"' +
        (attrs ? attrs + ' role="button" tabindex="0"' : '') + '>' + htmlEscape(title) + '</div>';
}

/**
 * @param {InfoGraphTarget} target
 * @returns {string}
 */
function infoTargetStableKey(target) {
    return target.type + ':' + target.nodeId;
}

/**
 * @param {InfoGraphTarget[]} result
 * @param {Set<string>} seen
 * @param {InfoGraphTarget[]} targets
 */
function appendInfoTargetsUnique(result, seen, targets) {
    for (const target of targets) {
        const key = infoTargetStableKey(target);
        if (seen.has(key)) continue;
        seen.add(key);
        result.push(target);
    }
}

/**
 * @param {InfoGraphTarget[]} result
 * @param {Set<string>} seen
 * @param {InfoGraphTargetOwner} owner
 */
function appendInfoOwnerTargets(result, seen, owner) {
    appendInfoTargetsUnique(result, seen, owner.targets ?? []);
    if (owner.primaryTarget) {
        appendInfoTargetsUnique(result, seen, [owner.primaryTarget]);
    }
}

/**
 * @param {ReadonlyArray<InfoSection>} sections
 * @param {InfoGraphTarget[]} result
 * @param {Set<string>} seen
 */
function collectInfoSectionTargets(sections, result, seen) {
    for (const section of sections) {
        appendInfoOwnerTargets(result, seen, section);
        if (isDiagram(section)) {
            for (const node of section.nodes) appendInfoOwnerTargets(result, seen, node);
            for (const edge of section.edges) appendInfoOwnerTargets(result, seen, edge);
        } else if (section.type === 'switcher') {
            for (const option of section.options) {
                collectInfoSectionTargets(option.widgets, result, seen);
            }
        }
    }
}

/**
 * @param {ReadonlyArray<InfoSection>} sections
 * @returns {InfoTargetSummary}
 */
function infoSectionTargetSummary(sections) {
    /** @type {InfoGraphTarget[]} */
    const targets = [];
    collectInfoSectionTargets(sections, targets, /** @type {Set<string>} */ (new Set()));
    return { targets, primary: targets[0] ?? null };
}

/**
 * @param {InfoWarningSeverity} severity
 * @returns {string}
 */
function warningSeverityLabel(severity) {
    switch (severity) {
        case 'error': return 'Error';
        case 'info': return 'Info';
        case 'warning': return 'Warning';
    }
}

/**
 * @param {InfoWarningSection} section
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoWarningHtml(section, si, gi, ri, options) {
    const attrs = infoSectionTargetAttrs(section, si, gi, ri, options);
    const interactive = attrs ? ' role="button" tabindex="0"' : '';
    let html = '<div class="info-warning info-warning-' + section.severity + '"' +
        attrs + interactive + '>';
    html += '<div class="info-warning-head">' +
        '<span class="info-warning-badge">' + warningSeverityLabel(section.severity) + '</span>' +
        '</div>';
    if (section.message) {
        html += '<div class="info-warning-message">' +
            htmlEscape(section.message) + '</div>';
    }
    if (section.details) {
        html += '<div class="info-warning-details">' +
            htmlEscape(section.details) + '</div>';
    }
    html += '</div>';
    return html;
}

/**
 * @param {RenderedInfoSection} section
 * @returns {section is InfoGraphSection | WireInfoHypergraphWidget}
 */
function isDiagram(section) {
    return section.type === 'graphModel' || section.type === 'hypergraph';
}

/** @returns {string} */
function infoGraphScaleHtml() {
    return '<button type="button" class="info-graph-scale" hidden title="Show at actual size" ' +
        'aria-label="Show graph at actual size"' + TraceActionBoundary.actionAttr('toggle-info-graph-size') +
        '>1:1</button>';
}

/**
 * @param {InfoGraphSection | WireInfoHypergraphWidget} section
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {number} sectionIndex
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoGraphModelHtml(section, si, gi, ri, sectionIndex, options) {
    const graph = InfoGraphModel.render(section, {
        si,
        gi,
        ri,
        sectionIndex,
        idScope: options.idScope,
        domIndex: options.domIndex ?? sectionIndex,
        path: options.switcherPath
    }, {
        infoTargetDataAttrs,
        traceActionAttr: TraceActionBoundary.actionAttr
    });
    return '<div class="info-graph-frame">' +
        (options.graphControlInHeader ? '' : infoGraphScaleHtml()) + graph + '</div>';
}

/**
 * @param {string} switcherKey
 * @param {number | 'panel'} index
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoSwitcherOptionId(switcherKey, index, si, gi, ri, options) {
    return infoSectionIdPrefix(si, gi, ri, options) + 'switcher-' +
        encodeURIComponent(switcherKey) + '-' + index;
}

/**
 * @param {InfoSwitcherSection} section
 * @param {number} activeIndex
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} switcherKey
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoSwitcherSelectorOptionsHtml(section, activeIndex, si, gi, ri, switcherKey, options) {
    let html = '';
    for (let i = 0; i < section.options.length; i++) {
        const switcher = section.options[i];
        const active = i === activeIndex;
        const summary = infoSectionTargetSummary(switcher.widgets);
        html += '<button type="button" class="info-switcher-option' + (active ? ' active' : '') + '"' +
            ' id="' + htmlEscape(infoSwitcherOptionId(switcherKey, i, si, gi, ri, options)) + '"' +
            (active
                ? ' aria-controls="' + htmlEscape(infoSwitcherOptionId(switcherKey, 'panel', si, gi, ri, options)) + '"'
                : ' tabindex="-1"') +
            TraceActionBoundary.actionAttr('set-info-switcher', si, gi, ri) +
            infoTargetDataAttrs(summary.targets, summary.primary, options) +
            ' data-switcher-key="' + htmlEscape(switcherKey) + '"' +
            ' data-switcher-index="' + i + '"' +
            ' role="tab" aria-selected="' + (active ? 'true' : 'false') + '">' +
            htmlEscape(switcher.title) +
            '</button>';
    }
    return html;
}

/**
 * @param {InfoSwitcherSection} section
 * @param {number} activeIndex
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} switcherKey
 * @param {number} switcherDepth
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoSwitcherSelectorHtml(section, activeIndex, si, gi, ri, switcherKey, switcherDepth, options) {
    return '<div class="info-switcher-selector" data-info-switcher-selector-depth="' +
        switcherDepth + '" role="tablist">' +
        infoSwitcherSelectorOptionsHtml(
            section,
            activeIndex,
            si,
            gi,
            ri,
            switcherKey,
            options
        ) +
        '</div>';
}

/**
 * @param {InfoSwitcherOption} activeSwitcher
 * @param {number} activeIndex
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {number} sectionIndex
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoSwitcherBodyHtml(activeSwitcher, activeIndex, si, gi, ri, sectionIndex, options) {
    const switcherKey = options.switcherPath;
    return '<div class="info-switcher-body" role="tabpanel" id="' +
        htmlEscape(infoSwitcherOptionId(switcherKey, 'panel', si, gi, ri, options)) + '" aria-labelledby="' +
        htmlEscape(infoSwitcherOptionId(switcherKey, activeIndex, si, gi, ri, options)) + '">' +
        infoSectionsHtml(
            activeSwitcher.widgets,
            si,
            gi,
            ri,
            {
                ...options,
                disableSectionIds: true,
                sharedSectionIndex: sectionIndex,
                embedded: true,
                domIndex: options.domIndex ?? sectionIndex,
                switcherPath: infoSwitcherDescendantPath(options.switcherPath, activeIndex),
                switcherDepth: options.switcherDepth + 1
            }
        ) +
        '</div>';
}

/**
 * @param {InfoSwitcherSection} section
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {number} sectionIndex
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoSwitcherHtml(section, si, gi, ri, sectionIndex, options) {
    const switcherKey = options.switcherPath;
    /** @type {number} */
    const activeIndex = activeInfoSwitcherIndex(si, gi, ri, switcherKey);
    const activeSwitcher = section.options[activeIndex];
    const graphControlInHeader =
        activeSwitcher.widgets.length === 1 && isDiagram(activeSwitcher.widgets[0]);

    let html = '<div class="info-switcher" data-info-switcher-key="' + htmlEscape(switcherKey) +
        '" data-info-switcher-depth="' + options.switcherDepth + '">';
    html += '<div class="info-switcher-head">' +
        infoWidgetTitle(section.title, 'info-switcher-title', infoSectionTargetAttrs(section, si, gi, ri, options)) +
        '<div class="info-switcher-control-rail">' +
        (graphControlInHeader ? infoGraphScaleHtml() : '') +
        infoSwitcherSelectorHtml(
            section, activeIndex, si, gi, ri, switcherKey, options.switcherDepth, options
        ) + '</div></div>';
    html += infoSwitcherBodyHtml(
        activeSwitcher,
        activeIndex,
        si,
        gi,
        ri,
        sectionIndex,
        { ...options, graphControlInHeader }
    );
    html += '</div>';
    return html;
}

/**
 * @param {InfoFieldDetailsHeaderSection} section
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoFieldDetailsHeaderHtml(section, si, gi, ri, options) {
    const { node } = section;
    const label = node.l === node.op ? '' : TraceSearchMarkup.highlight(
        node.l, '', 'label', '', null, undefined, 0, planLabelSyntax(node)
    );
    return '<div class="info-metadata-details-head"' + symbolSourceAttrs({ si, gi, ri }, options.idScope) + '>' +
        '<div class="info-metadata-details-key ' + operatorClass(node) + '">' + htmlEscape(section.label) + '</div>' +
        (label ? '<div class="info-metadata-details-node">' + label + '</div>' : '') +
        '</div>';
}

/**
 * @param {InfoFieldDetailsTableSection} section
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoFieldDetailsTableHtml(section, si, gi, ri, options) {
    let html = '<div class="info-table-wrap info-metadata-table-wrap">' +
        '<table class="info-table info-metadata-table info-table-mono-value">';
    for (const row of section.rows) {
        const current = row.metaIndex === options.currentField;
        const { uses, note } = section.node.a[row.metaIndex];
        const value = uses?.length ? TraceSearchMarkup.highlight(row.value, '', 'value', '', null, undefined, 0,
            symbolSyntax(uses, section.node.id)) : htmlEscape(row.value);
        html += '<tr class="info-metadata-detail-row' + (current ? ' info-metadata-current' : '') + '">' +
            '<td>' + htmlEscape(row.key) + '</td>' +
            '<td' + (uses?.length ? symbolSourceAttrs({ si, gi, ri }, options.idScope) : '') + '>' + value +
            (note ? '<span class="info-field-note"> · ' + htmlEscape(note) + '</span>' : '') + '</td>' +
            '</tr>';
    }
    html += '</table></div>';
    return html;
}

/**
 * @param {InfoFieldDetailsGroupSection} section
 * @param {InfoSection} detail
 * @returns {string}
 */
function infoFieldDetailsWidgetTitleHtml(section, detail) {
    if (!detail.title || detail.title === section.key) return '';
    return '<div class="info-section-title info-metadata-detail-widget-title">' +
        htmlEscape(detail.title) +
        '</div>';
}

/**
 * @param {InfoFieldDetailsGroupSection} section
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoFieldDetailsGroupHtml(section, si, gi, ri, options) {
    const current = section.metaIndex === options.currentField;
    const single = section.details.length === 1;
    let html = '<div class="' + (single ? 'info-metadata-detail-single' : 'info-metadata-detail-group') +
        (current ? ' info-metadata-current' : '') + '">' +
        '<div class="info-metadata-detail-group-head">' +
        '<div class="info-metadata-detail-group-key">' +
        htmlEscape(section.key) +
        '</div>';
    html += '</div>';

    for (let i = 0; i < section.details.length; i++) {
        const detail = section.details[i];
        html += '<div class="info-metadata-detail-widget">';
        if (!single) {
            html += infoFieldDetailsWidgetTitleHtml(section, detail);
        }
        html += infoSectionBodyHtml(detail, si, gi, ri, i, {
            ...options,
            domIndex: i,
            embedded: true,
            switcherPath: infoSwitcherSectionPath(options.switcherPath, i)
        });
        html += '</div>';
    }
    html += '</div>';
    return html;
}

/**
 * @param {InfoTextSection} section
 * @returns {string}
 */
function infoTextContentHtml(section) {
    const numbered = !section.wrap && section.lineNumbers;
    const classes = 'info-text' +
        (!section.wrap ? ' info-text-unwrapped' : '') +
        (numbered ? ' info-text-numbered' : '');
    const opening = '<div class="' + classes + '"' + (section.wrap ? '' : ' tabindex="0"') + '>';

    if (numbered) {
        const lines = section.content.replace(/\r\n/g, '\n').replace(/\r/g, '\n').split('\n');
        let html = opening;
        for (let i = 0; i < lines.length; i++) {
            html += '<div class="info-text-line">' +
                '<span class="info-text-line-number">' + (i + 1) + '</span>' +
                '<span class="info-text-line-content">' +
                htmlEscape(lines[i]) +
                '</span></div>';
        }
        html += '</div>';
        return html;
    }

    return opening + htmlEscape(section.content) + '</div>';
}

/**
 * @param {InfoListSection} section
 * @returns {string}
 */
function infoListHtml(section) {
    let classes = 'info-list' +
        (section.ordered ? ' info-list-ordered' : '');
    if (section.monospace?.text) classes += ' info-list-mono-text';
    if (section.monospace?.detail) classes += ' info-list-mono-detail';
    let html = '<div class="' + classes + '">';
    for (let i = 0; i < section.items.length; i++) {
        const item = section.items[i];
        html += '<div class="info-list-item">';
        if (section.ordered) {
            html += '<span class="info-list-marker">' + (i + 1) + '.</span>';
        }
        html += '<span class="info-list-main">';
        html += '<span class="info-list-text">' +
            htmlEscape(item.text) + '</span>';
        if (item.detail) {
            html += '<span class="info-list-detail">' +
                htmlEscape(item.detail) + '</span>';
        }
        html += '</span></div>';
    }
    html += '</div>';
    return html;
}

// Page unusually wide schemas. Filtering covers all rows, with no second
// decoded copy of the dictionary or per-row handlers.
const SYMBOL_PAGE = 128;

/**
 * @param {InfoSymbolSection} section
 * @param {string} filter
 * @param {number} page
 * @returns {string}
 */
function symbolRowsHtml(section, filter, page) {
    const query = filter.trim().toLowerCase();
    const rows = query ? section.rows.filter(row =>
        row.id.toLowerCase().includes(query) || row.name.toLowerCase().includes(query) ||
        row.detail.toLowerCase().includes(query)) : section.rows;
    if (!rows.length) return '<div class="symbol-empty">No matches</div>';
    const start = page * SYMBOL_PAGE;
    const visible = rows.slice(start, start + SYMBOL_PAGE);
    const detail = section.rows.some(row => row.detail);
    let html = '<table class="symbol-table"><thead><tr>';
    for (const header of section.headers.slice(0, detail ? 3 : 2)) html += '<th>' + htmlEscape(header) + '</th>';
    html += '</tr></thead><tbody>';
    for (const row of visible) {
        const id = htmlEscape(row.id);
        const link = row.definition
            ? '<button class="definition-link" data-trace-action="activate-info-target" type="button" data-definition="' +
                htmlEscape(row.definition) + '" data-symbol-id="' + id + '" title="Go to definition" aria-label="Go to definition of ' + id + '">' +
                id + '</button>' : id;
        html += '<tr><td>' + link + '</td><td>' + htmlEscape(row.name === row.id ? '' : row.name) + '</td>' +
            (detail ? '<td>' + htmlEscape(row.detail) + '</td>' : '') + '</tr>';
    }
    html += '</tbody></table>';
    if (rows.length > SYMBOL_PAGE) {
        const step = /** @param {number} direction @param {string} title */ (direction, title) => '<button type="button" data-trace-action="symbol-page" ' +
            'data-page="' + (page + direction) + '" aria-label="' + title + '"' +
            (start + direction * SYMBOL_PAGE < 0 || start + direction * SYMBOL_PAGE >= rows.length ? ' disabled' : '') +
            '>' + (direction < 0 ? '‹' : '›') + '</button>';
        html += '<div class="symbol-pages">' + step(-1, 'Previous rows') + (start + 1) + '–' +
            (start + visible.length) + ' / ' + rows.length + step(1, 'Next rows') + '</div>';
    }
    return html;
}

/**
 * @param {InfoSymbolSection} section
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoSymbolsHtml(section, si, gi, ri, options) {
    const { filter, page } = ruleInfoTabSession(si, gi, ri).symbols ?? { filter: '', page: 0 };
    return '<div class="symbol-index"' + symbolSourceAttrs({ si, gi, ri }, options.idScope) + '>' +
        (section.rows.length > 16 || filter ? '<input type="search" data-trace-action="filter-symbols" autocomplete="off" ' +
            'spellcheck="false" value="' + htmlEscape(filter) + '" aria-label="Filter ' + htmlEscape(section.title) + '" placeholder="Filter…">' : '') +
        '<div class="symbol-results">' + symbolRowsHtml(section, filter, page) + '</div></div>';
}

/** @param {HTMLElement} control */
function updateSymbolIndex(control, page = 0) {
    const host = /** @type {HTMLElement | null} */ (control.closest('.symbol-index'));
    const results = /** @type {HTMLElement | null | undefined} */ (host?.querySelector('.symbol-results'));
    if (!host || !results) return;
    const filter = host.querySelector('input');
    const si = Number(host.dataset.si), gi = Number(host.dataset.gi), ri = Number(host.dataset.ri);
    const section = traceRuleInfo(si, gi, ri).at(-1)?.sections[0];
    if (section?.type !== 'symbols') return;
    const value = filter?.value ?? '';
    ruleInfoTabSession(si, gi, ri).symbols = { filter: value, page };
    const html = symbolRowsHtml(section, value, page);
    // The underlying inline pane can stay mounted while fullscreen is open.
    const inline = host.dataset.infoIdScope ? infoContentElement(si, gi, ri)?.querySelector('.symbol-results') : null;
    for (const target of [results, inline]) {
        if (!target) continue;
        InfoTargetController.clearSelection(target);
        const mirror = target.parentElement?.querySelector('input');
        if (mirror && mirror !== filter) mirror.value = value;
        target.innerHTML = html;
        const panel = target.closest('.info-tab-panel');
        if (panel) panel.scrollTop = 0;
    }
    if (control !== filter) filter?.focus({ preventScroll: true });
}

/**
 * @param {InfoTableSection} section
 * @returns {string}
 */
function infoTableClassName(section) {
    let classes = 'info-table';
    if (section.monospace?.key) classes += ' info-table-mono-key';
    if (section.monospace?.value) classes += ' info-table-mono-value';
    return classes;
}

/**
 * @param {InfoTableSection} section
 * @returns {string}
 */
function infoTableHtml(section) {
    let html = '<div class="info-table-wrap"><table class="' +
        infoTableClassName(section) + '">';
    for (const row of section.rows) {
        html += '<tr><td>' +
                htmlEscape(row[0]) +
                '</td><td>' +
                htmlEscape(row[1]) +
                '</td></tr>';
    }
    html += '</table></div>';
    return html;
}

/**
 * @param {InfoSection} section
 * @param {InfoRenderOptions} options
 * @param {string} attrs
 * @returns {string}
 */
function infoSectionTitleHtml(section, options, attrs) {
    return (options.embedded && !attrs) || !section.title
        ? ''
        : infoWidgetTitle(section.title, 'info-section-title', attrs);
}

/**
 * @param {RenderedInfoSection} section
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {number} sectionIndex
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoSectionBodyHtml(section, si, gi, ri, sectionIndex, options) {
    switch (section.type) {
        case 'fieldDetailsHeader':
            return infoFieldDetailsHeaderHtml(section, si, gi, ri, options);
        case 'symbols':
            return infoSymbolsHtml(section, si, gi, ri, options);
        case 'fieldDetailsTable':
            return infoFieldDetailsTableHtml(section, si, gi, ri, options);
        case 'fieldDetailsGroup':
            return infoFieldDetailsGroupHtml(section, si, gi, ri, options);
        case 'text':
        case 'table':
        case 'list':
        {
            const attrs = infoSectionTargetAttrs(section, si, gi, ri, options);
            // Share one target across the heading and its selectable body.
            // The heading is the keyboard button, preserving table semantics.
            const title = infoSectionTitleHtml(section, options, attrs ? ' aria-pressed="false"' : '');
            const body = section.type === 'text' ? infoTextContentHtml(section)
                : section.type === 'table' ? infoTableHtml(section) : infoListHtml(section);
            if (!attrs) return title + body;
            const button = title ? '' : ' role="button" tabindex="0" aria-pressed="false"';
            return '<div class="info-target-body"' + attrs + button + '>' + title + body + '</div>';
        }
        case 'hypergraph':
        case 'graphModel':
            return infoSectionTitleHtml(section, options, infoSectionTargetAttrs(section, si, gi, ri, options)) +
                infoGraphModelHtml(section, si, gi, ri, sectionIndex, options);
        case 'warning':
            return infoSectionTitleHtml(section, options, infoSectionTargetAttrs(section, si, gi, ri, options)) +
                infoWarningHtml(section, si, gi, ri, options);
        case 'switcher':
            return infoSwitcherHtml(section, si, gi, ri, sectionIndex, options);
    }
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoScopeOptions} options
 * @returns {string}
 */
function infoSectionIdPrefix(si, gi, ri, options) {
    const scopePrefix = options.idScope ? options.idScope + '-' : '';
    return 'info-section-' + scopePrefix + si + '-' + gi + '-' + ri + '-';
}

/**
 * @param {ReadonlyArray<RenderedInfoSection>} sections
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoSectionsHtml(sections, si, gi, ri, options) {
    if (!sections.length) return '';

    // Section ids carry the top-level section index. Nested sections get no ids
    // of their own because the tab panel wrapper owns the tab's id.
    const hasSectionIds = !options.disableSectionIds &&
        options.sharedSectionIndex === null;
    const idPrefix = infoSectionIdPrefix(si, gi, ri, options);

    let html = '';
    for (let i = 0; i < sections.length; i++) {
        const sectionIndex = options.sharedSectionIndex ?? i;
        const sectionPath = infoSwitcherSectionPath(options.switcherPath, i);
        const idAttr = hasSectionIds
            ? ' id="' + htmlEscape(idPrefix + sectionIndex) + '"'
            : '';
        html += '<div class="info-section"' + idAttr + '>';
        html += infoSectionBodyHtml(sections[i], si, gi, ri, sectionIndex, {
            ...options,
            domIndex: i,
            switcherPath: sectionPath
        });
        html += '</div>';
    }
    return html;
}

/**
 * @param {InfoTabView} activeTab
 * @param {InfoRenderOptions} options
 * @returns {InfoRenderOptions}
 */
function infoTabSectionsOptions(activeTab, options) {
    return {
        ...options,
        disableSectionIds: activeTab.kind === 'field-details',
        currentField: activeTab.kind === 'field-details' ? activeTab.state.metaIndex : -1,
        sharedSectionIndex: activeTab.kind === 'producer' ? activeTab.topIndex : null,
        switcherPath: activeTab.switcherRootKey
    };
}

/**
 * @param {InfoTabView} activeTab
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoTabPanelId(activeTab, si, gi, ri, options) {
    return infoSectionIdPrefix(si, gi, ri, options) +
        (activeTab.kind === 'producer' ? activeTab.topIndex : 'panel');
}

/**
 * @param {InfoTabView} tab
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoTabId(tab, si, gi, ri, options) {
    return infoSectionIdPrefix(si, gi, ri, options) + 'tab-' + encodeURIComponent(tab.key);
}

/**
 * @param {InfoTabView} activeTab
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoTabPanelHtml(activeTab, si, gi, ri, options) {
    // A diagram's empty space is for moving the pointer and panning.
    // The tab itself can still preview all its targets.
    const linked = activeTab.sections.some(section => isDiagram(section) || section.type === 'switcher')
        ? '' : infoTargetDataAttrs(activeTab.targets, activeTab.primaryTarget, options);
    const preview = linked ? ' data-si="' + si + '" data-gi="' + gi + '" data-ri="' + ri +
        '" data-info-target-hover-mode="highlight"' + linked : '';
    const field = activeTab.kind === 'field-details'
        ? ' data-field-key="' + htmlEscape(activeTab.switcherRootKey) + '"' : '';
    return '<div class="info-tab-panel" role="tabpanel" tabindex="0"' + field + preview + ' id="' +
        htmlEscape(infoTabPanelId(activeTab, si, gi, ri, options)) + '" aria-labelledby="' +
        htmlEscape(infoTabId(activeTab, si, gi, ri, options)) + '">' +
        infoSectionsHtml(
            activeTab.sections,
            si,
            gi,
            ri,
            infoTabSectionsOptions(activeTab, options)
        ) +
        '</div>';
}

/**
 * @param {InfoTabsModel} model
 * @param {InfoTabView} activeTab
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptions} options
 * @returns {string}
 */
function infoPanelModelHtml(model, activeTab, si, gi, ri, options) {
    if (activeTab.sections.length === 1 && isDiagram(activeTab.sections[0])) {
        options = { ...options, graphControlInHeader: true };
    }
    return infoTabBarHtml(model, activeTab.key, si, gi, ri, options) +
        infoTabPanelHtml(activeTab, si, gi, ri, options);
}

/**
 * @param {InfoTab[]} sections
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptionsInput} [options]
 * @returns {string}
 */
function infoPanelHtml(
    sections,
    si,
    gi,
    ri,
    options = {}
) {
    const renderOptions = normalizeInfoRenderOptions(options);
    const model = infoTabsModel(sections, si, gi, ri);
    if (!model) return '';
    const activeTab = activeInfoTab(model, si, gi, ri);
    return infoPanelModelHtml(model, activeTab, si, gi, ri, renderOptions);
}

export { infoPanelHtml, infoPanelModelHtml, updateSymbolIndex };
