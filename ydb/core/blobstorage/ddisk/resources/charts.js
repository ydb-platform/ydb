import {createMetricChart, createMetricChartCursorGroup, formatMetricValue} from '../../static/metric-chart/chart.js';
import {createAllocationBar} from '../../static/metric-chart/allocation.js';

const charts = [];
const cursorGroup = createMetricChartCursorGroup();
for (const host of document.querySelectorAll('[data-chart]')) {
    const data = JSON.parse(host.dataset.chart);
    const chart = createMetricChart(host, {
        settings: data.settings,
        legend: false,
        tooltipOrder: 'series',
        tooltipTotal: data.tooltipTotal || false,
        cursorGroup,
        plotLeft: 100,
    });
    chart.setData(data);
    charts.push(chart);
}

const allocations = [];
const shareBars = [];
const rows = document.querySelectorAll('[data-tablet-row]');

function highlight(key) {
    for (const bar of shareBars) {
        bar.highlight(key);
    }
    for (const row of rows) {
        row.classList.toggle('share-highlight', row.dataset.tabletRow === key);
    }
}

for (const host of document.querySelectorAll('[data-allocation]')) {
    const data = JSON.parse(host.dataset.allocation);
    const bar = createAllocationBar(host, {
        mode: 'prepared',
        summary: false,
        legend: data.legend,
        segmentLabels: data.segmentLabels,
        title: data.title,
        entityLabel: data.entityLabel,
        emptyText: data.emptyText,
        formatValue: value => formatMetricValue(value, {unit: data.unit, precision: 2}),
        onHover: host.dataset.shareBar ? segment => highlight(segment?.key) : undefined,
    });
    bar.setData(data);
    allocations.push(bar);
    if (host.dataset.shareBar) {
        shareBars.push(bar);
    }
}

for (const row of rows) {
    row.addEventListener('pointerenter', () => highlight(row.dataset.tabletRow));
    row.addEventListener('pointerleave', () => highlight(null));
    row.addEventListener('focusin', () => highlight(row.dataset.tabletRow));
    row.addEventListener('focusout', () => highlight(null));
}

window.addEventListener('pagehide', event => {
    if (!event.persisted) {
        charts.forEach(chart => chart.destroy());
        allocations.forEach(bar => bar.destroy());
    }
});
