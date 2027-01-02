/** @import { SyntaxRange } from './types/actions' */
/** @import { PlanNode, PlanNodeId, SymbolUse } from './types/model' */

/**
 * @param {PlanNode} node
 * @returns {string}
 */
function operatorClass(node) {
    return 'syntax-operator' + (node.color ? ' op-' + node.color : '');
}

/**
 * @param {readonly SymbolUse[]} uses
 * @param {PlanNodeId} [self]
 * @returns {SyntaxRange[]}
 */
function symbolSyntax(uses, self, from = 0) {
    /** @type {SyntaxRange[]} */
    const spans = [];
    for (const { start, end, symbol } of uses) {
        if (start < from) continue;
        const jump = symbol.definition && symbol.definition !== self;
        const description = [symbol.id, symbol.name !== symbol.id ? symbol.name : '', symbol.detail]
            .filter(Boolean).map(part => part.slice(0, 120)).join(' · ');
        spans.push({ start, end, className: jump ? 'syntax-id definition-link' : 'syntax-id',
            title: (jump ? 'Go to definition · ' : '') + description,
            ...(symbol.definition && symbol.id.length <= 256 && { symbol: symbol.id }),
            ...(jump && { definition: symbol.definition }) });
    }
    return spans;
}

// Color the producer's operator and the ID portion of column references.
// The original label, including aliases, punctuation and quoting, stays intact.

/**
 * @param {PlanNode} node
 * @returns {SyntaxRange[]}
 */
function planLabelSyntax(node) {
    const text = node.l;
    const hasOperator = node.op.length > 0 && text.startsWith(node.op) &&
        (text.length === node.op.length || !/[\p{L}\p{N}_]/u.test(text.charAt(node.op.length)));
    // The short printed name may differ from the operator's canonical name.
    const name = hasOperator ? node.op : node.color ? /^[\p{L}_][\p{L}\p{N}_]*/u.exec(text)?.[0] ?? '' : '';
    /** @type {SyntaxRange[]} */
    const syntax = [];
    if (name) syntax.push({ start: 0, end: name.length, className: operatorClass(node) });
    if (node.uses) return syntax.concat(symbolSyntax(node.uses, node.id, name.length));
    const references = /%\d+(?![\p{L}\p{N}_])/gu;
    references.lastIndex = name.length;
    // Very large labels still copy and search in full; cap extra DOM per row.
    for (let i = 0; i < 80; i++) {
        const match = references.exec(text);
        if (!match) break;
        syntax.push({ start: match.index, end: references.lastIndex, className: 'syntax-id' });
    }
    return syntax;
}

const keywords = new Set(('select distinct from where group by order having limit offset join inner outer full left right ' +
    'cross on using union all as and or not is null true false in like between exists case when then else end cast ' +
    'over partition rows range preceding following asc desc with rollup cube grouping sets pragma declare return ' +
    'define subquery action do process reduce flatten into window interval date timestamp').split(' '));

/**
 * @param {DocumentFragment} fragment
 * @param {string} text
 */
function appendSqlText(fragment, text) {
    // This is a lexical presentation of SQL/YQL. Comments, quoted identifiers
    // and strings consume their contents before keyword or binding matching.
    if (text.length > 256 * 1024) { fragment.append(text); return; }
    const tokens = /--[^\r\n]*|\/\*[\s\S]*?(?:\*\/|$)|@@[\s\S]*?(?:@@|$)|'(?:''|\\[\s\S]|[^'\\])*'?|"(?:""|\\[\s\S]|[^"\\])*"?|`(?:``|\\[\s\S]|[^`\\])*`?|\$[\p{L}_][\p{L}\p{N}_]*|[\p{L}\p{N}_]+/gu;
    let end = 0;
    let spans = 0;
    for (const match of text.matchAll(tokens)) {
        const token = match[0];
        /** @type {string} */
        let kind;
        if (token.startsWith('--') || token.startsWith('/*')) kind = 'comment';
        else if ('\'"`@'.includes(token[0])) kind = 'quoted';
        else if (token[0] === '$') kind = 'binding';
        else if (keywords.has(token.toLowerCase())) kind = 'keyword';
        else continue;
        fragment.append(text.slice(end, match.index));
        const span = document.createElement('span');
        span.className = 'syntax-' + kind;
        span.textContent = token;
        fragment.append(span);
        end = match.index + token.length;
        if (++spans >= 4096) break;
    }
    fragment.append(text.slice(end));
}

export { appendSqlText, operatorClass, planLabelSyntax, symbolSyntax };
