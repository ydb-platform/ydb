/** @import { SearchMatchRun } from './types/comparison' */
/** @import { TraceSearchMatch } from './types/search' */

/* One run per searchable source record, never one object per occurrence.
 * Records retain their ordinary field/record occurrence numbering; indexing
 * materializes only the occurrence being navigated to. */

/** @template {TraceSearchMatch} [T=TraceSearchMatch] */
class TraceSearchMatches {
    /**
     * @private
     * @readonly
     * @type {SearchMatchRun<T>[]}
     */
    runs = [];
    /** @private */
    total = 0;

    /** @param {readonly T[]} [matches] */
    constructor(matches = []) {
        for (const match of matches) this.add(match);
    }

    /** @returns {number} */
    get length() { return this.total; }
    /** @returns {number} */
    get runCount() { return this.runs.length; }

    /** @param {T} first */
    add(first, count = 1) {
        if (count <= 0) return;
        this.runs.push({ first, count, start: this.total });
        this.total += count;
    }

    /** @param {TraceSearchMatches<T>} matches */
    append(matches) {
        for (const run of matches.runs) this.add(run.first, run.count);
    }

    /**
     * @param {number} index
     * @returns {T | null}
     */
    at(index) {
        if (index < 0 || index >= this.total) return null;
        let lo = 0, hi = this.runs.length;
        while (lo < hi) {
            const mid = (lo + hi) >>> 1;
            if (this.runs[mid].start + this.runs[mid].count <= index) lo = mid + 1;
            else hi = mid;
        }
        const run = this.runs[lo], delta = index - run.start;
        if (delta === 0) return run.first;
        return {
            ...run.first,
            occurrence: run.first.occurrence + delta,
            ...(run.first.type === 'rule' && run.first.recordOccurrence !== undefined
                ? { recordOccurrence: run.first.recordOccurrence + delta } : {})
        };
    }

    /**
     * @param {T} match
     * @param {(left: T, right: T) => boolean} same
     * @returns {number}
     */
    find(match, same) {
        for (const run of this.runs) {
            const delta = match.occurrence - run.first.occurrence;
            if (delta < 0 || delta >= run.count) continue;
            const candidate = this.at(run.start + delta);
            if (candidate !== null && same(candidate, match)) return run.start + delta;
        }
        return -1;
    }

    /**
     * @param {(match: T) => boolean} keep
     * @returns {TraceSearchMatches<T>}
     */
    filterRecords(keep) {
        /** @type {TraceSearchMatches<T>} */
        const result = new TraceSearchMatches();
        for (const run of this.runs) if (keep(run.first)) result.add(run.first, run.count);
        return result;
    }
}

export { TraceSearchMatches };
