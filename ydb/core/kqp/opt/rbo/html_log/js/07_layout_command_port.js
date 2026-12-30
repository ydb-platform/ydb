/** @import { TraceLayoutTransaction, TraceLayoutTransactionAdapter } from './types/actions' */

/* Ordered command port composed with the layout transaction adapter at bootstrap. */

const TraceLayoutCommandPort = (function() {
    /** @type {TraceLayoutTransactionAdapter | null} */
    let adapter = null;

    /** @param {TraceLayoutTransactionAdapter} next */
    function connect(next) {
        if (adapter !== null) throw new Error('Trace layout command port is already connected');
        adapter = next;
    }

    /**
     * @param {TraceLayoutTransaction} transaction
     * @returns {boolean}
     */
    function dispatch(...transaction) {
        if (adapter === null) throw new Error('Trace layout command port is not connected');
        switch (transaction[0]) {
            case 'local': return adapter.local(transaction[1]);
            case 'reveal': return adapter.reveal(transaction[1]);
            case 'stable': return adapter.stable(transaction[1]);
        }
    }

    return Object.freeze({ connect, dispatch });
})();

export { TraceLayoutCommandPort };
