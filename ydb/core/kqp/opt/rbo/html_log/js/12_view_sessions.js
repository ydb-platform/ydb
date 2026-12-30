import { TraceStore } from './02_trace_store.js';
import { currentTraceStore } from './12_trace_access.js';
import { activeTraceIds } from './12_trace_selection.js';

/** @import { RuleHandle, RuleRef, TraceId } from './types/model' */
/** @import { ErasedScopePolicy, ScopeToken, SessionBucket, TraceIdentitySelection } from './types/runtime' */
/** @import { ViewSessionFactory, ViewSessionIdentityIndex, ViewSessionScope } from './types/runtime' */
/** @import { ViewSessionScopePolicy, ViewSessionState } from './types/runtime' */

/* Generic view-state retention keyed by stable document identities. */

const ViewSessionStore = (function() {

    /** @type {ViewSessionState} */
    let state = new Map();
    /** @type {Set<string>} */
    const registeredScopes = new Set();
    /** @type {Map<ScopeToken, 'global' | 'trace' | 'rule'>} */
    const scopeKinds = new Map();
    /** @type {Map<ScopeToken, ErasedScopePolicy>} */
    const scopePolicies = new Map();
    /** @type {WeakMap<object, ViewSessionState>} */
    const checkpoints = new WeakMap();

    /**
     * @param {ScopeToken} scope
     * @returns {ErasedScopePolicy}
     */
    function policyFor(scope) {
        const policy = scopePolicies.get(scope);
        if (policy === undefined) throw new Error('Unknown view-session scope');
        return policy;
    }

    /**
     * @param {ViewSessionState} source
     * @returns {ViewSessionState}
     */
    function copyState(source) {
        /** @type {ViewSessionState} */
        const copy = new Map();
        for (const [scope, bucket] of source) {
            const policy = policyFor(scope);
            const copiedBucket = /** @type {SessionBucket} */ (Object.create(null));
            for (const storageKey of Object.keys(bucket)) {
                const value = bucket[storageKey];
                if (value !== undefined) copiedBucket[storageKey] = policy.clone(value);
            }
            copy.set(scope, copiedBucket);
        }
        return copy;
    }

    /**
     * @param {ScopeToken} scope
     * @returns {SessionBucket}
     */
    function bucketFor(scope) {
        let bucket = state.get(scope);
        if (bucket === undefined) {
            bucket = /** @type {SessionBucket} */ (Object.create(null));
            state.set(scope, bucket);
        }
        return bucket;
    }

    /**
     * @template {object} T
     * @param {'global' | 'trace' | 'rule'} kind
     * @param {string} label
     * @param {ViewSessionScopePolicy<T>} policy
     * @returns {ScopeToken}
     */
    function registerScope(kind, label, policy) {
        const identity = kind + ':' + label;
        if (label.length === 0) throw new Error('View-session scope label cannot be empty');
        if (registeredScopes.has(identity)) {
            throw new Error('Duplicate view-session scope: ' + identity);
        }
        registeredScopes.add(identity);
        const token = Object.freeze({});
        scopeKinds.set(token, kind);
        scopePolicies.set(token, policy);
        return token;
    }

    /**
     * @template {object} T
     * @template K
     * @param {'global' | 'trace' | 'rule'} kind
     * @param {string} label
     * @param {(key: K) => string} keyFor
     * @param {ViewSessionScopePolicy<T>} policy
     * @returns {Readonly<ViewSessionScope<T, K>>}
     */
    function createScope(kind, label, keyFor, policy) {
        const token = registerScope(kind, label, policy);

        /**
         * @param {K} key
         * @returns {T | null}
         */
        function get(key) {
            const storageKey = keyFor(key);
            return (/** @type {T | undefined} */ (state.get(token)?.[storageKey])) ?? null;
        }

        /**
         * @param {K} key
         * @param {ViewSessionFactory<T>} create
         * @returns {T}
         */
        function getOrCreate(key, create) {
            const storageKey = keyFor(key);
            const bucket = bucketFor(token);
            let value = /** @type {T | undefined} */ (bucket[storageKey]);
            if (value === undefined) {
                value = create();
                bucket[storageKey] = value;
            }
            return value;
        }

        /**
         * @param {K} key
         * @param {T} value
         */
        function set(key, value) {
            const storageKey = keyFor(key);
            bucketFor(token)[storageKey] = value;
        }

        /** @param {K} key */
        function remove(key) {
            const storageKey = keyFor(key);
            const bucket = state.get(token);
            if (bucket === undefined) return;
            delete bucket[storageKey];
            if (Object.keys(bucket).length === 0) state.delete(token);
        }

        return Object.freeze({ get, getOrCreate, remove, set });
    }

    /**
     * @param {TraceIdentitySelection} traceIds
     * @returns {string}
     */
    function traceSessionKey(traceIds) {
        return JSON.stringify(traceIds);
    }

    /**
     * @param {RuleRef} ref
     * @returns {string}
     */
    function ruleSessionKey(ref) {
        const rule = TraceStore.ruleForRef(currentTraceStore(), ref);
        return JSON.stringify([activeTraceIds(), rule.handle, rule.type]);
    }

    /**
     * @template {object} T
     * @param {string} label
     * @param {ViewSessionScopePolicy<T>} policy
     * @returns {Readonly<ViewSessionScope<T, TraceIdentitySelection>>}
     */
    function createTraceScope(label, policy) {
        return createScope('trace', label, traceSessionKey, policy);
    }

    /**
     * @template {object} T
     * @param {string} label
     * @param {ViewSessionScopePolicy<T>} policy
     * @returns {Readonly<ViewSessionScope<T, RuleRef>>}
     */
    function createRuleScope(label, policy) {
        return createScope('rule', label, ruleSessionKey, policy);
    }

    // Viewer-wide choices share checkpoint/reset ownership with trace sessions,
    // but are independent of the identities present in a reloaded document.

    /**
     * @template {object} T
     * @param {string} label
     * @param {ViewSessionScopePolicy<T>} policy
     * @returns {Readonly<ViewSessionScope<T, void>>}
     */
    function createGlobalScope(label, policy) {
        return createScope('global', label, () => '', policy);
    }

    function checkpoint() {
        const value = Object.freeze({});
        checkpoints.set(value, copyState(state));
        return value;
    }

    /** @param {ReturnType<typeof checkpoint>} saved */
    function restore(saved) {
        const captured = checkpoints.get(saved);
        if (captured === undefined) {
            throw new Error('View sessions were not captured by ViewSessionStore');
        }
        state = copyState(captured);
    }

    function resetDocument() {
        state = new Map();
    }

    function resetPositions() {
        for (const scope of Array.from(state.keys())) {
            if (scopeKinds.get(scope) === 'rule' || policyFor(scope).positional === true) state.delete(scope);
        }
    }

    /**
     * @param {string} storageKey
     * @returns {unknown}
     */
    function decodedSessionKey(storageKey) {
        try { return /** @type {unknown} */ (JSON.parse(storageKey)); } catch { return null; }
    }

    /**
     * @param {unknown} value
     * @param {ViewSessionIdentityIndex} identities
     * @returns {boolean}
     */
    function traceIdsAreAvailable(value, identities) {
        return Array.isArray(value) &&
            value.every((traceId) => typeof traceId === 'string' &&
                identities.traces.has(/** @type {TraceId} */ (traceId)));
    }

    /**
     * @param {'global' | 'trace' | 'rule'} kind
     * @param {string} storageKey
     * @param {ViewSessionIdentityIndex} identities
     * @returns {boolean}
     */
    function sessionKeyIsCompatible(kind, storageKey, identities) {
        if (kind === 'global') return true;
        const decoded = decodedSessionKey(storageKey);
        if (kind === 'trace') return traceIdsAreAvailable(decoded, identities);
        if (!Array.isArray(decoded) || decoded.length !== 3 ||
                !traceIdsAreAvailable(decoded[0], identities) ||
                typeof decoded[1] !== 'string' ||
                (decoded[2] !== 'plan' && decoded[2] !== 'text')) return false;
        return identities.ruleKinds.get(/** @type {RuleHandle} */ (decoded[1])) === decoded[2];
    }

    /** @param {ViewSessionIdentityIndex | 'column-names'} identities */
    function reconcileDocument(identities) {
        for (const [scope, bucket] of state) {
            const kind = scopeKinds.get(scope);
            if (kind === undefined) throw new Error('Unknown view-session scope');
            const policy = policyFor(scope);
            for (const storageKey of Object.keys(bucket)) {
                if (identities !== 'column-names' && !sessionKeyIsCompatible(kind, storageKey, identities)) {
                    delete bucket[storageKey];
                    continue;
                }
                const value = bucket[storageKey];
                if (value === undefined) continue;
                const cloned = policy.clone(value);
                bucket[storageKey] = policy.reconcileDocument === undefined
                    ? cloned
                    : policy.reconcileDocument(cloned, identities === 'column-names');
            }
            if (Object.keys(bucket).length === 0) state.delete(scope);
        }
    }

    return Object.freeze({
        checkpoint,
        createGlobalScope,
        createRuleScope,
        createTraceScope,
        reconcileDocument,
        resetDocument,
        resetPositions,
        restore
    });
})();

export { ViewSessionStore };
