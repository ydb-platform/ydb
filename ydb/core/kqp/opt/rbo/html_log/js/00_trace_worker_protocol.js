/** @import { TraceWorkerCompletion, TraceWorkerErrorDetails, TraceWorkerFailure } from './types/services' */
/** @import { TraceWorkerOneShotJob, TraceWorkerPort, TraceWorkerProtocolState } from './types/services' */
/** @import { TraceWorkerRequest, TraceWorkerResponse, TraceWorkerResult } from './types/services' */

function createTraceWorkerProtocol() {
    /**
     * @param {number} traceGeneration
     * @returns {TraceWorkerProtocolState}
     */
    function createState(traceGeneration) {
        return {
            traceGeneration,
            nextRequestId: 1,
            pending: new Set()
        };
    }

    /**
     * @template TPayload
     * @param {TraceWorkerProtocolState} state
     * @param {string} operation
     * @param {TPayload} payload
     * @returns {TraceWorkerRequest<TPayload>}
     */
    function beginRequest(state, operation, payload) {
        const request = {
            requestId: state.nextRequestId++,
            traceGeneration: state.traceGeneration,
            operation,
            payload
        };
        state.pending.add(request.requestId);
        return request;
    }

    /**
     * @template TResult
     * @param {TraceWorkerRequest<unknown>} request
     * @param {TResult} payload
     * @returns {TraceWorkerResult<TResult>}
     */
    function resultForRequest(request, payload) {
        return {
            requestId: request.requestId,
            traceGeneration: request.traceGeneration,
            payload
        };
    }

    /**
     * @param {unknown} cause
     * @returns {TraceWorkerErrorDetails}
     */
    function errorDetails(cause) {
        const error = cause instanceof Error
            ? cause
            : new Error(String(cause ?? 'Trace worker operation failed'));
        return {
            name: error.name,
            message: error.message || 'Trace worker operation failed',
            stack: error.stack ?? ''
        };
    }

    /**
     * @param {TraceWorkerRequest<unknown>} request
     * @param {unknown} error
     * @returns {TraceWorkerFailure}
     */
    function errorForRequest(request, error) {
        return {
            requestId: request.requestId,
            traceGeneration: request.traceGeneration,
            error: errorDetails(error)
        };
    }

    /**
     * @template TResponsePayload
     * @param {TraceWorkerProtocolState} state
     * @param {TraceWorkerResponse<TResponsePayload>} response
     * @returns {TraceWorkerCompletion}
     */
    function completeResponse(state, response) {
        if (response.traceGeneration !== state.traceGeneration) {
            return { accepted: false, reason: 'stale-generation' };
        }
        if (!state.pending.has(response.requestId)) {
            return { accepted: false, reason: 'unknown-request' };
        }
        state.pending.delete(response.requestId);
        return { accepted: true };
    }

    return {
        beginRequest,
        completeResponse,
        createState,
        errorForRequest,
        resultForRequest
    };
}

const TraceWorkerProtocol = createTraceWorkerProtocol();

const TraceWorkerJob = (function(protocol) {
    /**
     * @param {TraceWorkerFailure} response
     * @returns {Error}
     */
    function responseError(response) {
        const payload = response.error;
        const error = new Error(payload.message);
        error.name = payload.name;
        error.stack = payload.stack;
        return error;
    }

    /**
     * @template TRequestPayload
     * @template TResult
     * @param {TraceWorkerPort} worker
     * @param {string} operation
     * @param {TRequestPayload} payload
     * @param {number} traceGeneration
     * @returns {TraceWorkerOneShotJob<TResult>}
     */
    function oneShot(worker, operation, payload, traceGeneration) {
        const state = protocol.createState(traceGeneration);
        const request = protocol.beginRequest(state, operation, payload);
        /** @type {(() => void) | null} */
        let cancelAction = null;
        let settled = false;

        /** @type {Promise<TResult | null>} */
        const promise = new Promise(function(resolve, reject) {
            /** @param {() => void} action */
            function settle(action) {
                if (settled) return;
                settled = true;
                cancelAction = null;
                worker.terminate();
                action();
            }

            cancelAction = function() {
                settle(function() { resolve(null); });
            };

            worker.onmessage = /** @param {MessageEvent<TraceWorkerResponse<TResult>>} event */ function(
                event
            ) {
                try {
                    const response = event.data;
                    const completion = protocol.completeResponse(state, response);
                    if (!completion.accepted) {
                        settle(function() {
                            reject(new Error(
                                'Trace worker response rejected: ' + completion.reason
                            ));
                        });
                    } else if ('error' in response) {
                        settle(function() { reject(responseError(response)); });
                    } else {
                        settle(function() { resolve(response.payload); });
                    }
                } catch (error) {
                    settle(function() { reject(error); });
                }
            };
            worker.onerror = /** @param {ErrorEvent} event */ function(event) {
                settle(function() {
                    reject(event.error instanceof Error
                        ? event.error
                        : new Error(event.message || 'Trace worker execution failed'));
                });
            };
            worker.onmessageerror = function() {
                settle(function() {
                    reject(new Error('Trace worker returned an unreadable message'));
                });
            };
            try {
                worker.postMessage(request);
            } catch (error) {
                settle(function() { reject(error); });
            }
        });

        return {
            promise,
            cancel: function() {
                if (cancelAction) cancelAction();
            }
        };
    }

    return { oneShot };
})(TraceWorkerProtocol);

export { TraceWorkerJob, TraceWorkerProtocol, createTraceWorkerProtocol };
