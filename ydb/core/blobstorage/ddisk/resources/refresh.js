(() => {
    const delay = Number(document.currentScript.dataset.refreshMs);
    const timer = window.setTimeout(() => window.location.reload(), delay);
    window.addEventListener('pagehide', event => {
        if (!event.persisted) {
            window.clearTimeout(timer);
        }
    });
})();
