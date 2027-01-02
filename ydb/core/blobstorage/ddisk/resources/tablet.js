(() => {
    const root = document.getElementById('ddisk-tablet-detail');
    const tabs = Array.from(root.querySelectorAll('[role=tab]'));

    function selectTab() {
        const selected = tabs.find(tab => tab.hash === window.location.hash) || tabs[0];
        for (const tab of tabs) {
            const active = tab === selected;
            tab.setAttribute('aria-selected', String(active));
            tab.tabIndex = active ? 0 : -1;
            document.getElementById(tab.getAttribute('aria-controls')).hidden = !active;
        }
    }

    selectTab();
    window.addEventListener('hashchange', selectTab);
    root.querySelector('[role=tablist]').addEventListener('keydown', event => {
        let index = tabs.indexOf(event.target);
        if (index < 0) {
            return;
        }
        switch (event.key) {
            case 'ArrowRight':
                index = (index + 1) % tabs.length;
                break;
            case 'ArrowLeft':
                index = (index + tabs.length - 1) % tabs.length;
                break;
            case 'Home':
                index = 0;
                break;
            case 'End':
                index = tabs.length - 1;
                break;
            default:
                return;
        }
        event.preventDefault();
        window.location.hash = tabs[index].hash;
        selectTab();
        tabs[index].focus();
    });
})();
