import { requiredShellElement } from './16_html_shell.js';

/* DOM-only popover projection, also used during trace teardown. */

/** @param {HTMLElement} el */
function focusFirstIn(el) {
    const controls = /** @type {NodeListOf<HTMLElement>} */ (el.querySelectorAll(
        'button:not([disabled]), [tabindex="0"]:not([disabled]), ' +
        'input:not([disabled]), select:not([disabled])'
    ));
    for (const control of controls) {
        if (control.getClientRects().length) {
            control.focus();
            return;
        }
    }
}

function cancelSettingsReset() {
    const reset = document.getElementById('reset-all-button');
    if (reset?.hasAttribute('data-confirm-until')) {
        reset.removeAttribute('data-confirm-until');
        reset.textContent = 'Reset all';
    }
}

function closeSettingsPopover() {
    cancelSettingsReset();
    const popover = /** @type {HTMLElement} */ (requiredShellElement('settings-popover'));
    const btn = /** @type {HTMLButtonElement} */ (requiredShellElement('settings-button'));
    closeSettingsFieldMenu();
    const closed = closeTracePickerMenu() || !popover.hidden;
    if (!popover.hidden) {
        const focusInPopover = popover.contains(document.activeElement);
        popover.hidden = true;
        if (focusInPopover) btn.focus();
    }
    btn.classList.remove('active');
    btn.setAttribute('aria-expanded', 'false');
    return closed;
}

/** @returns {boolean} */
function closeSettingsFieldMenu() {
    const menu = /** @type {HTMLElement} */ (requiredShellElement('pinned-fields-menu'));
    if (menu.hidden) return false;
    const btn = /** @type {HTMLButtonElement} */ (requiredShellElement('pinned-fields-button'));
    if (menu.contains(document.activeElement)) btn.focus({ preventScroll: true });
    menu.hidden = true;
    btn.classList.remove('active');
    btn.setAttribute('aria-expanded', 'false');
    return true;
}

/**
 * @param {HTMLElement} menu
 * @param {string} filter
 */
function filterArchiveMenu(menu, filter) {
    const query = filter.trim().toLowerCase();
    let found = false;
    for (const option of /** @type {NodeListOf<HTMLElement>} */ (menu.querySelectorAll('.trace-picker-option'))) {
        const title = option.querySelector('.trace-picker-option-title')?.textContent ?? '';
        option.hidden = !title.toLowerCase().includes(query);
        if (!option.hidden) found = true;
    }
    const empty = /** @type {HTMLElement | null} */ (menu.querySelector('.archive-query-empty'));
    if (empty) empty.hidden = found;
    const list = /** @type {HTMLElement | null} */ (menu.querySelector('.trace-picker-list'));
    if (list) list.scrollTop = 0;
    if (!query) menu.querySelector('.trace-picker-option.selected')?.scrollIntoView({ block: 'center' });
}

/** @returns {() => void} */
function bindArchivePicker() {
    const pickerMenu = /** @type {HTMLElement} */ (requiredShellElement('trace-picker-menu'));
    const filterArchive = /** @param {Event} event */ (event) => {
        if (event.target instanceof window.HTMLInputElement) filterArchiveMenu(pickerMenu, event.target.value);
    };
    const revealOption = /** @param {FocusEvent} event */ (event) => {
        if (event.target instanceof window.Element && event.target.matches(':focus-visible')) {
            event.target.closest('.trace-picker-option')?.scrollIntoView({ block: 'nearest' });
        }
    };
    // Long press or the context key reveals the controls without modifying
    // the selection. Shift+Enter selects immediately, like Shift-click.
    const combine = /** @param {Event} event */ (event) => {
        if (!(event.target instanceof window.Element)) return;
        const row = event.target.closest('.trace-picker-option');
        const order = /** @type {HTMLButtonElement | null | undefined} */ (row?.querySelector('.trace-picker-order'));
        if (!order) return;
        event.preventDefault();
        if (event.type === 'contextmenu') {
            pickerMenu.classList.add('multi-select');
            order.focus();
        } else order.click();
    };
    const navigateArchive = /** @param {KeyboardEvent} event */ (event) => {
        if (event.isComposing || event.keyCode === 229) return;
        const fromFilter = event.target instanceof window.HTMLInputElement;
        if (event.key === 'Enter' && event.shiftKey && !fromFilter) return combine(event);
        if (event.key !== 'ArrowUp' && event.key !== 'ArrowDown' && !(event.key === 'Enter' && fromFilter)) return;
        const column = (event.key === 'Enter' && event.shiftKey) ||
            event.target instanceof window.Element && event.target.closest('.trace-picker-order')
            ? '.trace-picker-order' : '.trace-picker-option-title';
        const links = Array.from(/** @type {NodeListOf<HTMLButtonElement>} */ (pickerMenu.querySelectorAll('.trace-picker-option:not([hidden]) ' + column)));
        if (!links.length) return;
        const unfiltered = fromFilter && !event.target.value.trim();
        const pos = links.findIndex(link => unfiltered ? link.parentElement?.classList.contains('selected') : link === event.target);
        if (event.key === 'Enter') {
            if (!unfiltered) links[0].click();
            else if (!event.shiftKey) closeTracePickerMenu();
            else {
                pickerMenu.classList.add('multi-select');
                links[Math.max(0, pos)].focus();
            }
        } else if (event.key === 'ArrowDown') links[(pos + 1) % links.length].focus();
        else links[(pos <= 0 ? links.length : pos) - 1].focus();
        event.preventDefault();
    };
    pickerMenu.addEventListener('input', filterArchive);
    pickerMenu.addEventListener('focusin', revealOption);
    pickerMenu.addEventListener('keydown', navigateArchive);
    pickerMenu.addEventListener('contextmenu', combine);
    return () => {
        pickerMenu.removeEventListener('input', filterArchive);
        pickerMenu.removeEventListener('focusin', revealOption);
        pickerMenu.removeEventListener('keydown', navigateArchive);
        pickerMenu.removeEventListener('contextmenu', combine);
    };
}

function openTracePickerMenu() {
    const menu = /** @type {HTMLElement} */ (requiredShellElement('trace-picker-menu'));
    const btn = /** @type {HTMLButtonElement} */ (requiredShellElement('trace-picker-button'));
    menu.classList.toggle('multi-select', btn.closest('.trace-picker-wrap')?.classList.contains('multiple') === true);
    menu.hidden = false;
    btn.classList.add('active');
    btn.setAttribute('aria-expanded', 'true');
    focusFirstIn(menu);
    filterArchiveMenu(menu, '');
}

/** @param {number} index */
function showTracePickerOrder(index) {
    const menu = /** @type {HTMLElement} */ (requiredShellElement('trace-picker-menu'));
    if (menu.hidden) return;
    menu.classList.add('multi-select');
    // Shift+Enter in the filter should leave the caret ready for the next search.
    if (document.activeElement?.classList.contains('archive-query-filter')) return;
    /** @type {HTMLElement | null} */ (menu.querySelector('.trace-picker-order[data-trace-index="' + index + '"]'))?.focus({ preventScroll: true });
}

function closeTracePickerMenu() {
    const menu = /** @type {HTMLElement} */ (requiredShellElement('trace-picker-menu'));
    const btn = /** @type {HTMLButtonElement} */ (requiredShellElement('trace-picker-button'));
    if (menu.hidden) return false;
    if (menu.contains(document.activeElement)) btn.focus();
    const filter = /** @type {HTMLInputElement | null} */ (menu.querySelector('.archive-query-filter'));
    if (filter) filter.value = '';
    menu.hidden = true;
    btn.classList.remove('active');
    btn.setAttribute('aria-expanded', 'false');
    return true;
}

export {
    bindArchivePicker,
    cancelSettingsReset,
    closeSettingsFieldMenu,
    closeSettingsPopover,
    closeTracePickerMenu,
    focusFirstIn,
    openTracePickerMenu,
    showTracePickerOrder
};
