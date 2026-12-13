// Allure sanitizes description HTML. Render native disclosures from its published
// attachment metadata, keeping the original test steps available as a fallback.
(() => {
  const selector = '.description__text td:is([abbr="Warden diagnostics"], [abbr="Node diagnostics"])';
  const pending = new WeakSet();
  let currentUid;
  let currentCase;

  function findStep(steps, name) {
    for (const step of steps || []) {
      if (step.name === name) return step;
      const found = findStep(step.steps, name);
      if (found) return found;
    }
  }

  function disclosure(attachment) {
    const details = document.createElement('details');
    const summary = document.createElement('summary');
    summary.textContent = attachment.name;
    details.append(summary);
    const url = 'data/attachments/' + encodeURIComponent(attachment.source);
    details.addEventListener('toggle', async () => {
      if (!details.open || details.children.length > 1) return;
      if (attachment.type === 'text/html') {
        const frame = document.createElement('iframe');
        frame.title = attachment.name;
        frame.setAttribute('sandbox', 'allow-popups allow-popups-to-escape-sandbox');
        frame.src = url;
        details.append(frame);
        return;
      }
      const body = document.createElement('pre');
      body.textContent = 'Loading…';
      details.append(body);
      try {
        const response = await fetch(url);
        if (!response.ok) throw new Error(response.statusText);
        body.textContent = await response.text();
      } catch {
        const link = document.createElement('a');
        link.href = url;
        link.textContent = 'Open the original attachment';
        body.replaceChildren(link);
      }
    });
    return details;
  }

  async function enhance(cell) {
    if (pending.has(cell)) return;
    // Allure 2 test-result routes end in the case UID, optionally followed by
    // a step path. Suite/group UIDs precede the case UID.
    const uid = location.hash.split('/').filter(part => /^[0-9a-f]{16}$/.test(part)).pop();
    if (!uid) return;
    pending.add(cell);
    try {
      if (uid !== currentUid || !currentCase) {
        currentUid = uid;
        currentCase = fetch('data/test-cases/' + uid + '.json').then(response => {
          if (!response.ok) throw new Error(response.statusText);
          return response.json();
        });
      }
      const test = await currentCase;
      const step = findStep(test.testStage.steps, cell.abbr);
      if (!cell.isConnected || !step) return;
      const attachments = step.attachments.filter(a =>
        /^[\w-]+\.(txt|html)$/.test(a.source) && ['text/plain', 'text/html'].includes(a.type));
      if (!attachments.length) return;
      const group = document.createElement('div');
      group.className = 'ydb-diagnostics';
      group.append(...attachments.map(disclosure));
      cell.closest('table').replaceWith(group);
    } catch {
      if (uid === currentUid) currentCase = undefined;
    }
  }

  function scan(root) {
    if (root.matches(selector)) enhance(root);
    root.querySelectorAll(selector).forEach(enhance);
  }
  new MutationObserver(records => {
    for (const record of records) {
      for (const node of record.addedNodes) {
        if (node.nodeType === Node.ELEMENT_NODE) scan(node);
      }
    }
  }).observe(document.body, {subtree: true, childList: true});
  scan(document.body);
})();
