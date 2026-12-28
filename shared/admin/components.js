const enc = encodeURIComponent;
const pretty = (value) => JSON.stringify(value, null, 2);
const when = (value) => value && new Date(value).toLocaleString();
const title = (text) => text.replace(/[_-]/g, ' ').replace(/^./, (c) => c.toUpperCase());
const icon = (name, size = 17) =>
  html`<svg width=${size} height=${size} class="icon" aria-hidden="true"><use href=${'#i-' + name}/></svg>`;
const tool = (name, label, action, disabled = false) => html`
  <button type="button" class="tool" aria-label=${label} title=${label} onClick=${action} disabled=${disabled}>${icon(name, 18)}</button>`;
const issue = (message) =>
  message && html`<div role="alert" class="notice error">${icon('circle-alert')}${message}</div>`;
function waiting({ error, reload }) {
  return error
    ? html`<div class="blank">${issue(error)}<button onClick=${reload}>Try again</button></div>`
    : html`<div class="blank" role="status">Loading…</div>`;
}
const empty = (label, glyph = 'inbox', action) =>
  html`<div class="blank"><span class="blank-icon">${icon(glyph, 21)}</span>${label}${action}</div>`;

// Only layout preferences belong here. Never store record data or queries.
function usePreference(key, fallback) {
  const [value, set] = useState(() => {
    try {
      return JSON.parse(localStorage.getItem(key)) ?? fallback;
    } catch {
      return fallback;
    }
  });
  return [
    value,
    (next) => {
      set(next);
      try {
        localStorage.setItem(key, JSON.stringify(next));
      } catch {
        notify('Layout updated for this visit only');
      }
    },
  ];
}

function Favorite({ name, favorites, toggle }) {
  const active = favorites.includes(name);
  const label = (active ? 'Remove from favorites' : 'Add to favorites') + ' · ' + name;
  return html`<button class="tool favorite" title=${label} aria-label=${label}
    aria-pressed=${active} onClick=${() => toggle(name)}>${icon('star', 17)}</button>`;
}

function Heading({ name, children }) {
  return html`<div class="heading"><h1>${name}</h1><div class="flex wrap">${children}</div></div>`;
}

function Tabs({ options, value, change }) {
  return html`<div class="tabs">${Object.entries(options).map(
    ([k, label]) => html`
    <button type="button" aria-pressed=${k === value} onClick=${() => change(k)}>${label}</button>`,
  )}</div>`;
}

function Search({ value, change, hint = 'Search', submit, focus = false }) {
  return html`<div class="search">${icon('search')}
    <input type="search" value=${value} aria-label=${hint} placeholder=${hint} data-focus=${focus || undefined}
      onInput=${(e) => change(e.target.value)}
      onKeyDown=${(e) => {
        if (submit && e.key === 'Enter') submit();
      }}/>
    ${submit && tool('arrow-right', 'Apply search', submit)}
  </div>`;
}

function Pager({ data, page, change, limit, resize }) {
  if (page === 1 && data.total === 0) return null;
  const max = data.pages || 1;
  return html`<div class="pager between">
    <span>${counted(data.total, 'result')}</span>
    ${
      resize &&
      html`<select aria-label="Rows per page" value=${limit} onChange=${(e) => {
        resize(+e.target.value);
        change(1);
      }}>
      ${[10, 25, 50, 100].map((n) => html`<option value=${n}>${n} rows</option>`)}
    </select>`
    }
    <div class="flex">${tool('chevron-left', 'Previous page', () => change(page - 1), page <= 1)}
      ${page} / ${fmtCount(max)}
      ${tool('chevron-right', 'Next page', () => change(page + 1), page >= max)}
    </div>
  </div>`;
}

const drafts = new Set();
function useDirty(dirty) {
  useLayoutEffect(() => {
    if (!dirty) return;
    function leave(e) {
      e.preventDefault();
      e.returnValue = true;
    }
    drafts.add(leave);
    window.addEventListener('beforeunload', leave);
    return () => {
      drafts.delete(leave);
      window.removeEventListener('beforeunload', leave);
    };
  }, [dirty]);
}

function Dialog({ name, close, children, actions, tools, variant = 'drawer', dirty = false, busy = false }) {
  const ref = useRef();
  const [discard, ask] = useState(false);
  useDirty(dirty);
  function dismiss() {
    if (!busy) dirty ? ask(true) : close();
  }
  useLayoutEffect(() => {
    const dialog = ref.current;
    dialog.showModal();
    dialog.querySelector('[data-focus]')?.focus();
    return () => dialog.close();
  }, []);
  return html`<dialog class=${variant} ref=${ref} aria-label=${name}
    onClick=${(e) => {
      if (e.target === ref.current) dismiss();
    }}
    onCancel=${(e) => {
      e.preventDefault();
      dismiss();
    }}>
    <div class="sheet">
      <div class="between sheet-head"><h2 class="grow">${name}</h2>${tools}${tool('x', 'Close', dismiss, busy)}</div>
      <div class="sheet-body stack">${children}</div>
      ${actions && html`<div class="sheet-foot flex wrap">${actions}</div>`}
    </div>
    ${discard && html`<${Confirm} name="Discard changes?" action="Discard" close=${() => ask(false)} accept=${close}>Your unsaved edits will be lost.<//>`}
  </dialog>`;
}

function Confirm({ name, children, action, close, accept, safe = false }) {
  const task = useTask();
  return html`<${Dialog} name=${name} close=${close} busy=${task.busy} variant="popup" actions=${html`
    <button data-focus disabled=${task.busy} onClick=${close}>Cancel</button>
    <button class=${safe ? 'primary' : 'danger'} disabled=${task.busy} onClick=${() => task.run(accept)}>${task.busy ? 'Working…' : action}</button>`}>
    ${children}${issue(task.error)}
  <//>`;
}

function Field({ label, value, change, options, type = 'text', hint, inputRef, ...attrs }) {
  const props = {
    ref: inputRef,
    'aria-label': typeof label === 'string' ? label : undefined,
    value: value ?? '',
    onInput: (e) => change(e.target.value),
    ...attrs,
  };
  return html`<label class="field"><span>${label}</span>
    ${
      options
        ? html`<select ...${props}>${Object.entries(options).map(([k, v]) => html`<option value=${k}>${v}</option>`)}</select>`
        : type === 'textarea'
          ? html`<textarea ...${props}/>`
          : html`<input type=${type} ...${props}/>`
    }
    ${hint && html`<small>${hint}</small>`}</label>`;
}

const optionsFor = (list) => Object.fromEntries(list.map((v) => [v, title(v)]));
const toggle = (label, checked, change) =>
  html`<label class="flex"><input type="checkbox" checked=${!!checked} onChange=${(e) => change(e.target.checked)}/>${label}</label>`;
function notify(message) {
  window.dispatchEvent(new CustomEvent('toast', { detail: message }));
}
function Toast() {
  const [text, set] = useState('');
  useEffect(() => {
    let timer;
    function show(e) {
      set(e.detail);
      clearTimeout(timer);
      timer = setTimeout(() => set(''), 3200);
    }
    window.addEventListener('toast', show);
    return () => {
      clearTimeout(timer);
      window.removeEventListener('toast', show);
    };
  }, []);
  return html`<div role="status" class="toast">${text && icon('circle-check')}${text}</div>`;
}
