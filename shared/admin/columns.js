function fieldGlyph(field, primary) {
  if (primary) return 'key-round';
  const type = field?.type;
  if (type === 'timestamp') return 'calendar';
  if (type === 'boolean') return 'toggle-right';
  if (type === 'ref' || type === 'refMulti') return 'link-2';
  if (type === 'enum') return 'list-filter';
  if (type === 'bcrypt') return 'lock-keyhole';
  if (fileTypes.includes(type)) return 'file';
  if (numeric.includes(type)) return 'hash';
  if (jsonTypes.includes(type)) return 'brackets';
  return 'type';
}

// Reconcile saved layouts with the current schema. New fields start visible.
function columnLayout(defaults, saved) {
  const valid = new Set(defaults);
  const known = (list) => (Array.isArray(list) ? list.filter((k) => valid.has(k)) : []);
  const order = [...new Set([...known(saved.order), ...defaults])];
  const hidden = new Set(known(saved.hidden));
  if (hidden.size === order.length) hidden.clear();
  return { order, visible: order.filter((k) => !hidden.has(k)) };
}

function Columns({ defaults, saved, schema, pk, close, apply }) {
  const [draft, set] = useState(saved);
  const [query, search] = useState('');
  const { order, visible } = columnLayout(defaults, draft);
  const shown = new Set(visible);
  const results = order.filter((k) => k.toLowerCase().includes(query.trim().toLowerCase()));
  function toggle(k) {
    if (shown.has(k)) shown.delete(k);
    else shown.add(k);
    set({ order, hidden: order.filter((key) => !shown.has(key)) });
  }
  function move(k, index) {
    const next = order.filter((key) => key !== k);
    next.splice(index, 0, k);
    set({ order: next, hidden: order.filter((key) => key !== k && !shown.has(key)) });
    search('');
  }
  return html`<${Dialog} name="Columns" close=${close}
    actions=${html`<button class="plain link" onClick=${() => {
      set({});
      search('');
    }}>Reset</button>
    <span class="grow"/><button onClick=${close}>Cancel</button>
    <button class="primary" onClick=${() => apply(draft)}>Apply layout</button>`}>
    <${Search} hint="Find a column" value=${query} change=${search}/>
    <div class="between"><strong>${visible.length} of ${order.length} visible</strong>
      <button class="plain link" disabled=${visible.length === order.length}
        onClick=${() => set({ order })}>Show all</button>
    </div>
    <div class="phone-preview">
      <small class="flex">${icon('smartphone', 15)}Phone summary · first three visible</small>
      <div class="flex wrap">${visible.slice(0, 3).map((k) => html`<span class="tag">${k}</span>`)}</div>
    </div>
    <div class="column-list">
      ${results.map((k) => {
        const index = order.indexOf(k);
        const checked = shown.has(k);
        return html`<div key=${k} class="column-option flex">
          <label class="flex grow" title=${k}>
            <input type="checkbox" checked=${checked} disabled=${checked && visible.length === 1}
              onChange=${() => toggle(k)}/>
            ${icon(fieldGlyph(schema?.[k], k === pk), 16)}
            <span class="cut">${k}${schema?.[k]?.type && html`<small aria-hidden="true">${schema[k].type}</small>`}</span>
          </label>
          ${tool('arrow-up-to-line', 'Show ' + k + ' first', () => move(k, 0), visible[0] === k)}
          ${tool('arrow-up', 'Move ' + k + ' up', () => move(k, index - 1), !checked || !index || !!query)}
          ${tool('arrow-down', 'Move ' + k + ' down', () => move(k, index + 1), !checked || index === order.length - 1 || !!query)}
        </div>`;
      })}
      ${!results.length && empty('No matching columns')}
    </div>
    <small>Saved in this browser for this table.</small>
  <//>`;
}
