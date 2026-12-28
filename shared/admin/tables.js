const jsonTypes = ['json', 'vector', 'roles', 'set', 'refMulti'];
const numeric = ['number', 'integer', 'timestamp'];
const fileTypes = ['fileSingle', 'fileMulti'];
const isExpression = (q) => /[=<>~]/.test(q);
const safeURL = (file) => {
  try {
    const url = new URL(file.url, location.origin);
    if (
      typeof file.url === 'string' &&
      file.url &&
      url.origin === location.origin &&
      /^https?:$/.test(url.protocol)
    )
      return url.href;
  } catch {}
};
const compactTime = new Intl.DateTimeFormat(undefined, {
  year: 'numeric',
  month: 'short',
  day: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hourCycle: 'h23',
});
const shortTime = new Intl.DateTimeFormat(undefined, {
  dateStyle: 'short',
  timeStyle: 'short',
  hourCycle: 'h23',
});
function cell(value, field, primary, linked = false) {
  if (value == null || value === '') return html`<span class="muted">—</span>`;
  if (field?.type === 'bcrypt' || value === '[REDACTED]') return '••••••';
  if (field?.type === 'timestamp' && !Number.isNaN(new Date(value).getTime()))
    return html`<time title=${when(value)}><span>${compactTime.format(new Date(value))}</span><span>${shortTime.format(new Date(value))}</span></time>`;
  if (linked)
    return html`<a class="reference" href=${'#' + tableURL(field.refTable) + '/' + enc(value)}
      title=${'View in ' + field.refTable} onClick=${(e) => e.stopPropagation()}><code>${String(value)}</code></a>`;
  if (primary || field?.type === 'ref') return html`<code class="identity">${String(value)}</code>`;
  if (field?.type === 'enum' || typeof value === 'boolean')
    return html`<span class=${'tag ' + (value === true ? 'positive' : value === false ? '' : 'purple')}>${String(value)}</span>`;
  if (field?.type === 'fileSingle') return fileDisplayName(value);
  if (field?.type === 'fileMulti') return value.length + ' files';
  return typeof value === 'object' ? JSON.stringify(value) : String(value);
}

function Rows({ table, archived, tables, has, changes, reload, rowID, favorites, toggle, find }) {
  const { name, schema } = table;
  const [page, go] = useState(1);
  const [limit, size] = useState(25);
  let initial = '';
  if (rowID && schema && !archived) {
    try {
      initial = Object.keys(schema)[0] + '=' + JSON.stringify(decodeURIComponent(rowID));
    } catch {}
  }
  const [query, search] = useState(initial);
  const [applied, apply] = useState(initial);
  const [layout, saveLayout] = usePreference('flop_admin_columns/' + tableURL(name, archived), {});
  const [modal, open] = useState('');
  const [selected, select] = useState(null);
  const [action, ask] = useState('');
  const task = useTask();
  const base = (archived ? '/archive' : '') + '/tables/' + enc(name) + '/rows';
  const params = new URLSearchParams({ page, limit, offset: (page - 1) * limit });
  if (applied) params.set(isExpression(applied) ? 'filter' : 'search', applied);
  const result = useData(base + '?' + params);
  const rows = result.data?.rows || [];
  const cols = Object.keys(schema || rows[0] || {});
  const pk = archived ? '_archiveId' : cols[0];
  const writable = has('write') && !archived && !table.readOnly && !!schema;
  const label = ['title', 'name', 'email', 'username', 'subject'].find((k) => cols.includes(k)) || pk;
  const priority = [
    label,
    archived ? '_deletedAt' : null,
    ...cols.filter((k) => ['boolean', 'enum'].includes(schema?.[k]?.type)),
    'createdAt',
    pk,
  ];
  const defaults = [...new Set([...priority, ...cols])].filter((k) => cols.includes(k));
  const { visible } = columnLayout(defaults, layout);
  // Only link IDs that can be resolved by the primary-key route.
  const links = new Set(
    visible.filter((k) => {
      const field = schema?.[k];
      if (field?.type !== 'ref') return false;
      const target = tables.find((t) => t.name === field.refTable);
      return target?.schema && (!field.refField || field.refField === Object.keys(target.schema)[0]);
    }),
  );
  const numberWidth = Math.max(3, fmtCount(page * limit).length);
  const index = selected ? rows.findIndex((r) => r[pk] === selected[pk]) : -1;
  useEffect(() => {
    if (changes.has(name) || changes.has('*')) result.reload();
  }, [changes]);
  useEffect(() => {
    if (result.data && page > Math.max(1, result.data.pages)) go(Math.max(1, result.data.pages));
  }, [result.data]);
  function close() {
    open('');
    select(null);
    ask('');
  }
  function refresh() {
    reload();
    close();
  }
  function start(row) {
    select(row);
    open('row');
  }
  async function perform() {
    const remove = action === 'Delete';
    await api(
      base + '/' + enc(selected[pk]) + (remove ? '' : '/' + action.toLowerCase()),
      remove ? 'DELETE' : 'POST',
    );
    refresh();
    notify('Row ' + (remove ? 'deleted' : archived ? 'restored' : 'archived'));
  }
  function submit(value) {
    search(value);
    apply(value.trim());
    go(1);
    open('');
  }
  const stale = selected && result.data && !sameValue(rows[index], selected);
  const actions =
    !stale &&
    selected?.[pk] != null &&
    (archived || writable) &&
    html`
    <button class="remove" onClick=${() => ask('Delete')}>${icon('trash-2')}Delete</button>
    ${has('archive') && html`<button onClick=${() => ask(archived ? 'Restore' : 'Archive')}>${icon(archived ? 'archive-restore' : 'archive')}${archived ? 'Restore' : 'Archive'}</button>`}
  `;
  return html`
    <${Heading} name=${html`<span class="table-title flex">
      <button class="plain" aria-label="Switch table" title=${'Switch table · ' + name}
        onClick=${() => find(archived ? 'archives' : 'tables')}>
        ${icon(archived ? 'archive' : 'table-2', 21)}<span class="cut">${name}</span>${icon('chevrons-up-down', 16)}
      </button>
      ${!archived && html`<${Favorite} ...${{ name, favorites, toggle }}/>`}
    </span>`}>
      <button class="schema-button" title="Schema" aria-label="Schema" onClick=${() => open('schema')}>${icon('code-xml')}<span>Schema</span></button>
      ${writable && html`<button class="primary" onClick=${() => start(null)}>${icon('plus')}New row</button>`}
      ${archived && html`<a class="button" href=${'#' + tableURL(name)}>Open table</a>`}
    <//>
    ${
      table.materialized &&
      html`<div class="notice between wrap">
      Materialized · ${table.lastRefreshUnixMilli > 0 ? 'Updated ' + when(table.lastRefreshUnixMilli) : 'Never refreshed'}
      <button disabled=${task.busy} onClick=${() =>
        task.run(async () => {
          await api('/materialized/' + enc(name) + '/refresh', 'POST');
          refresh();
          notify('Table refreshed');
        })}>Refresh now</button>
      ${issue(task.error || table.refreshError)}
    </div>`
    }
    <section class="card records">
      <div class="section-head row-tools">
        ${
          archived
            ? html`<strong class="grow">Archived rows</strong>`
            : html`
          <${Search} hint="Search rows" value=${query} change=${(v) => {
            search(v);
            if (!v) submit('');
          }} submit=${() => submit(query)}/>
          <button title="Filter" aria-label="Filter" onClick=${() => open('filter')}>${icon('list-filter')}<span>Filter</span></button>`
        }
        <button title="Columns" aria-label="Columns" class=${sameValue(visible, defaults) ? '' : 'custom-layout'} onClick=${() => open('columns')}>${icon('columns-3')}<span>Columns</span></button>
        ${tool('refresh-cw', 'Reload rows', () => reload())}
      </div>
      ${applied && html`<button class="tag purple applied" onClick=${() => submit('')}><span class="cut">${applied}</span>${icon('x')}</button>`}
      ${
        !result.data
          ? waiting(result)
          : html`
        ${
          !rows.length
            ? empty(
                applied ? 'No matching rows' : archived ? 'No archived rows' : 'No rows yet',
                applied ? 'search' : archived ? 'archive' : 'table-2',
                applied
                  ? html`<button onClick=${() => submit('')}>Clear search and filters</button>`
                  : writable &&
                      html`<button onClick=${() => start(null)}>${icon('plus')}Create the first row</button>`,
              )
            : html`
          <div class="grid-scroll">
            <table aria-label=${name} style=${{ '--digits': numberWidth }}><thead><tr>${visible.map(
              (k, i) => html`<th scope="col" title=${k}>
              ${i === 0 && html`<span class="ordinal" aria-hidden="true">#</span>`}
              ${icon(fieldGlyph(schema?.[k], k === pk), 15)} ${k}</th>`,
            )}<th/></tr></thead>
            <tbody>${rows.map(
              (row, n) => html`<tr class=${n === index ? 'selected' : ''} onClick=${() => start(row)}>
              ${visible.map(
                (
                  k,
                  i,
                ) => html`<td title=${typeof row[k] === 'string' && schema?.[k]?.type !== 'bcrypt' ? row[k] : ''}>
                ${
                  i === 0
                    ? html`<span class="ordinal" aria-hidden="true">${fmtCount((page - 1) * limit + n + 1)}</span>
                      <button class="plain cut" onClick=${(e) => {
                        e.stopPropagation();
                        start(row);
                      }}>${cell(row[k], schema?.[k], k === pk)}</button>`
                    : html`<small class="cut">${k}</small><span class="cut">${cell(row[k], schema?.[k], k === pk, links.has(k))}</span>`
                }
              </td>`,
              )}
              <td>${icon('chevron-right')}</td>
            </tr>`,
            )}</tbody></table>
          </div>`
        }
        <${Pager} data=${result.data} page=${page} change=${go} limit=${limit} resize=${size}/>
      `
      }
    </section>
    ${modal === 'filter' && html`<${Filter} ...${{ cols, schema, submit, query, close }}/>`}
    ${
      modal === 'columns' &&
      html`<${Columns} ...${{ defaults, schema, pk, close }} saved=${layout}
        apply=${(next) => {
          saveLayout(next);
          close();
        }}/>`
    }
    ${
      modal === 'schema' &&
      html`<${Dialog} name="Schema" close=${close} actions=${html`<button onClick=${close}>Done</button>`}>
      <${Schema} ...${{ schema, pk, cols }}/>
    <//>`
    }
    ${
      modal === 'row' &&
      html`<${Editor} key=${selected?.[pk]} ...${{ base, table, cols, pk, tables, selected, close, refresh, actions, writable, has, rows, index, select, label }}
      stale=${stale}/>`
    }
    ${
      action &&
      html`<${Confirm} name=${action + ' row?'} action=${action} close=${() => ask('')} accept=${perform} safe=${action !== 'Delete'}>
      <strong>${name} / ${String(selected[pk])}</strong>
      ${action === 'Delete' ? 'This permanently removes the row. This cannot be undone.' : archived ? 'Return this record to the live table.' : 'Move this record out of the live table. You can restore it from Archive.'}
    <//>`
    }
  `;
}

function Filter({ cols, schema, submit, query, close }) {
  const [field, set] = useState(cols[0]);
  const [op, operator] = useState('=');
  const [value, edit] = useState('');
  const [expr, write] = useState(isExpression(query) ? query : '');
  const raw = numeric.includes(schema?.[field]?.type) || schema?.[field]?.type === 'boolean';
  const clause = field + op + (raw ? value : JSON.stringify(value));
  const combined = expr && value ? '(' + expr + ') && ' + clause : expr || clause;
  return html`<${Dialog} name="Filter rows" close=${close} variant="popup" actions=${html`
    <button onClick=${() => submit('')}>Clear</button>
    <button class="primary" onClick=${() => submit(combined)}>Apply filter</button>`}>
    <${Field} label="Column" options=${Object.fromEntries(cols.map((c) => [c, c]))} value=${field} change=${set}/>
    <${Field} label="Condition" options=${{ '=': 'Equals', '!=': 'Does not equal', '~': 'Contains', '!~': 'Does not contain', '>': 'Greater than', '>=': 'At least', '<': 'Less than', '<=': 'At most' }} value=${op} change=${operator}/>
    <${Field} label="Value" value=${value} change=${edit} placeholder=${schema?.[field]?.type}/>
    <button onClick=${() => {
      write(combined);
      edit('');
    }}>${icon('plus')}Add to expression</button>
    <${Field} type="textarea" label="Expression" value=${expr} change=${write} placeholder=${clause} hint="Combine conditions with && (and) or || (or)."/>
  <//>`;
}

function Reference({ field, tables, value, change, label }) {
  const [query, search] = useState('');
  const [show, pick] = useState(false);
  const options = useData(
    show ? '/tables/' + enc(field.refTable) + '/rows?limit=50&search=' + enc(query) : null,
  );
  const key = field.refField || Object.keys(tables.find((t) => t.name === field.refTable)?.schema || {})[0];
  return html`<div class="field">
    <${Field} ...${{ value, change, label }} placeholder="Row ID"/>
    <details onToggle=${(e) => pick(e.target.open)}><summary>Find in ${field.refTable}</summary>
      <${Search} hint="Search related rows" value=${query} change=${search}/>
      ${
        !options.data
          ? waiting(options)
          : html`<div class="quick">
        ${(options.data.rows || []).map(
          (r) =>
            html`<button class="list-item" type="button" onClick=${(e) => {
              change(String(r[key]));
              e.currentTarget.closest('details').open = false;
            }}>${r.name || r.title || r.email || key} <small>${r[key]}</small></button>`,
        )}
        ${!options.data.total && empty('No matches')}
      </div>`
      }
    </details>
  </div>`;
}

function Editor({
  base,
  table,
  cols,
  pk,
  tables,
  selected,
  close,
  refresh,
  actions,
  writable,
  has,
  stale,
  rows,
  index,
  select,
  label: titleField,
}) {
  const create = !selected;
  const [view, setView] = useState('fields');
  const [values, set] = useState({});
  const task = useTask();
  const created = useRef(null);
  const schema = table.schema || {};
  function input(k) {
    const v = selected?.[k];
    return v == null || schema[k]?.type === 'bcrypt' ? '' : typeof v === 'object' ? pretty(v) : String(v);
  }
  function change(k, v) {
    const next = { ...values, [k]: v };
    if (v === input(k)) delete next[k];
    set(next);
  }
  async function save() {
    const fields = {},
      files = {};
    for (const [k, v] of Object.entries(values)) {
      const type = schema[k]?.type;
      if (fileTypes.includes(type)) {
        const max = schema[k].maxUploadBytes;
        if (max && v.some((f) => f instanceof File && f.size > max))
          throw Error(k + ' allows up to ' + fmtBytes(max) + ' per file.');
        files[k] = v;
        continue;
      }
      if (jsonTypes.includes(type) && !v) fields[k] = null;
      else if (jsonTypes.includes(type)) {
        try {
          fields[k] = JSON.parse(v);
        } catch {
          throw Error(k + ' needs valid JSON.');
        }
      } else if (numeric.includes(type)) {
        if (v && !Number.isFinite(+v)) throw Error(k + ' needs a number.');
        fields[k] = v === '' ? null : +v;
      } else if (type === 'boolean') fields[k] = v === '' ? null : v === 'true';
      else fields[k] = v;
    }
    if (create && !created.current) {
      const data = await api(base, 'POST', fields);
      if (!Object.keys(files).length) {
        refresh();
        notify('Row created');
        return;
      }
      created.current = data.row;
    }
    const row = selected || created.current;
    if (row?.[pk] == null) throw Error('Missing row ID. Reload before editing this row.');
    const url = base + '/' + enc(row[pk]);
    const patch = create ? {} : fields;
    for (const [k, items] of Object.entries(files)) {
      const refs = [];
      for (const file of items) {
        if (file instanceof File) refs.push(await upload(url + '/files/' + enc(k), file));
        else refs.push(file);
      }
      patch[k] = schema[k].type === 'fileSingle' ? refs[0] || null : refs;
    }
    if (Object.keys(patch).length) await api(url, 'PUT', patch);
    refresh();
    notify(create ? 'Row created' : 'Changes saved');
  }
  function field(k) {
    const f = schema[k] || {};
    const value = values[k] ?? input(k);
    const locked =
      !writable ||
      k === pk ||
      f.cached ||
      (!create && (f.type === 'bcrypt' || selected?.[k] === '[REDACTED]'));
    if (create && locked) return null;
    const label = html`<span class="between"><span>${k}${f.required ? ' *' : ''}</span><small>${f.type} ${locked && icon('lock-keyhole', 13)}</small></span>`;
    if (k === pk && selected) {
      return html`<div class="field">${label}<div class="between"><code>${String(selected[k])}</code>
        ${
          navigator.clipboard &&
          tool('copy', 'Copy ID', () =>
            task.run(async () => {
              await navigator.clipboard.writeText(String(selected[k]));
              notify('ID copied');
            }),
          )
        }
      </div></div>`;
    }
    if (fileTypes.includes(f.type)) {
      const multi = f.type === 'fileMulti';
      const items = values[k] || [selected?.[k]].flat().filter(Boolean);
      return html`<div class="field">${label}
        <small>${[...(f.mimeTypes || []), f.maxUploadBytes ? fmtBytes(f.maxUploadBytes) + ' maximum' : ''].filter(Boolean).join(' · ')}</small>
        ${items.map(
          (item, i) => html`<div class="between">
          <${FileLink} file=${item} privateFiles=${has('files')}/>
          ${
            !locked &&
            tool('x', 'Remove file', () =>
              change(
                k,
                items.filter((_, idx) => idx !== i),
              ),
            )
          }
        </div>`,
        )}
        ${
          !locked &&
          has('files') &&
          html`<label class="button">${icon('upload')}${multi ? 'Add files' : items.length ? 'Replace file' : 'Choose file'}
          <input hidden type="file" multiple=${multi} accept=${f.mimeTypes?.join(',')} onChange=${(e) => {
            if (e.target.files.length) change(k, [...(multi ? items : []), ...e.target.files]);
            e.target.value = '';
          }}/></label>`
        }
      </div>`;
    }
    const props = {
      'aria-label': k,
      value,
      label,
      change: (v) => change(k, v),
      disabled: locked || !!created.current,
    };
    if (f.type === 'ref' && f.refTable && !props.disabled)
      return html`<${Reference} ...${props} field=${f} tables=${tables}/>`;
    const options =
      f.type === 'boolean'
        ? { '': 'Unset', true: 'True', false: 'False' }
        : f.type === 'enum'
          ? { '': 'Select…', ...Object.fromEntries((f.enumValues || []).map((x) => [x, x])) }
          : null;
    const type =
      f.type === 'bcrypt'
        ? 'password'
        : numeric.includes(f.type)
          ? 'number'
          : jsonTypes.includes(f.type) || input(k).length > 90 || k === 'body'
            ? 'textarea'
            : 'text';
    return html`<${Field} ...${props} ...${{ options, type }} hint=${f.type === 'timestamp' && value ? when(+value) : ''}/>`;
  }
  const dirty = Object.keys(values).length > 0;
  const fields = [pk, titleField, ...cols].filter((k, i, all) => cols.includes(k) && all.indexOf(k) === i);
  const navigation =
    selected &&
    index >= 0 &&
    html`<div class="record-nav flex">
    ${tool('chevron-left', 'Previous record', () => select(rows[index - 1]), !index || dirty || stale || task.busy)}
    <small>${index + 1} / ${rows.length}</small>
    ${tool('chevron-right', 'Next record', () => select(rows[index + 1]), index === rows.length - 1 || dirty || stale || task.busy)}
  </div>`;
  useEffect(() => {
    function shortcut(e) {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 's') {
        e.preventDefault();
        if (
          writable &&
          !task.busy &&
          !stale &&
          (create || dirty) &&
          document.querySelectorAll('dialog[open]').length === 1
        )
          task.run(save);
      }
    }
    window.addEventListener('keydown', shortcut);
    return () => window.removeEventListener('keydown', shortcut);
  });
  return html`<${Dialog} name=${create ? 'New row' : writable ? 'Edit row' : 'Row details'} tools=${navigation} close=${created.current ? refresh : close} dirty=${dirty} busy=${task.busy}
    actions=${html`${issue(task.error && (created.current ? 'Row created. File update failed. ' : '') + task.error)}
      <fieldset class="flex wrap grow" disabled=${task.busy}>
        ${actions}<span class="grow"/>
        ${
          writable &&
          html`<button class="primary" title="Ctrl or ⌘ + S" disabled=${(!dirty && !create) || stale} onClick=${() => task.run(save)}>
          ${task.busy ? 'Saving…' : created.current ? 'Retry files' : create ? 'Create row' : 'Save changes'}</button>`
        }
      </fieldset>`}>
    <div class="between editor-tabs"><strong class="flex cut">${icon('table-2', 16)}<span class="cut">${table.name}</span></strong>
      ${selected && html`<${Tabs} options=${{ fields: 'Fields', json: 'JSON' }} value=${view} change=${setView}/>`}</div>
    ${stale && issue('This row changed or left the current results. Reopen it before saving.')}
    ${
      view === 'fields'
        ? html`<fieldset class="stack" disabled=${task.busy}>${fields.map(field)}</fieldset>`
        : html`<pre>${pretty(selected)}</pre><small>Saved values only</small>`
    }
  <//>`;
}

function Media({ privateFiles, tables }) {
  const [query, search] = useState('');
  const [q, apply] = useState('');
  const [page, go] = useState(1);
  const [mode, filter] = useState('all');
  const [file, inspect] = useState(null);
  const result = useData(
    '/media?limit=24&page=' + page + '&search=' + enc(q) + (mode === 'orphans' ? '&orphans=1' : ''),
  );
  return html`<${Heading} name="Media">
    <${Search} value=${query} change=${(v) => {
      search(v);
      if (!v) {
        apply('');
        go(1);
      }
    }} submit=${() => {
      apply(query);
      go(1);
    }} hint="Search files"/>
  <//>
  <div class="flex"><${Tabs} options=${{ all: 'All files', orphans: 'Orphaned' }} value=${mode} change=${(
    v,
  ) => {
    filter(v);
    go(1);
  }}/></div>
  ${
    !result.data
      ? waiting(result)
      : html`
    <div class="gallery">${result.data.rows?.map(
      (f) => html`
      <button class="card asset" onClick=${() => inspect(f)}>
        <${Preview} key=${f.path} file=${f} privateFiles=${privateFiles}/>
        <strong class="cut">${fileDisplayName(f)}</strong><small>${fmtBytes(f.diskSize || f.refSize)} · ${f.orphaned ? 'Orphaned' : f.tableName}</small>
      </button>`,
    )}</div>
    ${
      !result.data.rows?.length &&
      empty(
        q
          ? 'No matching files'
          : mode === 'orphans'
            ? 'No orphaned files'
            : 'Files attached to records will appear here.',
        'images',
        q
          ? html`<button onClick=${() => {
              search('');
              apply('');
              go(1);
            }}>Clear search</button>`
          : mode === 'orphans'
            ? html`<button onClick=${() => {
                filter('all');
                go(1);
              }}>View all files</button>`
            : html`<a href="#_/tables" class="button">Browse tables${icon('arrow-right')}</a>`,
      )
    }
    <${Pager} data=${result.data} page=${page} change=${go}/>
  `
  }
  ${
    file &&
    html`<${Dialog} name=${fileDisplayName(file)} close=${() => inspect(null)}>
    ${isImageFile(file) && html`<${Preview} file=${file} privateFiles=${privateFiles} large/>`}
    <strong>${file.mime} · ${fmtBytes(file.diskSize || file.refSize)}</strong>
    ${file.path}
    ${file.orphaned ? 'No referencing row' : html`<a class="link" href=${'#' + tableURL(file.tableName) + (file.rowId && tables.some((t) => t.name === file.tableName) ? '/' + enc(file.rowId) : '')}>${file.tableName} / ${file.rowId} / ${file.fieldName}</a>`}
    <div>${fmtCount(file.thumbCount)} thumbnails · ${fmtBytes(file.thumbBytes)}</div>
    ${!file.orphaned && html`<${FileLink} file=${file} privateFiles=${privateFiles}/>`}
  <//>`
  }`;
}

function fileEndpoint(file) {
  return '/media/file?path=' + enc(file.path);
}

function Preview({ file, privateFiles, large = false }) {
  const [url, set] = useState(null);
  const [failed, fail] = useState(false);
  const fetchPreview =
    isImageFile(file) && !file.orphaned && (large || (file.diskSize || file.refSize) < 2 * 1024 * 1024);
  useEffect(() => {
    if (!fetchPreview) return;
    if (!privateFiles) {
      set(safeURL(file));
      return;
    }
    const controller = new AbortController();
    let src;
    api(fileEndpoint(file), 'GET', undefined, controller.signal)
      .then((r) => r.blob())
      .then((blob) => {
        if (!controller.signal.aborted) {
          src = URL.createObjectURL(blob);
          set(src);
        }
      })
      .catch(() => fail(true));
    return () => {
      controller.abort();
      if (src) URL.revokeObjectURL(src);
    };
  }, [file.path, privateFiles, fetchPreview]);
  if (failed || !url) return large && failed ? 'Preview unavailable' : icon('file', 38);
  return html`<img class=${large ? 'preview' : ''} alt="" src=${url} onError=${() => fail(true)}/>`;
}

function FileLink({ file, privateFiles }) {
  const task = useTask();
  const name = fileDisplayName(file);
  if (!privateFiles || !file.path)
    return safeURL(file)
      ? html`<a class="link" href=${safeURL(file)} target="_blank" rel="noopener">${name}</a>`
      : name;
  async function download() {
    const response = await api(fileEndpoint(file));
    saveDownload(await response.blob(), name);
  }
  return html`<div> <button type="button" class="link" disabled=${task.busy} onClick=${() => task.run(download)}>${icon('download')}${name}</button>${issue(task.error)}</div>`;
}

function saveDownload(blob, filename) {
  const link = document.createElement('a');
  link.href = URL.createObjectURL(blob);
  link.download = filename;
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 60000);
}

// Map order in JSON responses can vary between otherwise identical snapshots.
function sameValue(a, b) {
  if (a === b) return true;
  if (!a || !b || typeof a !== 'object' || typeof b !== 'object' || Array.isArray(a) !== Array.isArray(b))
    return false;
  const keys = Object.keys(a);
  return (
    keys.length === Object.keys(b).length && keys.every((k) => Object.hasOwn(b, k) && sameValue(a[k], b[k]))
  );
}

function Schema({ schema, pk, cols }) {
  if (!schema) return empty('The server did not provide a schema');
  return html`
    ${cols.map((k) => {
      const f = schema[k];
      return html`<div class="schema-row">
        <div class="between"><strong>${k}</strong><code>${f.type}</code></div>
        <div class="chip-list">
          ${[pk === k && 'Primary key', f.required && 'Required', f.unique && 'Unique', f.cached && 'Cached', ...(f.enumValues || []), ...(f.mimeTypes || [])].filter(Boolean).map((tag) => html`<span class="tag">${tag}</span>`)}
          ${f.refTable && html`<a class="link flex" href=${'#' + tableURL(f.refTable)}>${icon('arrow-up-right')}${f.refTable}.${f.refField || 'id'}</a>`}
        </div></div>`;
    })}
    <details><summary>Raw schema</summary><pre>${pretty(schema)}</pre></details>`;
}
