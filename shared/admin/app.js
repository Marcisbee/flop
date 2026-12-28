function navigation(has) {
  return [
    [
      'Workspace',
      [
        ['', 'Overview', 'layout-dashboard'],
        ['_/tables', 'Tables', 'table-2'],
        has('media') && ['_media', 'Media', 'images'],
        has('archive') && ['_archive', 'Archive', 'archive'],
      ],
    ],
    [
      'Monitoring',
      [
        has('analytics') && ['_analytics-volume', 'Requests', 'activity'],
        has('analytics') && ['_analytics-performance', 'Performance', 'chart-no-axes-combined'],
        has('analytics') && has('indexes') && ['_observe', 'Indexes', 'server'],
      ],
    ],
    [
      'Management',
      [
        has('workflow') && ['_workflow', 'Workflows', 'workflow'],
        has('settings') && ['_backups', 'Backups', 'hard-drive-download'],
        has('settings') && ['_mail', 'Mail', 'mail'],
      ],
    ],
  ]
    .map(([label, links]) => [label, links.filter(Boolean)])
    .filter(([, links]) => links.length);
}
const tableURL = (name, archive = false) => (archive ? '_archive/' : '_/table/') + enc(name);

function Sidebar({ groups, section, dismiss }) {
  return html`<aside class="sidebar">
    <div class="brand"><a href="#" onClick=${dismiss}>
      <span class="flex" dangerouslySetInnerHTML=${{ __html: document.querySelector('#logo').innerHTML }}/>
      Flop</a><span class="tag">Admin</span>${dismiss && tool('x', 'Close menu', dismiss)}</div>
    <nav>${groups.map(
      ([label, links]) => html`<div class="nav-group">
      <div class="eyebrow">${label}</div>
      ${links.map(
        ([
          url,
          name,
          glyph,
        ]) => html`<a href=${'#' + url} onClick=${dismiss} aria-current=${section === url ? 'page' : null}>
        ${icon(glyph, 19)}${name}</a>`,
      )}
    </div>`,
    )}</nav>
    <div class="profile flex"><span class="avatar">${icon('shield-check', 20)}</span>
      <div class="grow cut"><strong>${TOKEN === 'no-auth' ? 'Local access' : 'Superadmin'}</strong><small class="cut">${location.host}</small></div>
      ${
        TOKEN !== 'no-auth' &&
        tool('log-out', 'Sign out', () => {
          if (confirm('Sign out of Flop?')) logout();
        })
      }
    </div>
  </aside>`;
}

function QuickFind({ groups, tables, archives, close }) {
  const [query, set] = useState('');
  const [selected, pick] = useState(0);
  const links = [
    ...groups.flatMap(([, links]) => links),
    ...tables.map((t) => [tableURL(t.name), t.name, 'table-2', 'Table']),
    ...archives.filter((t) => t.rowCount).map((t) => [tableURL(t.name, true), t.name, 'archive', 'Archive']),
  ].filter(([, name, , label]) => (name + ' ' + (label || '')).toLowerCase().includes(query.toLowerCase()));
  function keys(e) {
    if (e.key === 'Enter' && links[selected]) {
      e.preventDefault();
      location.hash = links[selected][0];
      close();
    }
    if (['ArrowDown', 'ArrowUp'].includes(e.key) && links.length) {
      e.preventDefault();
      const next = (selected + (e.key === 'ArrowDown' ? 1 : -1) + links.length) % links.length;
      pick(next);
      e.currentTarget.querySelectorAll('a')[next].scrollIntoView({ block: 'nearest' });
    }
  }
  return html`<${Dialog} variant="popup" name="Quick find" close=${close}>
    <div class="stack" onKeyDown=${keys}>
      <input data-focus placeholder="Find tables or pages…" value=${query} onInput=${(e) => {
        set(e.target.value);
        pick(0);
      }}/>
      <div class="quick">${links.map(
        ([url, name, glyph, label], i) => html`
        <a class=${selected === i ? 'active' : ''} href=${'#' + url} onClick=${close}>${icon(glyph)}<span class="grow cut">${name}</span><small>${label}</small></a>`,
      )}
        ${!links.length && empty('No matches')}
      </div>
    </div>
  <//>`;
}

function App() {
  const [route, go] = useState(location.hash.slice(1));
  const [menu, show] = useState(false);
  const [hidden, hide] = useState(false);
  const [quick, find] = useState(false);
  const [dark, theme] = useState(() =>
    localStorage.flop_theme
      ? localStorage.flop_theme === 'dark'
      : matchMedia('(prefers-color-scheme: dark)').matches,
  );
  const catalog = useData('/tables');
  const has = (flag) => catalog.data?.features.includes(flag);
  const archive = useData(has('archive') ? '/archive/tables' : null);
  const media = useData(has('media') ? '/media?limit=1' : null);
  const [changes, signal] = useState(new Set());
  const reload = useCallback((updates = null, counts = true) => {
    if (counts) {
      catalog.reload();
      archive.reload();
    }
    if (!updates) media.reload();
    signal(updates || new Set(['*']));
  }, []);
  const status = useLive(has('live'), reload);
  useEffect(() => {
    document.documentElement.dataset.theme = dark ? 'dark' : 'light';
  }, [dark]);
  useEffect(() => {
    function navigate(e) {
      if (drafts.size && !confirm('Discard unsaved changes and leave this page?')) {
        history.replaceState(null, '', e.oldURL);
        return;
      }
      go(location.hash.slice(1));
      show(false);
      find(false);
      document.querySelector('main')?.scrollTo(0, 0);
    }
    function key(e) {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault();
        if (!document.querySelector('dialog[open]')) find(true);
      }
    }
    window.addEventListener('hashchange', navigate);
    window.addEventListener('keydown', key);
    return () => {
      window.removeEventListener('hashchange', navigate);
      window.removeEventListener('keydown', key);
    };
  }, []);
  if (!catalog.data) return waiting(catalog);
  const tables = catalog.data.tables || [];
  const archives = archive.data?.tables || [];
  const groups = navigation(has);
  const [head, tail] = route.split('/');
  const archived = head === '_archive';
  let section = head === '_analytics' ? '_analytics-volume' : head;
  let name;
  try {
    if (archived && tail) name = decodeURIComponent(tail);
    else if (route.startsWith('_/')) {
      section = '_/tables';
      if (route.startsWith('_/table/')) name = decodeURIComponent(route.split('/')[2]);
    } else if (head && !groups.some(([, links]) => links.some(([url]) => url === section))) {
      section = '_/tables';
      name = decodeURIComponent(head);
    }
  } catch {
    name = route;
  }
  const label = groups.flatMap(([, links]) => links).find(([url]) => url === section)?.[1];
  function page() {
    if (section === '') return html`<${Overview} ...${{ tables, archives, archive, media, has, reload }}/>`;
    if (section === '_/tables' || archived) {
      if (archived && !archive.data) return waiting(archive);
      const list = archived ? archives : tables;
      if (!name) return html`<${Directory} tables=${list} archived=${archived}/>`;
      const table = list.find((t) => t.name === name);
      if (table)
        return html`<${Rows} rowID=${route.split('/')[3]} ...${{ table, archived, tables, has, changes, reload }}/>`;
    }
    if (section === '_media') return html`<${Media} tables=${tables} privateFiles=${has('files')}/>`;
    if (section === '_observe') return html`<${Indexes}/>`;
    if (section === '_workflow') return html`<${Workflows} tables=${tables} start=${tail}/>`;
    if (section === '_backups') return html`<${Backups}/>`;
    if (section === '_mail') return html`<${Mail}/>`;
    if (section.startsWith('_analytics'))
      return html`<${Analytics} performance=${section.endsWith('performance')}/>`;
    return empty('Page or table unavailable');
  }
  return html`<div class=${'shell' + (hidden ? ' collapsed' : '')}>
    <${Sidebar} ...${{ groups, section }}/>
    ${
      menu &&
      html`<${Dialog} variant="menu" name="Navigation" close=${() => show(false)}>
      <${Sidebar} ...${{ groups, section }} dismiss=${() => show(false)}/><//>`
    }
    <div class="workspace">
      <header class="between">
        <div class="flex cut">
          ${tool('panel-left', 'Toggle navigation', () => (matchMedia('(max-width: 860px)').matches ? show(true) : hide(!hidden)))}
          <span class="divider"></span>
          <a class="desktop" href="#">Workspace</a><span class="desktop flex">${icon('chevron-right', 14)}</span>
          <a href=${'#' + section}>${label}</a>
          ${name && html`${icon('chevron-right', 14)}<strong class="cut">${name}</strong>`}
        </div>
        <div class="flex">
          <button class="finder" aria-label="Quick find" onClick=${() => find(true)}>${icon('search')}<span>Search…</span><kbd>⌘ K</kbd></button>
          ${status && html`<span class=${'status ' + status} role="status">${status}</span>`}
          <span class="divider"></span>
          ${tool(dark ? 'sun' : 'moon', 'Toggle theme', () => {
            localStorage.flop_theme = dark ? 'light' : 'dark';
            theme(!dark);
          })}
        </div>
      </header>
      <main><div class="content" key=${route}>
        ${catalog.error && html`<button onClick=${catalog.reload}>Table refresh failed · Retry</button>`}
        ${page()} </div></main>
    </div>
    ${quick && html`<${QuickFind} ...${{ groups, tables, archives }} close=${() => find(false)}/>`}
    <${Toast}/>
  </div>`;
}
render(html`<${App}/>`, document.getElementById('app'));
