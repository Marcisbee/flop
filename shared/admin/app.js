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

function Sidebar({ groups, section, dismiss, favorites, name }) {
  const current = section === '_/tables' && favorites.includes(name) ? tableURL(name) : section;
  const links = [...groups];
  if (favorites.length) links.splice(1, 0, ['Favorites', favorites.map((k) => [tableURL(k), k, 'table-2'])]);
  return html`<aside class="sidebar">
    <div class="brand"><a href="#" onClick=${dismiss}>
      <span class="flex" dangerouslySetInnerHTML=${{ __html: document.querySelector('#logo').innerHTML }}/>
      Flop</a><span class="tag">Admin</span>${dismiss && tool('x', 'Close menu', dismiss)}</div>
    <nav>${links.map(
      ([label, links]) => html`<div class="nav-group">
      <div class="eyebrow">${label}</div>
      ${links.map(
        ([
          url,
          name,
          glyph,
        ]) => html`<a href=${'#' + url} onClick=${dismiss} aria-current=${current === url ? 'page' : null}>
        ${icon(glyph, 18)}<span class="cut" title=${name}>${name}</span></a>`,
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

function QuickFind({ groups, tables, archives, close, mode, favorites }) {
  const switching = mode === 'tables' || mode === 'archives';
  const archive = mode === 'archives';
  const [query, set] = useState('');
  const [selected, pick] = useState(0);
  const links = [
    ...(switching ? [] : groups.flatMap(([, links]) => links)),
    ...(archive
      ? []
      : tables
          .map((t) => [
            tableURL(t.name),
            t.name,
            favorites.includes(t.name) ? 'star' : 'table-2',
            switching ? counted(t.rowCount, 'row') : 'Table',
          ])
          .sort((a, b) => Number(b[2] === 'star') - Number(a[2] === 'star'))),
    ...(mode === 'tables'
      ? []
      : archives
          .filter((t) => archive || t.rowCount)
          .map((t) => [
            tableURL(t.name, true),
            t.name,
            'archive',
            archive ? counted(t.rowCount, 'row') : 'Archive',
          ])),
  ].filter(([, name, , label]) =>
    (name + ' ' + (label || '')).toLowerCase().includes(query.trim().toLowerCase()),
  );
  const active = Math.min(selected, links.length - 1);
  function keys(e) {
    if (e.isComposing) return;
    if (e.key === 'Escape') {
      e.preventDefault();
      close();
      return;
    }
    if (e.key === 'Enter' && e.target.tagName === 'INPUT' && links[active]) {
      e.preventDefault();
      location.hash = links[active][0];
      close();
    }
    if (['ArrowDown', 'ArrowUp'].includes(e.key) && links.length) {
      e.preventDefault();
      const next = (active + (e.key === 'ArrowDown' ? 1 : -1) + links.length) % links.length;
      pick(next);
      e.currentTarget.querySelectorAll('a')[next].scrollIntoView({ block: 'nearest' });
    }
  }
  return html`<${Dialog} variant="popup" name=${switching ? 'Switch table' : 'Quick find'} close=${close}>
    <div class="stack" onKeyDown=${keys}>
      <${Search} focus hint=${switching ? 'Find a table' : 'Find tables or pages…'} value=${query} change=${(
        value,
      ) => {
        set(value);
        pick(0);
      }}/>
      <div class="quick finder-results">${links.map(
        ([url, name, glyph, label], i) => html`
        <a class=${active === i ? 'active' : ''} href=${'#' + url} onClick=${close}>${icon(glyph)}<span class="grow cut">${name}</span><small>${label}</small></a>`,
      )}
        ${!links.length && empty('No matches')}
      </div>
      <div class="desktop key-guide"><kbd>↑</kbd><kbd>↓</kbd> Navigate <kbd>Enter</kbd> Open <kbd>Esc</kbd> Close</div>
    </div>
  <//>`;
}

function App() {
  const [route, go] = useState(location.hash.slice(1));
  const [menu, show] = useState(false);
  const [hidden, hide] = useState(false);
  const [quick, find] = useState(false);
  const [saved, save] = usePreference('flop_admin_favorites', []);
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
  const available = new Set(tables.map((t) => t.name));
  const favorites = Array.isArray(saved) ? saved.filter((k) => available.has(k)) : [];
  function toggle(k) {
    save(favorites.includes(k) ? favorites.filter((v) => v !== k) : [...favorites, k]);
  }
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
    if (section === '')
      return html`<${Overview} ...${{ tables, archives, archive, media, has, reload, favorites, toggle }}/>`;
    if (section === '_/tables' || archived) {
      if (archived && !archive.data) return waiting(archive);
      const list = archived ? archives : tables;
      if (!name) return html`<${Directory} tables=${list} ...${{ archived, favorites, toggle }}/>`;
      const table = list.find((t) => t.name === name);
      if (table)
        return html`<${Rows} rowID=${route.split('/')[3]} ...${{ table, archived, tables, has, changes, reload, favorites, toggle, find }}/>`;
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
    <${Sidebar} ...${{ groups, section, name, favorites }}/>
    ${
      menu &&
      html`<${Dialog} variant="menu" name="Navigation" close=${() => show(false)}>
      <${Sidebar} ...${{ groups, section, name, favorites }} dismiss=${() => show(false)}/><//>`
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
          <button class="finder" aria-label="Quick find" onClick=${() => find(true)}>${icon('search')}<span>Quick find</span><kbd>${/Mac|iPhone|iPad/.test(navigator.platform) ? '⌘ K' : 'Ctrl K'}</kbd></button>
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
    ${quick && html`<${QuickFind} ...${{ groups, tables, archives, favorites }} mode=${quick} close=${() => find(false)}/>`}
    <${Toast}/>
  </div>`;
}
render(html`<${App}/>`, document.getElementById('app'));
