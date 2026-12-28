const palette = ['#7357ee', '#4798fc', '#2bc4a6', '#ffa84e', '#f279a6', '#9ca6bd'];
const sumRows = (list) => list.reduce((sum, t) => sum + t.rowCount, 0);

// Four small illustrations share the same perspective and light source.
function Artwork({ kind }) {
  const shape = [
    html`<g transform="translate(40 43) skewY(-16)">
      ${[8, 0].map((y) => html`<rect x="-24" y=${y - 22} width="48" height="43" rx="6" fill="url(#ink0)"/>`)}
      <rect x="-26" y="-25" width="48" height="43" rx="6" fill="url(#paper0)"/>
      <path d="M-26 -13H22 M-26 -3H22 M-26 7H22 M-11 -13V18 M5 -13V18" stroke="#fff" stroke-width="2.2"/>
      <rect x="-26" y="-25" width="48" height="43" rx="6" stroke="white" fill="none"/>
    </g>`,
    [43, 30, 17].map(
      (y) => html`<g transform=${'translate(39 ' + y + ')'}>
      <path d="M-24 0v12a24 10 0 0 0 48 0V0" fill="url(#ink1)"/>
      <ellipse rx="24" ry="10" fill="url(#paper1)" stroke="white"/>
      <circle cx="15" cy="12" r="1.7" fill="white"/>
    </g>`,
    ),
    html`<g transform="translate(40 38)">
      <rect x="-23" y="-20" width="44" height="40" rx="6" fill="url(#ink2)" transform="rotate(13) translate(3 -6)"/>
      <g transform="rotate(-12) translate(-4 4)">
        <rect x="-23" y="-19" width="46" height="40" rx="6" fill="url(#paper2)" stroke="white" stroke-width="2"/>
        <circle cx="-10" cy="-7" r="4.5" fill="#fff"/>
        <path d="M-20 13L-9 2L-3 7L9 -5L20 8V14Q20 18 16 18H-16Q-20 18 -20 13" fill="url(#ink2)"/>
      </g>
    </g>`,
    html`<g stroke="white" stroke-linejoin="round">
      <path d="M15 27L42 37L66 25V53L42 66L15 56Z" fill="url(#paper3)"/>
      <path d="M42 37L66 25V53L42 66Z" fill="url(#ink3)"/>
      <path d="M11 22L42 33L69 20V30L42 44L11 32Z" fill="url(#ink3)"/>
      <path d="M11 22L38 10L69 20L42 33Z" fill="url(#paper3)"/>
      <path d="M23 43L34 47" stroke-width="4" stroke-linecap="round"/>
    </g>`,
  ];
  return html`<svg aria-hidden="true" class="art" viewBox="0 0 80 76" style=${{ color: palette[kind] }}>
    <defs>
      <linearGradient id=${'ink' + kind}><stop stop-color="currentColor"/><stop offset=".45" stop-color="currentColor" stop-opacity=".68"/><stop offset="1" stop-color="currentColor"/></linearGradient>
      <linearGradient id=${'paper' + kind} x2="1" y2="1"><stop stop-color="white" stop-opacity=".7"/><stop offset="1" stop-color="currentColor"/></linearGradient>
    </defs>
    ${shape[kind]}
  </svg>`;
}

function Distribution({ tables }) {
  const [active, highlight] = useState(null);
  const total = sumRows(tables);
  const items = tables.filter((t) => t.rowCount).sort((a, b) => b.rowCount - a.rowCount);
  if (items.length > 5) items.push({ name: 'Other', other: true, rowCount: sumRows(items.splice(4)) });
  const focus = items[active];
  let offset = 0;
  return html`<section class="card pad distribution">
    <h2>Row distribution</h2>
    <div class="split">
      <div class="ring">
        <svg viewBox="0 0 120 120" aria-hidden="true">
          <circle cx="60" cy="60" r="50" stroke="var(--line)"/>
          ${items.map((t, i) => {
            const size = (100 * t.rowCount) / total;
            const start = offset;
            offset += size;
            const span = items.length > 1 ? size - Math.min(0.6, size * 0.12) : size;
            return html`<circle cx="60" cy="60" r="50" stroke=${palette[i]} pathLength="100"
              opacity=${focus && active !== i ? 0.3 : 1}
              onPointerEnter=${() => highlight(i)} onPointerLeave=${() => highlight(null)}
              stroke-dasharray=${span + ' ' + (100 - span)} stroke-dashoffset=${-start}/>`;
          })}
        </svg>
        <div><strong>${fmtCount(focus?.rowCount ?? total)}</strong><small class="cut">${focus?.name || 'Rows'}</small></div>
      </div>
      <div class="legend">${items.map(
        (t, i) => html`
        <a href=${'#' + (t.other ? '_/tables' : tableURL(t.name))} title=${t.name + ' · ' + fmtCount(t.rowCount)}
          onPointerEnter=${() => highlight(i)} onPointerLeave=${() => highlight(null)}
          onFocus=${() => highlight(i)} onBlur=${() => highlight(null)}>
          <i style=${{ background: palette[i] }}/><span class="grow cut">${t.name}</span>
          <span class="muted">${fmtCount(t.rowCount)}</span>
          <strong>${+((100 * t.rowCount) / total).toFixed(1)}%</strong>
        </a>`,
      )}${!total && 'No rows yet'}</div>
    </div>
  </section>`;
}

function Overview({ tables, archives, archive, media, has, reload, favorites, toggle }) {
  const [range, setRange] = useState('24h');
  const metrics = useData(has('analytics') ? '/analytics/timeseries?window=' + range : null, 30000);
  const stats = [
    ['Tables', tables.length, '_/tables'],
    ['Total rows', sumRows(tables), '_/tables'],
    has('media') && ['Media files', media.data?.total, '_media'],
    has('archive') && ['Archived rows', archive.data && sumRows(archives), '_archive'],
  ];
  return html`
    <${Heading} name="Overview">
      ${has('analytics') && html`<${Range} value=${range} change=${setRange}/>`}
      <button aria-label="Refresh overview" title="Refresh overview" onClick=${() => {
        reload();
        metrics.reload();
      }}>${icon('refresh-cw')}</button>
    <//>
    <div class="stats">${stats.map(
      (s, i) =>
        s &&
        html`<a href=${'#' + s[2]} class="card stat" style=${{ '--hue': palette[i] }}>
      <div><span>${s[0]}</span><strong title=${fmtCount(s[1])}>${s[1] == null ? '—' : fmtCount(s[1])}</strong></div><${Artwork} kind=${i}/>
    </a>`,
    )}</div>
    <div class=${has('analytics') ? 'charts' : ''}>
      ${has('analytics') && html`<${Activity} result=${metrics} range=${range}/>`}
      <${Distribution} tables=${tables}/>
    </div>
    <${Directory} ...${{ tables, favorites, toggle }} compact/>
  `;
}

function Directory({ tables, archived = false, compact = false, favorites, toggle }) {
  const [query, search] = useState('');
  const [order, sort] = useState(compact || archived ? 'rows' : 'name');
  const [reverse, flip] = useState(false);
  const largest = tables.reduce((n, t) => Math.max(n, t.rowCount), 1);
  const rows = tables
    .filter((t) => t.name.toLowerCase().includes(query.toLowerCase()))
    .sort(
      (a, b) =>
        (reverse ? -1 : 1) * (order === 'rows' ? b.rowCount - a.rowCount : a.name.localeCompare(b.name)),
    );
  function sorter(field, label) {
    return html`<button class="plain" onClick=${() => {
      flip(field === order && !reverse);
      sort(field);
    }}>
      ${label}${icon(order === field ? ((field === 'rows') !== reverse ? 'arrow-down' : 'arrow-up') : 'arrow-up-down', 14)}</button>`;
  }
  return html`
    ${!compact && html`<${Heading} name=${archived ? 'Archive' : 'Tables'}><${Search} hint="Find a table" value=${query} change=${search}/><//>`}
    <section class=${'card directory' + (archived ? '' : ' with-favorites')}>
      ${compact && html`<div class="between section-head"><h2>Tables</h2><a class="link flex" href="#_/tables">View all ${icon('arrow-right', 15)}</a></div>`}
      <div class="directory-row labels">${sorter('name', 'Table name')}<span>Type</span><span class="desktop">Columns</span>${sorter('rows', 'Rows')}</div>
      ${rows.slice(0, compact ? 6 : undefined).map(
        (t) => html`<div class="directory-entry">
        <a class="directory-row" href=${'#' + tableURL(t.name, archived)}>
        <strong class="flex cut">${icon(archived ? 'archive' : t.materialized ? 'layers' : 'table-2', 17)}<span class="cut">${t.name}</span></strong>
        <span><span class="tag ${t.materialized ? 'purple' : ''}">${archived ? 'Archive' : t.materialized ? 'Materialized' : t.readOnly ? 'Read only' : t.name.startsWith('_') ? 'System' : 'Standard'}</span></span>
        <span class="desktop">${Object.keys(t.schema || {}).length}</span>
        <span class="row-size">${fmtCount(t.rowCount)}
          <span aria-hidden="true"><i style=${{ width: (100 * t.rowCount) / largest + '%' }}/></span>
        </span>${icon('chevron-right')}
      </a>
      ${!archived && html`<${Favorite} name=${t.name} ...${{ favorites, toggle }}/>`}
      </div>`,
      )}
      ${!rows.length && empty(query ? 'No matching tables' : 'No tables available')}
    </section>`;
}
