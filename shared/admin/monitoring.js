function Range({ value, change }) {
  const ranges = { '1h': 'Last hour', '6h': 'Last 6 hours', '24h': 'Last 24 hours', '7d': 'Last 7 days' };
  return html`<label class="range">${icon('calendar', 16)}${ranges[value]}${icon('chevron-down', 15)}
    <select aria-label="Time range" value=${value} onChange=${(e) => change(e.target.value)}>
      ${Object.entries(ranges).map(([v, label]) => html`<option value=${v}>${label}</option>`)}
    </select></label>`;
}

// Group minute buckets by timestamp and weight latency by request count.
function seriesBuckets(points, range) {
  const minutes = { '1h': 1, '6h': 5, '24h': 30, '7d': 180 }[range];
  const result = [];
  for (const point of points) {
    const ts = Math.floor(point.ts / (60000 * minutes)) * 60000 * minutes;
    if (ts !== result.at(-1)?.ts) result.push({ ts, count: 0, errors: 0, ms: 0 });
    const b = result.at(-1);
    b.count += point.count;
    b.errors += point.errorCount;
    b.ms += point.avgMs * point.count;
  }
  return result.map((b) => ({ ...b, avg: b.ms / (b.count || 1) }));
}

function Plot({ points, range, metric }) {
  const [index, focus] = useState(null);
  const buckets = useMemo(() => seriesBuckets(points, range), [points, range]);
  if (!buckets.length) return empty('No requests in this period');
  const top = Math.max(...buckets.map((b) => b[metric]), metric === 'avg' ? 0.01 : 4);
  const step = 10 ** Math.floor(Math.log10(top / 4));
  const max = Math.ceil(top / 4 / step) * step * 4;
  const x = (i) => (100 * i) / Math.max(1, buckets.length - 1);
  const y = (b) => 100 - (100 * b[metric]) / max;
  let path = 'M0 ' + y(buckets[0]);
  buckets.slice(1).forEach((b, i) => {
    const mid = (x(i) + x(i + 1)) / 2;
    path += ' C' + [mid, y(buckets[i]), mid, y(b), x(i + 1), y(b)].join(' ');
  });
  const last = buckets.length - 1;
  const current = Math.min(index ?? last, last);
  const point = buckets[current];
  const volume = counted(point.count, 'request') + ' · ' + fmtMs(point.avg);
  const errors = counted(point.errors, 'error');
  function navigate(e) {
    const next = {
      ArrowLeft: current - 1,
      ArrowDown: current - 1,
      ArrowRight: current + 1,
      ArrowUp: current + 1,
      Home: 0,
      End: last,
    }[e.key];
    if (typeof next === 'number') {
      e.preventDefault();
      focus(Math.max(0, Math.min(last, next)));
    }
    if (e.key === 'Escape') focus(null);
  }
  const stamp = (ts) =>
    new Date(ts).toLocaleString(
      'en-GB',
      range === '7d' ? { day: 'numeric', month: 'short' } : { hour: '2-digit', minute: '2-digit' },
    );
  function hover(e) {
    const rect = e.currentTarget.getBoundingClientRect();
    focus(Math.max(0, Math.min(last, Math.round((last * (e.clientX - rect.left)) / rect.width))));
  }
  return html`<div class="plot" tabindex="0" role="slider" aria-label="Request activity by time"
    aria-valuemin="0" aria-valuemax=${last} aria-valuenow=${current}
    aria-valuetext=${when(point.ts) + ', ' + volume + ', ' + errors}
    onFocus=${() => {
      if (index == null) focus(last);
    }} onBlur=${() => focus(null)} onKeyDown=${navigate}
    onPointerMove=${hover} onPointerDown=${hover} onPointerLeave=${(e) => {
      if (e.pointerType === 'mouse') focus(null);
    }}>
    ${[0, 1, 2, 3, 4].map((n) => html`<div class="tick" style=${{ top: 25 * n + '%' }}><span>${(max * (1 - n / 4)).toLocaleString('en', { notation: 'compact', maximumSignificantDigits: 3 })}</span></div>`)}
    <svg viewBox="0 0 100 100" preserveAspectRatio="none" role="img" aria-label=${metric === 'avg' ? 'Average latency in milliseconds' : 'Requests per interval'}>
      <defs><linearGradient id="wash" x1="0" y1="0" x2="0" y2="1">
        <stop stop-color="var(--accent)" stop-opacity=".27"/><stop offset="1" stop-color="var(--accent)" stop-opacity=".015"/>
      </linearGradient></defs>
      <path d=${path + ' L100 100 H0 Z'} fill="url(#wash)"/>
      <path d=${path} stroke="var(--accent)" fill="none" stroke-width="2.6" vector-effect="non-scaling-stroke"/>
    </svg>
    <div class="axis between">${[0, 1, 2, 3, 4, 5, 6].map((i) => html`<span>${stamp(buckets[Math.round((i * (buckets.length - 1)) / 6)].ts)}</span>`)}</div>
    ${
      index != null &&
      html`<div class="marker" style=${{ left: x(current) + '%' }}>
      <i style=${{ top: y(point) + '%' }}/><div style=${x(current) > 50 ? { right: '8px' } : { left: '8px' }}>
        ${when(point.ts)}<br/>${volume}<br/>${errors}
      </div></div>`
    }
  </div>`;
}

function Activity({ result, range, initial = 'count' }) {
  const [metric, pick] = useState(initial);
  const data = result.data?.data;
  const summary = data?.summary;
  return html`<section class="card pad activity">
    <div class="between wrap"><h2>Request activity</h2>
      <${Tabs} options=${{ count: 'Volume', avg: 'Latency' }} value=${metric} change=${pick}/>
    </div>
    ${
      !summary
        ? waiting(result)
        : html`
      <div class="metrics">
        <div>Total requests<strong>${fmtCount(summary.count)}</strong></div>
        <div>Avg. latency<strong>${fmtMs(summary.avgMs)}</strong></div>
        <div>Error rate<strong>${fmtPct(summary.errorRate)}</strong></div>
      </div>
      ${summary.count ? html`<${Plot} points=${data.points} range=${range} metric=${metric}/>` : empty('No requests in this period')}
    `
    }
  </section>`;
}

function Analytics({ performance }) {
  const [range, setRange] = useState('24h');
  const [type, setType] = useState('');
  const [route, setRoute] = useState('');
  const [query, search] = useState('');
  const [applied, apply] = useState('');
  const [page, go] = useState(1);
  const [log, inspect] = useState(null);
  const [slow, threshold] = useState(250);
  const config = useData('/analytics/config');
  const params = new URLSearchParams({ routeType: type, window: range });
  const all = useData('/analytics/timeseries?' + params, 15000);
  const filtered = useData(
    route ? '/analytics/timeseries?' + params + '&routeName=' + enc(route) : null,
    15000,
  );
  const result = route ? filtered : all;
  const logParams = new URLSearchParams({ routeType: type, page, limit: 50 });
  if (applied) logParams.set(/[=<>~]/.test(applied) ? 'filter' : 'search', applied);
  const logs = useData('/analytics/logs?' + logParams, 15000);
  const series = result.data?.data;
  const timeline = buildTraceTimeline(extractTraceEvents(parseDetailsObject(log?.details)));
  return html`
    <${Heading} name=${performance ? 'Performance' : 'Requests'}>
      <select aria-label="Route type" value=${type} onChange=${(e) => {
        setType(e.target.value);
        setRoute('');
        go(1);
      }}>
        <option value="">All types</option>${config.data?.routeTypes?.map((t) => html`<option value=${t}>${title(t)}</option>`)}
      </select>
      <${Range} value=${range} change=${setRange}/>
    <//>
    <select aria-label="Chart route" value=${route} onChange=${(e) => setRoute(e.target.value)}>
      <option value="">All routes</option>${[...new Set([route, ...(all.data?.data?.routes || []).map((r) => r.routeName)])].filter(Boolean).map((r) => html`<option>${r}</option>`)}
    </select>
    <${Activity} ...${{ result, range }} initial=${performance ? 'avg' : 'count'}/>
    ${series && html`<div class="flex wrap">${['P95 latency · ' + fmtMs(series.summary.p95Ms), 'Errors · ' + series.summary.errorCount, 'Dropped events · ' + series.droppedEvents, 'Routes · ' + (series.routes?.length || 0)].map((s) => html`<span class="tag">${s}</span>`)}</div>`}
    <section class="card">
      <div class="section-head"><h2>Request logs</h2>
        ${performance && html`<label class="flex">Slow at<input style="width:95px" type="number" min="0" value=${slow} onInput=${(e) => threshold(+e.target.value)}/>ms</label>`}
        <${Search} hint="Search or durationMs>=20" value=${query} change=${search} submit=${() => {
          apply(query);
          go(1);
        }}/>
      </div>
      <div class="notice">All retained logs for this type · ${config.data?.retentionHours}h retention
        ${performance && logs.data && ' · ' + (logs.data.rows || []).filter((r) => r.durationMs >= slow).length + ' slow on this page'}</div>
      ${
        !logs.data
          ? waiting(logs)
          : html`
        ${(logs.data.rows || []).map(
          (r) => html`<button class="list-item" onClick=${() => inspect(r)}>
          <div class="grow cut">${r.routeType}/${r.routeName}<small>${when(r.ts)}</small></div>
          <span class=${'tag ' + (r.status === 'error' ? 'negative' : r.status === 'success' ? 'positive' : '')}>${r.status}</span>
          <span class=${performance && r.durationMs >= slow ? 'error' : ''}>${fmtMs(r.durationMs)}</span>${icon('chevron-right')}
        </button>`,
        )}
        ${!logs.data.rows?.length && empty('No matching requests')}
        <${Pager} data=${logs.data} page=${page} change=${go}/>
      `
      }
    </section>
    ${
      log &&
      html`<${Dialog} name="Request details" close=${() => inspect(null)}>
      <strong>${log.routeName} · ${fmtMs(log.durationMs)}</strong>${issue(log.errorMessage)}
      ${timeline.rows.map(
        (r) => html`<div>
        <div class="between">${r.raw.op || r.raw.name || r.raw.stage || 'Operation'}<small>${fmtMs(r.ms)}</small></div>
        <div class="track"><div style=${{ marginLeft: r.offsetPct + '%', width: r.widthPct + '%' }}/></div></div>`,
      )}
      <pre>${pretty({ ...log, details: parseDetailsObject(log.details) || log.details })}</pre>
    <//>`
    }
  `;
}

function Indexes() {
  const [query, search] = useState('');
  const indexes = useData('/analytics/indexes', 15000);
  const runtime = useData('/analytics/runtime', 15000);
  if (!indexes.data) return waiting(indexes);
  const report = indexes.data.data;
  const mem = runtime.data?.data;
  const tables = (report.tables || []).filter((t) =>
    [
      t.table,
      t.primaryKeyField,
      ...(t.secondaryIndexes || []).flatMap((i) => [i.name, i.type, ...(i.fields || [])]),
    ]
      .join(' ')
      .toLowerCase()
      .includes(query.toLowerCase()),
  );
  return html`<${Heading} name="Indexes"><${Search} value=${query} change=${search} hint="Filter tables or indexes"/><//>
    <div class="card pad stack">
      <h2>${report.tableCount} tables · ${report.primaryIndexCount} primary · ${report.secondaryIndexCount} secondary</h2>
      <div>Estimated payload ${fmtBytes(report.estimatedPayloadBytes)} · ${when(report.generatedAtUnixMilli)}</div>
      ${mem && html`<div>Heap in use ${fmtBytes(mem.heapInuse)} · Idle ${fmtBytes(mem.heapIdle)} · Go system ${fmtBytes(mem.sys)}</div>`}
      <small>${fmtCount(tables.reduce((n, t) => n + (t.secondaryIndexes || []).reduce((a, b) => a + b.entryCount, 0), 0))} secondary entries in matching tables</small>
    </div>
    ${!tables.length && empty('No matching indexes')}
    ${tables.map(
      (t) => html`<section class="card">
      <div class="section-head"><h2>${t.table}</h2>${counted(t.rows, 'row')}</div>
      ${[
        {
          name: t.primaryKeyField,
          type: 'primary',
          keyCount: t.primaryKeys,
          entryCount: t.primaryKeys,
          estimatedPayloadBytes: t.primaryEstimatedBytes,
        },
        ...(t.secondaryIndexes || []),
      ].map(
        (i, n) => html`
        <div class="list-item">
          <div class="grow">${i.name} · ${i.type} ${i.unique ? '(unique)' : ''} ${(i.fields || []).join(', ')}
            <small>${fmtCount(i.entryCount)} entries · ${fmtCount(i.keyCount)} keys · ${fmtBytes(i.estimatedPayloadBytes)}</small></div>
          <span class="tag">${n && !t.secondaryReady ? 'Building' : 'Ready'}</span>
        </div>`,
      )}
    </section>`,
    )}
  `;
}
