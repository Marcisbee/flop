function fmtCount(n) {
  return (Number(n) || 0).toLocaleString();
}

function counted(n, noun) {
  return fmtCount(n) + ' ' + noun + (n === 1 ? '' : 's');
}

function fmtMs(n) {
  const v = Number(n) || 0;
  if (v >= 1000) return (v / 1000).toFixed(2) + 's';
  return v.toFixed(2) + 'ms';
}

function fmtPct(n) {
  return (Number(n) || 0).toFixed(2) + '%';
}

function fmtBytes(n) {
  const v = Number(n) || 0;
  if (v < 1024) return v.toFixed(0) + ' B';
  const units = ['KB', 'MB', 'GB', 'TB'];
  let x = v / 1024;
  let i = 0;
  while (x >= 1024 && i < units.length - 1) {
    x /= 1024;
    i++;
  }
  return x.toFixed(2) + ' ' + units[i];
}

function parseDetailsObject(raw) {
  if (!raw) return null;
  if (typeof raw === 'object') return raw;
  if (typeof raw !== 'string') return null;
  try {
    return JSON.parse(raw);
  } catch {
    return null;
  }
}

function extractTraceEvents(detailsObj) {
  if (!detailsObj || typeof detailsObj !== 'object') return [];
  if (Array.isArray(detailsObj.trace)) return detailsObj.trace;
  if (Array.isArray(detailsObj.spans)) return detailsObj.spans;
  return [];
}

function fileDisplayName(file) {
  if (!file || typeof file !== 'object') return '';
  if (typeof file.name === 'string' && file.name) return file.name;
  if (typeof file.path === 'string' && file.path) {
    const parts = file.path.split('/');
    return parts[parts.length - 1] || file.path;
  }
  if (typeof file.url === 'string' && file.url) {
    const clean = file.url.split('?')[0];
    const parts = clean.split('/');
    return parts[parts.length - 1] || clean;
  }
  return '';
}

function normalizeFileItems(value) {
  return Array.isArray(value) ? value.filter((file) => file && typeof file === 'object') : [];
}

function isImageFile(file) {
  return !!(file && typeof file.mime === 'string' && file.mime.startsWith('image/'));
}

function toNum(v, fallback = 0) {
  const n = Number(v);
  return Number.isFinite(n) ? n : fallback;
}

function buildTraceTimeline(events) {
  const rows = (Array.isArray(events) ? events : []).map((e, i) => {
    const ms = toNum(e && (e.ms != null ? e.ms : e.durationMs), 0);
    const s = toNum(e && e.started, NaN);
    const f = toNum(e && e.finished, NaN);
    return {
      i,
      raw: e || {},
      ms: Math.max(0, ms),
      hasRange: Number.isFinite(s) && Number.isFinite(f) && f >= s,
      start: s,
      finish: f,
    };
  });
  if (rows.length === 0) return { rows: [], totalMs: 0 };

  let cursor = 0;
  for (const r of rows) {
    if (r.hasRange) {
      r.relStart = r.start;
      r.relEnd = r.finish;
    } else {
      r.relStart = cursor;
      r.relEnd = cursor + r.ms;
      cursor = r.relEnd;
    }
  }

  const minStart = Math.min(...rows.map((r) => toNum(r.relStart, 0)));
  const maxEnd = Math.max(...rows.map((r) => toNum(r.relEnd, 0)));
  const totalMs = Math.max(1, maxEnd - minStart);

  for (const r of rows) {
    const startMs = Math.max(0, toNum(r.relStart, 0) - minStart);
    const endMs = Math.max(startMs, toNum(r.relEnd, startMs));
    const dur = Math.max(1, endMs - startMs);
    r.offsetPct = (startMs / totalMs) * 100;
    r.widthPct = (dur / totalMs) * 100;
  }

  return { rows, totalMs };
}
