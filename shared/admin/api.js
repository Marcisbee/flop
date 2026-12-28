let TOKEN = localStorage.getItem('flop_admin_token');
if (!TOKEN) window.location.href = '/_/login';

let _refreshing = null;
async function refreshToken() {
  if (_refreshing) return _refreshing;
  const rt = localStorage.getItem('flop_admin_refresh');
  if (!rt) {
    logout();
    throw new Error('No refresh token');
  }
  _refreshing = fetch('/_/api/refresh', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ refreshToken: rt }),
  })
    .then(async (r) => {
      if (!r.ok) {
        logout();
        throw new Error('Refresh failed');
      }
      const data = await r.json();
      if (data.refreshToken) localStorage.setItem('flop_admin_refresh', data.refreshToken);
      TOKEN = data.token;
      localStorage.setItem('flop_admin_token', data.token);
      return data.token;
    })
    .finally(() => {
      _refreshing = null;
    });
  return _refreshing;
}

async function streamAdminEvents(signal, onEvent) {
  const sent = TOKEN;
  const doFetch = () =>
    fetch('/_/api/events', {
      headers: { 'Authorization': 'Bearer ' + TOKEN, Accept: 'text/event-stream' },
      signal,
    });
  let response = await doFetch();
  if (response.status === 401) {
    if (sent === TOKEN) await refreshToken();
    if (signal.aborted) return;
    response = await doFetch();
  }
  if (response.status === 401 || response.status === 403) {
    logout();
    throw new Error('Unauthorized');
  }
  if (!response.ok) throw new Error('HTTP ' + response.status);
  if (!response.body) throw new Error('Streaming response unavailable');

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  while (!signal.aborted) {
    const { value, done } = await reader.read();
    buffer += decoder.decode(value || new Uint8Array(), { stream: !done });

    let boundary;
    while ((boundary = /\r?\n\r?\n/.exec(buffer))) {
      const block = buffer.slice(0, boundary.index);
      buffer = buffer.slice(boundary.index + boundary[0].length);
      let eventType = 'message';
      const data = [];
      for (const line of block.split(/\r?\n/)) {
        if (!line || line.startsWith(':')) continue;
        const colon = line.indexOf(':');
        const field = colon === -1 ? line : line.slice(0, colon);
        let fieldValue = colon === -1 ? '' : line.slice(colon + 1);
        if (fieldValue.startsWith(' ')) fieldValue = fieldValue.slice(1);
        if (field === 'event') eventType = fieldValue;
        else if (field === 'data') data.push(fieldValue);
      }
      if (data.length > 0) onEvent(eventType, data.join('\n'));
    }
    if (done) return;
  }
}

function logout() {
  localStorage.removeItem('flop_admin_token');
  localStorage.removeItem('flop_admin_refresh');
  window.location.href = '/_/login';
}

// All requests, including downloads, follow the same refresh and error path.
async function api(path, method = 'GET', payload, signal) {
  const form = payload instanceof FormData;
  const send = () =>
    fetch('/_/api' + path, {
      signal,
      method,
      headers: {
        Authorization: 'Bearer ' + TOKEN,
        ...(!form && payload !== undefined && { 'Content-Type': 'application/json' }),
      },
      body: form ? payload : JSON.stringify(payload),
    });
  const sent = TOKEN;
  let response = await send();
  if (response.status === 401) {
    if (sent === TOKEN) await refreshToken();
    response = await send();
  }
  if (response.status === 401) logout();
  if (!response.ok) {
    const data = await response.json().catch(() => ({}));
    throw new Error(data.error || data.message || 'Request failed (' + response.status + ')');
  }
  if (path.startsWith('/media/file?')) return response;
  if (path === '/tables') {
    const data = await response.json();
    data.features = (response.headers.get('X-Flop-Admin') || '').split(',');
    return data;
  }
  if (response.headers.get('Content-Type')?.includes('json')) return response.json();
  return response;
}

function upload(path, file) {
  const form = new FormData();
  form.set('file', file);
  return api(path, 'POST', form);
}

// Keep results during a refresh, never across queries. Cancel superseded reads.
function useData(path, interval = 0) {
  const [result, set] = useState({});
  const [version, bump] = useState(0);
  const reload = useCallback(() => bump((n) => n + 1), []);
  useEffect(() => {
    if (!path) return;
    const controller = new AbortController();
    const { signal } = controller;
    let timer;
    async function read() {
      try {
        const data = await api(path, 'GET', undefined, signal);
        if (!signal.aborted) set({ path, data });
      } catch (error) {
        if (!signal.aborted)
          set((prev) => ({
            path,
            error: error.message,
            // A failed background catalog refresh must not unmount an open draft.
            data: path === '/tables' || path === '/archive/tables' ? prev.data : undefined,
          }));
      }
      if (!signal.aborted && interval) timer = setTimeout(read, interval);
    }
    read();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [path, version, interval]);
  return { reload, ...(result.path === path && result) };
}

function useTask() {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  async function run(fn) {
    if (busy) return;
    setBusy(true);
    setError('');
    try {
      await fn();
    } catch (e) {
      setError(e.message);
    } finally {
      setBusy(false);
    }
  }
  return { busy, error, run };
}

// Coalesce bursts. Only the open table needs its rows reloaded.
function useLive(enabled, change) {
  const [status, set] = useState('Connecting');
  useEffect(() => {
    if (!enabled) return;
    const controller = new AbortController();
    const dirty = new Set();
    let retry,
      batch,
      resumed = false,
      countsChanged = false;
    async function connect() {
      try {
        await streamAdminEvents(controller.signal, (type, text) => {
          if (type === 'snapshot') {
            set('Live');
            if (resumed) change(null);
            resumed = true;
          }
          if (type !== 'change') return;
          const event = JSON.parse(text);
          dirty.add(event.table);
          if (event.op !== 'update') countsChanged = true;
          if (!batch)
            batch = setTimeout(() => {
              batch = null;
              change(new Set(dirty), countsChanged);
              countsChanged = false;
              dirty.clear();
            }, 1200);
        });
      } catch {}
      if (!controller.signal.aborted) {
        set('Reconnecting');
        retry = setTimeout(connect, 4000);
      }
    }
    connect();
    return () => {
      controller.abort();
      clearTimeout(retry);
      clearTimeout(batch);
    };
  }, [enabled, change]);
  return enabled ? status : '';
}
