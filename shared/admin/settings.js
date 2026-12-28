// Drafts are local to the current editor. Only send them on explicit save or test.
function useDraft(original) {
  const [data, set] = useState(original);
  function update(path, value) {
    const next = structuredClone(data);
    const keys = path.split('.');
    const last = keys.pop();
    const parent = keys.reduce((obj, k) => (obj[k] ??= {}), next);
    parent[last] = value;
    set(next);
  }
  function field(path, label, type = 'text', attrs = {}) {
    const value = path.split('.').reduce((obj, k) => obj?.[k], data);
    const change = (v) => update(path, type === 'number' ? Number(v) : v);
    if (type === 'toggle') return toggle(label, value, change);
    return html`<${Field} ...${{ value, label, change, type, ...attrs }}/>`;
  }
  return { data, field, update, dirty: pretty(original) !== pretty(data), reset: () => set(original) };
}

const backupSchedules = {
  '': 'Off',
  '0 0 * * *': 'Every day',
  '0 0 * * 0': 'Every Sunday',
  '0 0 1 * *': 'Every month',
  custom: 'Custom cron',
};

function Backups() {
  const settings = useData('/backups/settings');
  const list = useData('/backups');
  const [configure, show] = useState(false);
  const [pending, ask] = useState(null);
  const task = useTask();
  const busy = list.data?.busy || task.busy;
  useEffect(() => {
    if (list.data?.busy) {
      const t = setTimeout(list.reload, 3000);
      return () => clearTimeout(t);
    }
  }, [list.data]);
  const items = [...(list.data?.items || [])].sort((a, b) => new Date(b.modified) - new Date(a.modified));
  async function create(file) {
    if (file) await upload('/backups/upload', file);
    else await api('/backups', 'POST', {});
    notify(file ? 'Backup uploaded' : 'Backup created');
    list.reload();
  }
  async function download(key) {
    const response = await api('/backups/' + enc(key) + '/download');
    saveDownload(await response.blob(), key);
  }
  async function confirmAction() {
    const { key, restore } = pending;
    const path = '/backups/' + enc(key);
    if (restore) {
      await api(path + '/restore', 'POST', {});
      location.reload();
    } else {
      await api(path, 'DELETE');
      ask(null);
      list.reload();
      notify('Backup deleted');
    }
  }
  const opts = settings.data?.settings;
  return html`<${Heading} name="Backups">
      <label class="button">${icon('upload')}Upload<input type="file" hidden accept=".zip" disabled=${busy} onChange=${(
        e,
      ) => {
        const file = e.target.files[0];
        e.target.value = '';
        if (file) task.run(() => create(file));
      }}/></label>
      <button class="primary" disabled=${busy} onClick=${() => task.run(() => create())}>${icon('plus')}Create backup</button>
    <//>
    ${issue(task.error)}
    ${
      !opts
        ? waiting(settings)
        : html`<section class="card pad between wrap">
      <div class="flex">
        <span class="badge-icon desktop">${icon('hard-drive-download', 21)}</span>
        <div><h2>${opts.cron ? 'Automatic backups' : 'Manual backups'}</h2>
        <small>${opts.s3?.enabled ? 'S3 · ' + opts.s3.bucket : 'Local storage'} ${opts.cron ? ' · ' + (backupSchedules[opts.cron] || opts.cron) + ' · Keep ' + opts.cronMaxKeep : ''}</small></div>
      </div>
      <button disabled=${busy} onClick=${() => show(true)}>${icon('settings-2')}Schedule & storage</button>
    </section>`
    }
    <section class="card">
      <div class="section-head">
        <h2 class="flex">Backup history${items.length > 0 && html`<span class="tag">${fmtCount(items.length)}</span>`}</h2>
        ${busy ? 'Working…' : items.length > 0 && html`<small class="grow">${fmtBytes(items.reduce((sum, item) => sum + item.size, 0))} total</small>`}
        ${tool('refresh-cw', 'Refresh backups', list.reload, busy)}
      </div>
      ${
        !list.data
          ? waiting(list)
          : !items.length
            ? empty('No backups yet', 'hard-drive-download')
            : items.map(
                ({ key, size, modified }) => html`<div class="list-item wrap backup">
        <div class="grow"><strong>${key}</strong><small>${when(modified)} · ${fmtBytes(size)}</small></div>
        <div class="flex">
          ${tool('download', 'Download', () => task.run(() => download(key)), busy)}
          <button disabled=${busy} onClick=${() => ask({ key, restore: true })}>Restore</button>
          ${tool('trash-2', 'Delete', () => ask({ key }), busy)}
        </div></div>`,
              )
      }
    </section>
    ${
      configure &&
      html`<${BackupSettings} original=${opts} close=${() => show(false)} saved=${() => {
        show(false);
        settings.reload();
        list.reload();
      }}/>`
    }
    ${
      pending &&
      html`<${Confirm} name=${pending.restore ? 'Replace database?' : 'Delete backup?'} action=${pending.restore ? 'Replace database' : 'Delete'}
      close=${() => ask(null)} accept=${confirmAction}>
      <strong>${pending.key}</strong>
      ${pending.restore ? 'This replaces all current data and files with this backup. The panel will reload.' : 'This backup will be permanently deleted.'}
    <//>`
    }
  `;
}

function BackupSettings({ original, close, saved }) {
  const { data, field, dirty, update } = useDraft(original);
  const task = useTask();
  const [tested, mark] = useState(null);
  const presets = backupSchedules;
  const [custom, set] = useState(!Object.hasOwn(presets, data.cron));
  async function save() {
    await api('/backups/settings', 'PUT', { settings: data });
    saved();
    notify('Backup settings saved');
  }
  return html`<${Dialog} ...${{ close, dirty }} name="Schedule & storage" busy=${task.busy} actions=${html`
    ${issue(task.error)}
    <button class="primary" disabled=${!dirty || task.busy} onClick=${() => task.run(save)}>Save changes</button>`}>
    <fieldset class="stack" disabled=${task.busy}>
      <${Field} label="Schedule" options=${presets} value=${custom ? 'custom' : data.cron}
        change=${(v) => {
          set(v === 'custom');
          update('cron', v === 'custom' ? data.cron || '0 0 * * *' : v);
        }}/>
      ${custom && field('cron', 'Cron expression', 'text', { hint: 'Minute, hour, day of month, month, day of week' })}
      ${data.cron && field('cronMaxKeep', 'Backups to keep', 'number', { min: 1 })}
      ${field('s3.enabled', 'Use S3 storage', 'toggle')}
      ${
        data.s3?.enabled &&
        html`
        ${field('s3.endpoint', 'Endpoint')}${field('s3.bucket', 'Bucket')}${field('s3.region', 'Region')}
        ${field('s3.accessKey', 'Access key')}${field('s3.secret', 'Secret key', 'password', { autocomplete: 'new-password' })}
        ${field('s3.forcePathStyle', 'Force path-style URLs', 'toggle')}
        <button onClick=${() =>
          task.run(async () => {
            mark(null);
            await api('/backups/settings/test-s3', 'POST', { s3: data.s3 });
            mark(data);
          })}>Test connection</button>
        ${tested === data && 'Connection successful'}
      `
      }
    </fieldset>
  <//>`;
}

function Mail() {
  const result = useData('/mail/settings');
  return result.data
    ? html`<${MailForm} original=${result.data.settings} saved=${result.reload} key=${pretty(result.data.settings)}/>`
    : waiting(result);
}
function TemplateFields({ template, field, update }) {
  const subject = useRef();
  const body = useRef();
  const [target, select] = useState('body');
  const path = 'templates.' + template + '.';
  function insert(text) {
    const input = (target === 'subject' ? subject : body).current;
    input.setRangeText(text, input.selectionStart, input.selectionEnd, 'end');
    update(path + target, input.value);
    input.focus();
  }
  return html`
    ${field(path + 'subject', 'Subject', 'text', { inputRef: subject, onFocus: () => select('subject') })}
    <div class="variables flex wrap">
      <small>Insert into ${target}</small>
      ${['Email', 'Token', 'URL', 'AppName', 'AppURL'].map((name) => {
        const variable = '{{.' + name + '}}';
        return html`<button type="button" onClick=${() => insert(variable)}>${variable}</button>`;
      })}
    </div>
    ${field(path + 'body', 'HTML body', 'textarea', { inputRef: body, onFocus: () => select('body'), rows: 12 })}
  `;
}

function MailForm({ original, saved }) {
  const { data, field, dirty, reset, update } = useDraft(original);
  const [tab, choose] = useState('sender');
  const [template, pick] = useState('verification');
  const [recipient, to] = useState(original.senderAddress || '');
  const [test, mode] = useState('');
  const task = useTask();
  useDirty(dirty);
  const templates = {
    'provider-signup': 'Provider signup',
    verification: 'Verification',
    'email-change': 'Email change',
    'password-reset': 'Password reset',
  };
  async function save() {
    await api('/mail/settings', 'PUT', { settings: data });
    saved();
    notify('Mail settings saved');
  }
  async function send() {
    await api('/mail/settings/test', 'POST', { settings: data, email: recipient, template: test });
    notify('Test email sent');
  }
  return html`<${Heading} name="Mail">
    ${dirty && html`<button onClick=${reset} disabled=${task.busy}>Reset</button>`}
    <button class="primary" disabled=${task.busy || !dirty} onClick=${() => task.run(save)}>Save changes</button>
  <//>
  <div class="flex"><${Tabs} options=${{ sender: 'Sender', smtp: 'SMTP', templates: 'Templates', test: 'Test email' }} value=${tab} change=${choose}/></div>
  ${issue(task.error)}
  <fieldset class="card pad stack" disabled=${task.busy}>
    ${
      tab === 'sender'
        ? html`<h2>Sender identity</h2>
      <div class="envelope flex">
        <span class="badge-icon">${icon('mail', 21)}</span>
        <div class="grow"><strong>${data.senderName || 'From name'}</strong>
          <small>${data.senderAddress || 'From address'}</small></div>
      </div>
      <div class="columns">
      ${field('senderName', 'From name')}${field('senderAddress', 'From address', 'email')}
      ${field('appName', 'App name')}${field('appURL', 'App URL', 'url')}
    </div>`
        : tab === 'smtp'
          ? html`<h2>Delivery</h2>
      ${field('useSMTP', 'Use SMTP', 'toggle')}
      ${
        data.useSMTP &&
        html`<div class="columns">
        ${field('smtp.host', 'Host')}${field('smtp.port', 'Port', 'number')}
        ${field('smtp.username', 'Username')}${field('smtp.password', 'Password', 'password', { autocomplete: 'new-password' })}
        ${field('smtp.tls', 'Encryption', 'text', { options: { auto: 'Automatic', starttls: 'Require STARTTLS', ssl: 'SSL / TLS', none: 'None' } })}
        ${field('smtp.authMethod', 'Authentication', 'text', { options: optionsFor(['plain', 'login', 'cram-md5', 'none']) })}
        ${field('smtp.localName', 'EHLO / HELO domain')}
      </div>`
      }
    `
          : tab === 'templates'
            ? html`
      <${Field} label="Template" options=${templates} value=${template} change=${pick}/>
      <${TemplateFields} key=${template} ...${{ template, field, update }}/>
    `
            : html`<h2>Test the current settings, including unsaved edits</h2>
      <div class="columns"><${Field} label="Recipient" type="email" value=${recipient} change=${to}/>
      <${Field} label="Message" value=${test} options=${{ '': 'Generic test', ...templates }} change=${mode}/></div>
      <div><button disabled=${!recipient || task.busy} onClick=${() => task.run(send)}>${icon('send')}Send test email</button></div>
    `
    }
  </fieldset>`;
}
