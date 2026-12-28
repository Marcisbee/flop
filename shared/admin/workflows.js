const runColors = {
  awaiting_approval: 'review',
  pending: 'purple',
  running: 'purple',
  error: 'negative',
  completed: 'positive',
};

function Workflows({ tables, start }) {
  const [tab, choose] = useState(start === 'moderation' ? 'templates' : 'runs');
  const [page, go] = useState(1);
  const [status, filter] = useState('');
  const [editor, edit] = useState(null);
  const [manual, run] = useState(null);
  const [input, write] = useState('{}');
  const [review, inspect] = useState(null);
  const [pending, ask] = useState(null);
  const task = useTask();
  const config = useData('/workflows/config');
  const history = useData(
    tab === 'runs' ? '/workflows/runs?page=' + page + '&status=' + enc(status) : null,
    15000,
  );
  if (!config.data) return waiting(config);
  const { workflows = [], templates = [], apiKeyConfigured } = config.data;
  const outcome = review && workflowActionOutcome(review, workflows);
  function refresh() {
    config.reload();
    history.reload();
  }
  async function resolve() {
    if (pending.workflow) await api('/workflows/' + enc(pending.workflow.id), 'DELETE');
    else await api('/workflows/runs/' + enc(review.id) + '/resolve', 'POST', { action: pending.action });
    ask(null);
    inspect(null);
    refresh();
    notify(pending.workflow ? 'Workflow deleted' : 'Decision submitted');
  }
  async function execute() {
    await api('/workflows/' + enc(manual.id) + '/run', 'POST', { input: JSON.parse(input) });
    run(null);
    filter('');
    go(1);
    choose('runs');
    refresh();
    notify('Run submitted');
  }
  return html`<${Heading} name="Workflows">
      ${tool('refresh-cw', 'Refresh workflows', refresh)}
      <button class="primary" onClick=${() => edit(emptyWorkflow)}>${icon('plus')}New workflow</button>
    <//>
    ${!apiKeyConfigured && html`<div class="notice">Set <code>OPENROUTER_API_KEY</code> to run AI workflows. Held content stays hidden until a successful retry or approval.</div>`}
    <div class="between wrap">
      <${Tabs} options=${{ runs: 'Runs & approvals', flows: 'Workflows', templates: 'Templates' }} value=${tab} change=${choose}/>
      ${
        tab === 'runs' &&
        html`<select aria-label="Run status" value=${status} onChange=${(e) => {
          filter(e.target.value);
          go(1);
        }}>
        <option value="">All statuses</option>
        ${['awaiting_approval', 'pending', 'running', 'error', 'completed', 'cancelled'].map((k) => html`<option value=${k}>${title(k)}</option>`)}
      </select>`
      }
    </div>
    ${
      tab === 'runs'
        ? html`<section class="card">
      ${
        !history.data
          ? waiting(history)
          : html`
        ${
          !history.data.runs?.length &&
          empty(
            status ? 'No matching runs' : 'No workflow runs yet',
            'workflow',
            status
              ? html`<button onClick=${() => {
                  filter('');
                  go(1);
                }}>Clear status filter</button>`
              : html`<button onClick=${() => choose(workflows.length ? 'flows' : 'templates')}>${workflows.length ? 'View workflows' : 'Explore templates'}${icon('arrow-right')}</button>`,
          )
        }
        ${history.data.runs?.map(
          (r) => html`<button class="list-item" onClick=${() => inspect(r)}>
          <div class="grow">${r.workflowName}<small>${r.trigger} · ${when(r.createdAtUnixMilli)}</small></div>
          <span class=${'tag ' + (runColors[r.status] || '')}>${title(r.status)}</span>${icon('chevron-right')}
        </button>`,
        )}
        <${Pager} data=${history.data} page=${page} change=${go}/>
      `
      }</section>`
        : html`<div class="columns">
      ${
        !(tab === 'flows' ? workflows : templates)?.length &&
        empty(
          tab === 'flows' ? 'No workflows yet' : 'No templates available',
          'workflow',
          tab === 'flows' &&
            html`<button onClick=${() => choose('templates')}>Explore templates${icon('arrow-right')}</button>`,
        )
      }
      ${(tab === 'flows' ? workflows : templates)?.map((item) => {
        const w = item.workflow || item;
        return html`<section class="card pad stack">
          <div class="between"><h2>${item.name}</h2>
            ${!item.workflow && html`<span class=${'tag ' + (w.enabled ? 'positive' : '')}>${w.enabled ? 'Enabled' : 'Disabled'}</span>`}</div>
          ${item.description}
          <div class="flex wrap"><span class="tag purple">${title(w.trigger.type)} ${w.trigger.table}</span>
            ${w.actions?.map((a) => html`<span class="tag">${title(a.type)} ${a.requireApproval ? '· approval' : ''}</span>`)}</div>
          <div class="flex wrap">
            <button onClick=${() => edit(item.workflow ? { ...w, id: '' } : w)}>${item.workflow ? 'Use template' : 'Edit workflow'}</button>
            ${
              !item.workflow &&
              html`
              ${
                w.trigger.type === 'manual' &&
                html`<button onClick=${() => {
                  run(w);
                  write('{}');
                }}>${icon('play')}Run</button>`
              }
              ${tool('trash-2', 'Delete workflow', () => ask({ workflow: w }))}`
            }
          </div></section>`;
      })}
    </div>`
    }
    ${
      editor &&
      html`<${WorkflowEditor} initial=${editor} tables=${tables} close=${() => edit(null)}
      saved=${() => {
        edit(null);
        choose('flows');
        config.reload();
      }}/>`
    }
    ${
      manual &&
      html`<${Dialog} name=${'Run ' + manual.name} close=${() => run(null)} busy=${task.busy}
      actions=${html`<button class="primary" disabled=${task.busy} onClick=${() => task.run(execute)}>Run workflow</button>`}>
      <${Field} label="Input (JSON)" type="textarea" value=${input} change=${write}/>${issue(task.error)}
    <//>`
    }
    ${
      review &&
      html`<${Dialog} name=${review.workflowName} close=${() => inspect(null)} actions=${html`
      ${
        review.status === 'awaiting_approval' &&
        html`
        <button onClick=${() => ask({ action: 'reject' })}>Decline</button>
        <button class="primary" onClick=${() => ask({ action: 'approve' })}>Apply action</button>`
      }
      ${review.status === 'error' && html`<button onClick=${() => ask({ action: 'retry' })}>Retry</button>`}`}>
      <div class="notice"><strong>${outcome.state}</strong><p>${outcome.effect}</p></div>
      <small>Attempt ${review.attempt} of ${(review.maxRetries || 0) + 1} · ${review.model}</small>
      ${review.reasoning}<h3>Source content</h3><pre>${formatWorkflowRunContent(review)}</pre>
      <details><summary>Full run</summary><pre>${pretty(review)}</pre></details>
    <//>`
    }
    ${
      pending &&
      html`<${Confirm} name=${pending.workflow ? 'Delete workflow?' : title(pending.action) + ' this run?'}
      action=${pending.workflow ? 'Delete' : title(pending.action)} close=${() => ask(null)} accept=${resolve}>
      ${
        pending.workflow
          ? pending.workflow.name + ' will be deleted. Audit runs are retained.'
          : pending.action === 'approve'
            ? outcome.effect
            : pending.action === 'retry'
              ? 'Run the workflow again.'
              : 'No action will be applied.'
      }
    <//>`
    }
  `;
}

function WorkflowEditor({ initial, tables, close, saved }) {
  const [tab, choose] = useState('trigger');
  const task = useTask();
  const json = {
    conditions: 'Conditions',
    lookups: 'Lookups',
    schema: 'Result JSON Schema',
    actions: 'Actions',
  };
  const original = useMemo(
    () => ({
      ...initial,
      raw: {
        conditions: pretty(initial.conditions || []),
        lookups: pretty(initial.lookups || []),
        schema: pretty(initial.ai?.resultSchema || {}),
        actions: pretty(initial.actions || []),
      },
    }),
    [],
  );
  const { data, dirty, field } = useDraft(original);
  const trigger = data.trigger?.type;
  async function save() {
    const { raw, ...payload } = data;
    payload.ai = { ...data.ai };
    for (const [k, v] of Object.entries(raw)) {
      try {
        if (k === 'schema') payload.ai.resultSchema = JSON.parse(v);
        else payload[k] = JSON.parse(v);
      } catch {
        throw Error(json[k] + ' needs valid JSON.');
      }
    }
    await api(
      initial.id ? '/workflows/' + enc(initial.id) : '/workflows',
      initial.id ? 'PUT' : 'POST',
      payload,
    );
    saved();
    notify('Workflow saved');
  }
  return html`<${Dialog} name=${initial.id ? 'Edit workflow' : 'New workflow'} ...${{ close, dirty }} busy=${task.busy}
    actions=${html`${issue(task.error)}<button class="primary" disabled=${task.busy} onClick=${() => task.run(save)}>Save workflow</button>`}>
    <${Tabs} value=${tab} change=${choose} options=${{ trigger: 'Trigger', ai: 'Model', rules: 'Rules & actions' }}/>
    <fieldset class="stack" disabled=${task.busy}>
      ${
        tab === 'trigger'
          ? html`
        ${field('name', 'Name')}${field('category', 'Category')}${field('enabled', 'Enabled', 'toggle')}
        ${field('trigger.type', 'Trigger', 'text', { options: optionsFor(['row_insert', 'row_update', 'report', 'discord', 'manual']) })}
        ${['row_insert', 'row_update', 'report'].includes(trigger) && field('trigger.table', 'Table', 'text', { options: { '': 'Choose table', ...Object.fromEntries(tables.filter((t) => !t.name.startsWith('_')).map((t) => [t.name, t.name])) } })}
        ${['discord', 'report'].includes(trigger) && field('trigger.event', 'Event name')}
        ${field('holdUntilComplete', 'Hold row visibility until complete', 'toggle')}
        ${field('subjectPath', 'Subject path', 'text', { placeholder: 'input.row.userId' })}
        ${field('newUserClearedLimit', 'Completed runs per subject before stopping', 'number', { min: 0 })}
        ${field('maxRetries', 'Automatic retries', 'number', { min: 0, max: 10 })}
      `
          : tab === 'ai'
            ? html`
        ${field('ai.model', 'Model', 'text', { placeholder: 'provider/model-name' })}${field('ai.provider', 'Provider slug')}
        ${field('ai.dataCollection', 'Data collection', 'text', { options: { deny: 'Deny · private providers only', allow: 'Allow storage or training' } })}
        ${field('ai.prompt', 'Prompt', 'textarea')}${field('raw.schema', json.schema, 'textarea')}
      `
            : html`
        <div class="notice">Paths can reference input, lookups and result. Set requireApproval for actions that need review.</div>
        ${['conditions', 'lookups', 'actions'].map((k) => field('raw.' + k, json[k] + ' (JSON)', 'textarea'))}
      `
      }
    </fieldset>
  <//>`;
}
