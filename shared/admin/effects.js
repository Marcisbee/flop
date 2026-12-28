const emptyWorkflow = {
  id: '',
  name: '',
  category: '',
  enabled: true,
  trigger: { type: 'row_insert', table: '', events: [] },
  conditions: [],
  lookups: [],
  ai: { model: '', provider: '', dataCollection: 'deny', prompt: '', resultSchema: {} },
  actions: [{ type: 'queue_review', requireApproval: true }],
  holdUntilComplete: false,
  subjectPath: '',
  newUserClearedLimit: 0,
  maxRetries: 2,
};

function workflowRunContent(run) {
  const input = run?.input;
  if (input && typeof input === 'object' && input.row != null) return input.row;
  return input ?? null;
}

function formatWorkflowRunContent(run) {
  const content = workflowRunContent(run);
  if (content == null) return 'No captured input.';
  try {
    return JSON.stringify(content, null, 2);
  } catch {
    return String(content);
  }
}

function workflowValueAtPath(scope, path) {
  let current = scope;
  for (const part of String(path || '')
    .split('.')
    .filter(Boolean)) {
    if (current == null || typeof current !== 'object') return null;
    current = current[part];
  }
  return current;
}

function legacyWorkflowActionEffect(run, workflows) {
  const type = run?.recommendedAction || run?.action || '';
  const workflow = (workflows || []).find((item) => item.id === run?.workflowId);
  const action = workflow?.actions?.find((item) => item.type === type);
  if (!action) return { type };
  const scope = { input: run.input || {}, lookups: run.lookupResults || {}, result: run.result || {} };
  const effect = { type: action.type, table: action.table || '', field: action.field || '' };
  if (['delete', 'archive', 'block'].includes(action.type))
    effect.id = workflowValueAtPath(scope, action.idPath);
  if (action.type === 'block') effect.value = action.value == null ? true : action.value;
  if (['create_alias', 'propose_alias'].includes(action.type)) {
    effect.data = Object.fromEntries(
      Object.entries(action.data || {}).map(([field, path]) => [field, workflowValueAtPath(scope, path)]),
    );
  }
  return effect;
}

function workflowActionEffectText(run, workflows) {
  const effect = run?.actionEffect || legacyWorkflowActionEffect(run, workflows);
  const type = effect?.type || run?.recommendedAction || run?.action || '';
  const target =
    effect?.table && effect?.id
      ? `${effect.table} row ${effect.id}`
      : effect?.table || 'the configured target';
  switch (type) {
    case 'approve':
      return run?.holdUntilComplete && run?.table && run?.rowId
        ? `Release ${run.table} row ${run.rowId} from the workflow hold and make it visible.`
        : 'Complete the run without changing application data.';
    case 'queue_review':
      return 'Complete the review without changing application data.';
    case 'delete':
      return `Permanently delete ${target}.`;
    case 'archive':
      return `Archive ${target}.`;
    case 'block': {
      const value = effect?.value === undefined ? true : effect.value;
      return `Set ${effect?.table || 'the configured table'} row ${effect?.id || 'the configured target'} field ${effect?.field || 'the configured field'} to ${JSON.stringify(value)}.`;
    }
    case 'create_alias':
    case 'propose_alias': {
      const fields = Object.entries(effect?.data || {})
        .map(([field, value]) => `${field}=${JSON.stringify(value)}`)
        .join(', ');
      return `Create a row in ${effect?.table || 'the configured alias table'}${fields ? ` with ${fields}` : ''}.`;
    }
    case 'rejected':
      return 'No action was taken.';
    default:
      return type
        ? `Run the configured ${type.replaceAll('_', ' ')} action.`
        : 'No action has been selected yet.';
  }
}

function workflowActionOutcome(run, workflows) {
  const effect = workflowActionEffectText(run, workflows);
  if (run?.status === 'awaiting_approval')
    return { state: 'Awaiting admin decision', effect: `Approval will: ${effect}` };
  if (run?.status === 'error')
    return { state: 'No action taken', effect: run.error || 'The run failed before an action completed.' };
  if (run?.status === 'cancelled')
    return { state: 'No action taken', effect: run.reasoning || 'The run was cancelled.' };
  if (run?.status === 'pending') return { state: 'No action yet', effect: 'Waiting for model evaluation.' };
  if (run?.status === 'running')
    return { state: 'No action yet', effect: 'Model evaluation is in progress.' };
  if (run?.status === 'completed' && run?.action === 'rejected')
    return { state: 'Declined by admin', effect: `No action was taken. Declined action: ${effect}` };
  if (run?.status === 'completed') {
    const noDataChange = ['approve', 'queue_review'].includes(run?.action);
    return { state: noDataChange ? 'Completed — no data change' : 'Action taken', effect };
  }
  return { state: 'No action yet', effect };
}
