import { request } from './database-api.js';
import { bindQueryForm } from './query-form.js';

const select = (selector) => document.querySelector(selector);
const navigation = document.querySelectorAll('[data-view]');
const views = {
    rows: ['Rows', 'Create, read, update, and delete records by table and key.'],
    queries: ['Queries', 'Filter, sort, and page through matching rows.'],
    transactions: ['Transactions', 'Manage changes as a single unit of work.'],
};

const rowOperations = {
    POST: { label: 'Insert row', description: 'Add a new row with a JSON object.', completed: 'Row inserted.', staged: 'Insert staged.' },
    GET: { label: 'Read row', description: 'Look up a row by its unique key.', completed: 'No row returned.' },
    PUT: { label: 'Update row', description: 'Merge the supplied fields into an existing row.', completed: 'Row updated.', staged: 'Update staged.' },
    DELETE: { label: 'Delete row', description: 'Remove the row at the specified key.', completed: 'Delete request completed.', staged: 'Delete staged.' },
};
const isolationLabels = {
    READ_COMMITTED: 'Read committed',
    REPEATABLE_READ: 'Repeatable read',
    SERIALIZABLE: 'Serializable',
};

const form = select('#row-form');
const rowTable = select('#row-table');
const rowKey = select('#row-key');
const rowBody = select('#row-body');
const rowSubmit = select('#row-submit');
const rowError = select('#row-error');
const beginButton = select('#begin-transaction');
const commitButton = select('#commit-transaction');
const rollbackButton = select('#rollback-transaction');
const isolationInput = select('#isolation-level');
const requestButtons = [rowSubmit, select('#query-submit'), beginButton, commitButton, rollbackButton];
const statusBadge = select('#response-status');
const historyEntries = [];
let activeTransaction = null;
let requestPending = false;

function showView(view) {
    const [title, description] = views[view];
    for (const button of navigation) {
        const selected = button.dataset.view === view;
        if (selected) button.setAttribute('aria-current', 'page');
        else button.removeAttribute('aria-current');
        select(`#${button.dataset.view}-panel`).hidden = !selected;
    }
    select('#breadcrumb-view').textContent = title;
    select('#page-title').textContent = title;
    select('#page-description').textContent = description;
}

for (const button of navigation) {
    button.addEventListener('click', () => showView(button.dataset.view));
}
select('#transaction-status').addEventListener('click', () => {
    showView('transactions');
    select('[data-view="transactions"]').focus();
});

function currentMethod() {
    return form.elements.operation.value;
}

function updateRowForm() {
    const method = currentMethod();
    const { label, description } = rowOperations[method];
    const writesBody = method === 'POST' || method === 'PUT';

    select('#row-description').textContent = description;
    rowSubmit.firstChild.textContent = `${label} `;
    select('#row-body-field').hidden = !writesBody;
    rowBody.disabled = !writesBody;
    rowError.hidden = true;
}

form.querySelector('.operation-picker').addEventListener('change', updateRowForm);
form.addEventListener('input', () => { rowError.hidden = true; });
select('#row-example').addEventListener('click', () => {
    if (!rowTable.value) rowTable.value = 'demo-users';
    if (!rowKey.value) rowKey.value = 'user-001';
    rowBody.value = JSON.stringify({ name: 'Avery', team: 'engineering', age: 28 }, null, 2);
    rowError.hidden = true;
    rowBody.focus();
});

function validateRowBody(body) {
    let data;
    try {
        data = JSON.parse(body);
    } catch {
        throw new Error('Enter valid JSON with double-quoted field names.');
    }

    if (!data || typeof data !== 'object' || Array.isArray(data) || !Object.keys(data).length) {
        throw new Error('Enter a JSON object with at least one field.');
    }

    if (Object.values(data).some((value) => value !== null && typeof value === 'object')) {
        throw new Error('Use strings, numbers, booleans, or null for field values.');
    }
}

form.addEventListener('submit', (event) => {
    event.preventDefault();
    rowError.hidden = true;
    const method = currentMethod();
    const table = rowTable.value;
    const key = rowKey.value;
    const body = rowBody.disabled ? undefined : rowBody.value;

    try {
        if (table.includes(':') || key.includes(':')) {
            throw new Error('Table names and row keys cannot contain a colon.');
        }
        if (method === 'GET' && ['search', 'search-multi', 'search-or', 'search-range'].includes(key)) {
            throw new Error('This key is reserved for a query route. Use another key to read a row.');
        }
        if (method === 'POST' && table === 'tx' && ['begin', 'commit', 'rollback'].includes(key)) {
            throw new Error('This table and key are reserved for a transaction route.');
        }
        if (body !== undefined) validateRowBody(body);
    } catch (error) {
        rowError.textContent = error.message;
        rowError.hidden = false;
        return;
    }

    const parameters = new URLSearchParams();
    if (activeTransaction) parameters.set('txId', activeTransaction.id);
    const { completed, staged } = rowOperations[method];
    void runRequest({ method, table, key, parameters, body }, (activeTransaction && staged) || completed);
});

function updateTransactionView() {
    const status = select('#transaction-status');
    const isActive = Boolean(activeTransaction);

    status.dataset.active = String(isActive);
    status.setAttribute('aria-label', isActive ? 'Active transaction. Open transactions.' : 'No active transaction. Open transactions.');
    select('#transaction-status-text').textContent = isActive ? 'Transaction active' : 'Direct mode';
    select('#row-mode').textContent = isActive
        ? `In transaction · ${isolationLabels[activeTransaction.level]}`
        : 'Runs directly against the database';
    select('#transaction-details').hidden = !isActive;
    select('#transaction-id').textContent = activeTransaction?.id ?? '';
    select('#transaction-hint').textContent = isolationInput.value === 'SERIALIZABLE'
        ? 'Serializable can leave rows locked after commit when requests run on different server threads.'
        : 'Row operations use the active transaction. Queries read committed data.';
    isolationInput.disabled = isActive;
    beginButton.hidden = isActive;
    commitButton.hidden = !isActive;
    rollbackButton.hidden = !isActive;
}

isolationInput.addEventListener('change', updateTransactionView);
select('#transaction-form').addEventListener('submit', async (event) => {
    event.preventDefault();
    if (activeTransaction || requestPending) return;

    const level = isolationInput.value;
    const result = await runRequest({
        method: 'POST', table: 'tx', action: 'begin', parameters: new URLSearchParams({ level }),
    });
    if (result?.ok && typeof result.data === 'string' && result.data.trim()) {
        activeTransaction = { id: result.data.trim(), level };
        isolationInput.value = level;
        updateTransactionView();
        commitButton.focus();
    }
});

async function finishTransaction(action, message) {
    if (!activeTransaction || requestPending) return;

    const result = await runRequest({
        method: 'POST', table: 'tx', action, parameters: new URLSearchParams({ txId: activeTransaction.id }),
    }, message);
    if (result?.ok || result?.data === 'No active transaction') {
        activeTransaction = null;
        updateTransactionView();
        beginButton.focus();
    }
}

commitButton.addEventListener('click', () => finishTransaction('commit', 'Transaction committed.'));
rollbackButton.addEventListener('click', () => finishTransaction('rollback', 'Transaction rolled back.'));
window.addEventListener('beforeunload', (event) => {
    if (activeTransaction) {
        event.preventDefault();
        event.returnValue = true;
    }
});

function renderResponse(entry) {
    const { status, path, data, elapsed, ok, method, message } = entry;
    const output = select('#response-output');
    const methodBadge = select('#response-method');

    statusBadge.textContent = status === null ? 'Request failed' : `HTTP ${status}`;
    statusBadge.dataset.state = ok ? 'success' : 'error';
    methodBadge.hidden = !path;
    methodBadge.textContent = method;
    methodBadge.dataset.method = method;
    select('#response-path').textContent = path ?? 'Response body';
    select('#response-elapsed').textContent = elapsed === null ? '' : `${elapsed} ms`;
    select('#response-idle').hidden = true;
    output.hidden = false;
    output.textContent = data === null
        ? (ok ? message : 'The server returned no response body.')
        : (typeof data === 'string' ? data : JSON.stringify(data, null, 2));
    if (ok && Array.isArray(data)) {
        statusBadge.textContent += ` · ${data.length} ${data.length === 1 ? 'row' : 'rows'}`;
    }
}

function renderHistory() {
    const list = select('#history-list');
    const hasHistory = historyEntries.length > 0;
    list.hidden = !hasHistory;
    select('#history-empty').hidden = hasHistory;
    select('#history-clear').hidden = !hasHistory;
    list.replaceChildren(...historyEntries.map((entry) => {
        const item = document.createElement('li');
        const button = document.createElement('button');
        button.type = 'button';
        const method = document.createElement('span');
        method.className = 'method';
        method.dataset.method = entry.method;
        method.textContent = entry.method;
        const path = document.createElement('code');
        path.textContent = entry.path;
        const status = document.createElement('span');
        status.className = 'history-status';
        status.dataset.state = entry.ok ? 'success' : 'error';
        status.textContent = entry.status === null ? 'Failed' : `HTTP ${entry.status}`;
        button.append(method, path, status);
        button.addEventListener('click', () => {
            renderResponse(entry);
            select('#response-output').focus();
        });
        item.append(button);
        return item;
    }));
}

select('#history-clear').addEventListener('click', () => {
    historyEntries.length = 0;
    renderHistory();
    select('#history-title').focus();
});

async function runRequest(options, message = 'Request completed.') {
    if (requestPending) return;
    requestPending = true;
    for (const button of requestButtons) button.disabled = true;
    statusBadge.dataset.state = 'pending';
    statusBadge.textContent = 'Sending…';

    let result;
    try {
        result = await request(options);
    } catch (error) {
        const path = error.path ?? null;
        result = {
            status: null, path, elapsed: null, ok: false,
            data: path ? 'The server could not be reached. Check that Spring Boot is running and try again.' : error.message,
        };
    } finally {
        requestPending = false;
        for (const button of requestButtons) button.disabled = false;
    }

    const entry = { ...result, method: options.method ?? 'GET', message };
    renderResponse(entry);
    if (entry.path) {
        historyEntries.unshift(entry);
        if (historyEntries.length > 8) historyEntries.pop();
        renderHistory();
    }
    return result;
}

bindQueryForm(runRequest);
updateRowForm();
updateTransactionView();
