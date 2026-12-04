const filterActions = {
    equality: 'search',
    and: 'search-multi',
    or: 'search-or',
};

const filterHints = {
    equality: 'Match an exact text value in one column.',
    and: 'Match every filter. Use a different column for each exact text value.',
    or: 'Match any exact text value. You can repeat a column with different values.',
};

const maxPageBoundary = 2147483647;

export function bindQueryForm(runRequest) {
    const form = document.querySelector('#query-form');
    const tableInput = document.querySelector('#query-table');
    const filters = document.querySelector('#query-filters');
    const filterList = document.querySelector('#query-filter-list');
    const filterTemplate = document.querySelector('#filter-template');
    const addButton = document.querySelector('#add-filter');
    const hint = document.querySelector('#query-hint');
    const range = document.querySelector('#query-range');
    const rangeColumn = document.querySelector('#range-column');
    const rangePage = document.querySelector('#range-page');
    const rangeSize = document.querySelector('#range-size');
    const submitButton = document.querySelector('#query-submit');
    const error = document.querySelector('#query-error');

    let mode = 'equality';
    form.noValidate = true;
    document.querySelector('#range-value').required = false;

    function showError(message = '', field) {
        error.textContent = message;
        error.hidden = !message;
        field?.focus();
    }

    function updateMode() {
        const isRange = mode === 'range';
        const isMulti = mode === 'and' || mode === 'or';
        filters.hidden = isRange;
        range.hidden = !isRange;
        addButton.hidden = !isMulti;
        hint.textContent = filterHints[mode] ?? '';

        const rows = [...filterList.children];
        rows.forEach((row, index) => {
            row.hidden = mode === 'equality' && index > 0;
            row.querySelector('.remove-filter').hidden = !isMulti || rows.length === 1;
        });

        range.querySelectorAll('input, select').forEach(field => {
            field.disabled = !isRange;
        });
    }

    function addFilter() {
        const row = filterTemplate.content.firstElementChild.cloneNode(true);
        filterList.append(row);
        updateMode();
        return row;
    }

    function filterQuery() {
        const parameters = new URLSearchParams();
        const columns = new Set();
        const rows = mode === 'equality' ? [filterList.firstElementChild] : [...filterList.children];

        for (const row of rows) {
            const columnField = row.querySelector('[data-filter="column"]');
            const column = columnField.value;
            const value = row.querySelector('[data-filter="value"]').value;
            if (!column.trim()) {
                showError('Enter a column name for each filter.', columnField);
                return null;
            }
            if (mode === 'and' && columns.has(column)) {
                showError('Use each column only once in an AND search.', columnField);
                return null;
            }

            if (mode === 'equality') {
                parameters.set('colunm', column);
                parameters.set('value', value);
            } else {
                columns.add(column);
                parameters.append(column, value);
            }
        }

        return { action: filterActions[mode], parameters };
    }

    function rangeQuery() {
        const fields = new FormData(form);
        const column = rangeColumn.value;
        const page = rangePage.valueAsNumber;
        const size = rangeSize.valueAsNumber;

        if (!column.trim()) {
            showError('Enter a column name for the range search.', rangeColumn);
            return null;
        }
        if (!Number.isInteger(page) || page < 0 || page > maxPageBoundary) {
            showError('Enter a whole page number from 0 to 2,147,483,647.', rangePage);
            return null;
        }
        if (!Number.isInteger(size) || size < 1 || size > maxPageBoundary) {
            showError('Enter a whole page size from 1 to 2,147,483,647.', rangeSize);
            return null;
        }
        if ((page + 1) * size > maxPageBoundary) {
            showError('Choose a smaller page number or page size.', rangePage);
            return null;
        }

        const parameters = new URLSearchParams({
            column,
            op: fields.get('operator'),
            value: fields.get('value'),
            page,
            size,
        });

        const sort = fields.get('sort');
        if (sort.trim()) {
            parameters.set('sort', sort);
            parameters.set('order', fields.get('order'));
        }

        return { action: 'search-range', parameters };
    }

    form.addEventListener('change', event => {
        if (event.target.name === 'query-type') {
            mode = event.target.value;
            showError();
            updateMode();
        }
    });
    form.addEventListener('input', () => showError());

    addButton.addEventListener('click', () => {
        const row = addFilter();
        row.querySelector('[data-filter="column"]').focus();
    });

    filterList.addEventListener('click', event => {
        const button = event.target.closest('.remove-filter');
        if (!button || filterList.children.length === 1) return;

        const row = button.closest('.filter-row');
        const remainingRow = row.nextElementSibling ?? row.previousElementSibling;
        row.remove();
        updateMode();
        showError('', remainingRow.querySelector('[data-filter="column"]'));
    });

    form.addEventListener('submit', event => {
        event.preventDefault();
        if (submitButton.disabled) return;

        showError();
        const table = tableInput.value;
        if (!table.trim() || table === '.' || table === '..' || /[/\\;]/.test(table)) {
            showError('Enter a table name without slashes, semicolons, or a standalone dot or double dot.', tableInput);
            return;
        }

        const query = mode === 'range' ? rangeQuery() : filterQuery();
        if (query) runRequest({ table, ...query }, 'Query completed.');
    });

    addFilter();
}
