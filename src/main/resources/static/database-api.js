function encodeSegment(value, label) {
    if (typeof value !== 'string' || !value || value === '.' || value === '..' || /[/\\;]/.test(value)) {
        throw new TypeError(`${label} cannot be empty, a dot segment, or contain slashes or semicolons.`);
    }

    return encodeURIComponent(value);
}

function decodeResponse(payload, contentType) {
    if (!payload) return null;

    const mediaType = contentType.split(';', 1)[0].trim();
    if (/[/+]json$/i.test(mediaType)) {
        try {
            return JSON.parse(payload);
        } catch {
            return payload;
        }
    }

    return payload;
}

export async function request({ method = 'GET', table, key, action, parameters, body }) {
    const tableSegment = encodeSegment(table, 'Table');
    const operationSegment = action === undefined ? encodeSegment(key, 'Key') : encodeSegment(action, 'Action');
    const url = new URL(`./db/${tableSegment}/${operationSegment}`, document.baseURI);
    url.search = parameters?.toString() ?? '';
    const path = `${url.pathname}${url.search}`;

    const options = { method, body };
    if (body !== undefined) {
        options.headers = { 'Content-Type': 'application/json' };
    }

    const started = performance.now();
    let response;
    let payload;
    try {
        response = await fetch(url, options);
        payload = await response.text();
    } catch (error) {
        error.path = path;
        throw error;
    }

    return {
        status: response.status,
        path,
        data: decodeResponse(payload, response.headers.get('Content-Type') ?? ''),
        elapsed: Math.round(performance.now() - started),
        ok: response.ok,
    };
}
