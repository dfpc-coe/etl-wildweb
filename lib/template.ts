const PLACEHOLDER = /\{\{\s*([\w.]+)\s*\}\}/g;

function lookup(context: unknown, path: string): unknown {
    let value = context;

    for (const key of path.split('.')) {
        if (value === null || typeof value !== 'object') return undefined;
        value = Reflect.get(value, key);
    }

    return value;
}

function text(value: unknown): string {
    if (value === null || value === undefined) return '';
    if (Array.isArray(value)) return value.map((v) => text(v)).filter((v) => v.length).join(', ');
    if (typeof value === 'string') return value.trim();

    return JSON.stringify(value) ?? '';
}

/**
 * Fill `{{field}}` placeholders from the context - a line whose placeholders
 * are all empty is dropped so a missing value never leaves a dangling label
 */
export function render(template: string, context: unknown): string {
    const lines: string[] = [];

    for (const line of template.split('\n')) {
        let placeholders = 0;
        let filled = 0;

        const rendered = line.replaceAll(PLACEHOLDER, (_match, path: string) => {
            const value = text(lookup(context, path));

            placeholders++;
            if (value) filled++;

            return value;
        });

        if (placeholders && !filled) continue;

        lines.push(rendered.trimEnd());
    }

    return lines.join('\n').trim();
}
