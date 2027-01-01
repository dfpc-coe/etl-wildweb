import test from 'node:test';
import assert from 'node:assert';
import { render } from '../lib/template.js';

const REMARKS = [
    'Incident type: {{type}}',
    '{{acres}} acres',
    'Resources assigned: {{resources}}',
    'Reported to WildCAD at {{date}}',
    '{{webComment}}'
].join('\n');

test('render: placeholders are filled from the context', () => {
    assert.equal(render('WildCAD: {{name}}', { name: 'Aspen Acres' }), 'WildCAD: Aspen Acres');
    assert.equal(render('{{ a.b }} / {{a.c}}', { a: { b: 1, c: 'two' } }), '1 / two');

    assert.equal(render(REMARKS, {
        type: 'Wildfire',
        acres: '0.1',
        resources: ['AA-101', 'E-641'],
        date: '2026-06-29 05:04',
        webComment: '10 miles NW of Rye, CO.\nSIZE: 102,004'
    }), [
        'Incident type: Wildfire',
        '0.1 acres',
        'Resources assigned: AA-101, E-641',
        'Reported to WildCAD at 2026-06-29 05:04',
        '10 miles NW of Rye, CO.',
        'SIZE: 102,004'
    ].join('\n'));
});

test('render: a line whose placeholders are all empty is dropped', () => {
    assert.equal(render(REMARKS, {
        type: 'Smoke Check',
        acres: null,
        resources: [],
        date: '2026-12-28 15:33',
        webComment: ' '
    }), 'Incident type: Smoke Check\nReported to WildCAD at 2026-12-28 15:33');

    assert.equal(render('{{acres}} acres burning {{fuels}}', { acres: null, fuels: 'PJ' }), 'acres burning PJ');
    assert.equal(render('{{name}}', {}), '');
});

test('render: text without placeholders is kept', () => {
    assert.equal(render('Reported by WildCAD\n\n{{missing}}\nEnd', {}), 'Reported by WildCAD\n\nEnd');
    assert.equal(render('{{#if acres}}x{{/if}}', { acres: 1 }), '{{#if acres}}x{{/if}}');
});
