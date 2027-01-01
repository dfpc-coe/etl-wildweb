import test from 'node:test';
import assert from 'node:assert';
import { coordinates, fireIdentifier, rangeHours, reportedAt, resources, templated } from '../lib/incident.js';
import type { Incident } from '../lib/incident.js';

function incident(values: Partial<Incident> = {}): Incident {
    return {
        ic: null,
        date: '2026-12-28T15:33:27.766',
        name: 'Near Alkali Canyon',
        type: 'Smoke Check',
        uuid: '8b9971f6-ff30-45c1-b295-8d9ba903bed9',
        acres: null,
        fuels: null,
        inc_num: '1360',
        fire_num: null,
        latitude: '37.373756',
        location: null,
        longitude: '108.671781',
        resources: [null],
        webComment: null,
        fire_status: '{"out": null, "contain": null, "control": null}',
        fiscal_data: '{"inc_num": "1360"}',
        ...values
    };
}

test('rangeHours', () => {
    assert.equal(rangeHours('24 Hours'), 24);
    assert.equal(rangeHours('72 Hours'), 72);
    assert.equal(rangeHours('1 Week'), 168);
    assert.throws(() => rangeHours('Soon'), /Invalid IncidentRange/);
});

test('reportedAt: zoneless times are read as UTC', () => {
    assert.equal(reportedAt(incident()), '2026-12-28T15:33:27.766Z');
    assert.equal(reportedAt(incident({ date: '2026-12-28T15:33:27-07:00' })), '2026-12-28T22:33:27.000Z');
    assert.equal(reportedAt(incident({ date: 'unknown' })), undefined);
});

test('coordinates: west longitudes are reported as positive numbers', () => {
    assert.deepEqual(coordinates(incident()), [-108.671781, 37.373756]);
    assert.equal(coordinates(incident({ longitude: null })), null);
    assert.equal(coordinates(incident({ latitude: '0' })), null);
    assert.equal(coordinates(incident({ latitude: 'north' })), null);
});

test('resources: null padding & duplicates are dropped', () => {
    assert.deepEqual(resources(incident()), []);
    assert.deepEqual(resources(incident({ resources: ['AA-101', null, ' E-641 ', 'AA-101', ''] })), ['AA-101', 'E-641']);
});

test('templated: the date is trimmed to the minute', () => {
    const context = templated(incident({ resources: ['AA-101', null] }));

    assert.equal(context.date, '2026-12-28 15:33');
    assert.deepEqual(context.resources, ['AA-101']);
    assert.equal(context.type, 'Smoke Check');
});

test('fireIdentifier: year, unit & zero padded incident number', () => {
    assert.equal(fireIdentifier(incident({ fiscal_data: '{"wfdssunit": "COTSD"}' })), '2026-COTSD-001360');
    assert.equal(fireIdentifier(incident({ inc_num: '260490', fiscal_data: '{"wfdssunit": "cogfx"}' })), '2026-COGFX-260490');
    assert.equal(fireIdentifier(incident()), null);
    assert.equal(fireIdentifier(incident({ inc_num: null, fiscal_data: '{"wfdssunit": "COTSD"}' })), null);
    assert.equal(fireIdentifier(incident({ inc_num: 'A-12', fiscal_data: '{"wfdssunit": "COTSD"}' })), null);
    assert.equal(fireIdentifier(incident({ fiscal_data: 'not json' })), null);
    assert.equal(fireIdentifier(incident({ fiscal_data: 'null' })), null);
});
