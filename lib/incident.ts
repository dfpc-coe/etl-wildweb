import moment from 'moment';
import type { Static } from '@sinclair/typebox';
import { Type } from '@sinclair/typebox';

const Nullable = Type.Union([Type.String(), Type.Null()]);

export const IncidentSchema = Type.Object({
    ic: Nullable,
    date: Type.String(),
    name: Type.String(),
    type: Type.String(),
    uuid: Type.String(),
    acres: Nullable,
    fuels: Nullable,
    inc_num: Nullable,
    fire_num: Nullable,
    latitude: Nullable,
    location: Nullable,
    longitude: Nullable,
    resources: Type.Array(Type.Any()),
    webComment: Nullable,
    fire_status: Type.String(),
    fiscal_data: Type.String(),
});

export type Incident = Static<typeof IncidentSchema>;

export const RANGES = ['24 Hours', '48 Hours', '72 Hours', '1 Week'];

/** Hours an incident stays on the map after it was reported */
export function rangeHours(range: string): number {
    const [count, unit] = range.trim().split(/\s+/);
    const hours = Number(count) * (/^week/i.test(unit ?? '') ? 7 * 24 : 1);

    if (!Number.isFinite(hours) || hours <= 0) throw new Error(`Invalid IncidentRange: ${range}`);

    return hours;
}

/** WildCAD reports times without a zone - they are read as UTC */
export function reportedAt(incident: Incident): string | undefined {
    const date = moment.utc(incident.date);

    return date.isValid() ? date.toISOString() : undefined;
}

/**
 * NWCG Unique Fire Identifier - `YYYY-UNIT-NNNNNN` from the year reported, the
 * unit in the fiscal data & the incident number - null when any part is missing
 */
export function fireIdentifier(incident: Incident): string | null {
    const year = moment.utc(incident.date);
    const number = incident.inc_num?.trim() ?? '';

    let unit: unknown;
    try {
        unit = Reflect.get(new Object(JSON.parse(incident.fiscal_data)), 'wfdssunit');
    } catch {
        return null;
    }

    if (!year.isValid() || typeof unit !== 'string') return null;
    if (!/^[A-Z0-9]{4,6}$/i.test(unit.trim()) || !/^\d{1,6}$/.test(number)) return null;

    return `${year.format('YYYY')}-${unit.trim().toUpperCase()}-${number.padStart(6, '0')}`;
}

/** WildCAD reports west longitudes as positive numbers - null for an incident without a usable position */
export function coordinates(incident: Incident): [number, number] | null {
    const lon = Number(incident.longitude);
    const lat = Number(incident.latitude);

    if (!incident.longitude || !incident.latitude) return null;
    if (!Number.isFinite(lon) || !Number.isFinite(lat) || lon === 0 || lat === 0) return null;

    return [lon * -1, lat];
}

/** Resources assigned to the incident - WildCAD pads the list with nulls */
export function resources(incident: Incident): string[] {
    const names = new Set<string>();

    for (const resource of incident.resources) {
        if (typeof resource !== 'string' && typeof resource !== 'number') continue;

        const name = String(resource).trim();
        if (name) names.add(name);
    }

    return [...names];
}

/** The incident as templates & Icons queries see it - the date is trimmed to the minute */
export function templated(incident: Incident): Incident & { resources: string[] } {
    const date = moment.utc(incident.date);

    return {
        ...incident,
        date: date.isValid() ? date.format('YYYY-MM-DD HH:mm') : incident.date,
        resources: resources(incident)
    };
}
