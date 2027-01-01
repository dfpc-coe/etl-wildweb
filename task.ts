import { Static, Type, TSchema } from '@sinclair/typebox';
import ETL, { Event, SchemaType, handler as internal, local, DataFlowType, InvocationType } from '@tak-ps/etl';
import { fetch } from '@tak-ps/etl';
import { EventCacheSchema, EventSync } from './lib/events.js';
import type { EventCache } from './lib/events.js';
import { compileIcons, ruleFor } from './lib/icon.js';
import type { IconRule } from './lib/icon.js';
import { IncidentSchema, RANGES, coordinates, fireIdentifier, rangeHours, reportedAt, resources, templated } from './lib/incident.js';
import type { Incident } from './lib/incident.js';
import { render } from './lib/template.js';

const WILDCAD_API = 'https://snknmqmon6.execute-api.us-west-2.amazonaws.com';

const EXTERNAL_SYSTEM = 'wildcad';

/** NWCG Unique Fire Identifier - shared by every interagency system that reports the fire */
const FIRE_SYSTEM = 'nwcg-ufi';

/** Marks the Assignments this task manages so people added by users are left alone */
const ASSIGNMENT_REMARKS = 'WildCAD Resource';
const ASSIGNMENT_ROLE = 'Resource';

const EVENT_SIDC = '13014000001408000000';
const EVENT_NAME = 'WildCAD: {{name}}';
const EVENT_REMARKS = [
    'Incident type: {{type}}',
    '{{acres}} acres',
    'Resources assigned: {{resources}}',
    'Reported to WildCAD at {{date}}',
    '{{webComment}}'
].join('\n');

const GOOGLE_ICONSET = 'f7f71666-8b28-4b57-9fbb-e38e61d33b79';
const FEMA_ICONSET = 'f8f7f666-8b28-4b57-9fbb-e48e61d33b79';
const GEOOPS_ICONSET = '83198b4872a8c34eb9c549da8a4de5a28f07821185b39a2277948f66c24ac17a';

const ICONS = [
    { Query: 'type = "Nonstatistical Fire"', Type: EVENT_SIDC, Icon: `${GOOGLE_ICONSET}/Google/shaded_dot.png` },
    { Query: 'type = "Wildfire"', Type: EVENT_SIDC, Icon: `${GOOGLE_ICONSET}/Google/firedept.png` },
    { Query: 'type = "Prescribed Fire"', Type: EVENT_SIDC, Icon: `${FEMA_ICONSET}/Iron Sites/Fire Incident.png` },
    { Query: 'type = "False Alarm"', Type: '', Icon: `${GOOGLE_ICONSET}/Google/shaded_dot.png` },
    { Query: 'type = "Smoke Check"', Type: '', Icon: `${GEOOPS_ICONSET}/WildFire/Hot Spot or Spot Fire.png` }
];

const IGNORED_TYPES = [
    { IncidentType: 'Resource Order' },
    { IncidentType: 'Miscellaneous' },
    { IncidentType: 'Classroom Training' },
    { IncidentType: 'Manage Res Obj' }
];

const Environment = Type.Object({
    IncidentRange: Type.String({
        description: 'Time after an incident is reported that its Event stays active - WildCAD lists incidents long after they close so this alone takes them off the map',
        enum: RANGES,
        default: '48 Hours'
    }),
    DispatchCenters: Type.Array(Type.Object({
        CenterCode: Type.Optional(Type.String({
            description: 'The Shortcode for the WildWeb Dispatch Center'
        })),
    })),
    IgnoredTypes: Type.Optional(Type.Array(Type.Object({
        IncidentType: Type.String({
            description: 'WildCAD incident type that is never written as an Event - ie Resource Order'
        })
    }), {
        description: 'Incident types that are skipped',
        default: IGNORED_TYPES
    })),
    EventName: Type.String({
        description: 'Name an incident Event is given - {{field}} is replaced with the incident field of that name',
        default: EVENT_NAME
    }),
    EventRemarks: Type.String({
        description: 'Remarks an incident Event is given - {{field}} is replaced with the incident field of that name & a line whose fields are all empty is dropped',
        default: EVENT_REMARKS
    }),
    EventType: Type.String({
        'default': EVENT_SIDC,
        '@widget': 'type',
        'description': 'MIL-STD-2525E Symbol ID an incident Event is created with unless an Icons row sets another'
    }),
    EventIcon: Type.Optional(Type.String({
        '@widget': 'icon',
        'description': 'Icon an incident Event is created with unless an Icons row sets another - leave blank to use the default icon of the type'
    })),
    Icons: Type.Optional(Type.Array(Type.Object({
        Query: Type.String({
            description: 'JSONata query evaluated against the incident - ie type = "Wildfire" - leave blank to match every incident',
            default: ''
        }),
        Type: Type.String({
            '@widget': 'type',
            'description': 'MIL-STD-2525E Symbol ID an Event is created with when the query matches - leave blank to use the EventType',
            'default': ''
        }),
        Icon: Type.String({
            '@widget': 'icon',
            'description': 'Icon an Event is created with when the query matches - leave blank to use the EventIcon',
            'default': ''
        })
    }), {
        description: 'Type & Icon an incident Event is first created with - the first matching query wins & incidents that match none use the EventType & EventIcon',
        default: ICONS
    })),
    DEBUG: Type.Boolean({
        default: false,
        description: 'Print results in logs'
    })
})

interface Run {
    env: Static<typeof Environment>;
    hours: number;
    ignored: Set<string>;
    icons: IconRule[];
    sync: EventSync;
    unlocated: number;
    skipped: number;
}

export default class Task extends ETL {
    static name = 'etl-wildweb';
    static flow = [ DataFlowType.Incoming ];
    static invocation = [ InvocationType.Schedule ];

    async schema(
        type: SchemaType = SchemaType.Input,
        flow: DataFlowType = DataFlowType.Incoming
    ): Promise<TSchema> {
        if (flow === DataFlowType.Incoming) {
            return type === SchemaType.Input ? Environment : IncidentSchema;
        }

        return Type.Object({});
    }

    async control(): Promise<void> {
        const env = await this.env(Environment);

        const run: Run = {
            env,
            hours: rangeHours(env.IncidentRange),
            ignored: new Set((env.IgnoredTypes ?? []).map((t) => t.IncidentType.trim().toLowerCase()).filter((t) => t.length > 0)),
            icons: compileIcons(env.Icons),
            sync: new EventSync(this.api, await this.eventCache(), {
                system: EXTERNAL_SYSTEM,
                marker: ASSIGNMENT_REMARKS
            }),
            unlocated: 0,
            skipped: 0
        };

        const errors: Error[] = [];
        for (const center of env.DispatchCenters) {
            try {
                await this.controlCenter(run, String(center.CenterCode));
            } catch (err) {
                errors.push(err instanceof Error ? err : new Error(String(err)));
            }
        }

        run.sync.prune();

        await this.setEphemeral({ ...(await this.fetchLayer()).incoming?.ephemeral, events: run.sync.cache });

        if (run.skipped) console.log(`ok - ${run.skipped} incidents skipped by IgnoredTypes`);
        if (run.unlocated) console.log(`ok - ${run.unlocated} incidents skipped without a position`);
        console.log(`ok - ${run.sync.summary()}`);

        if (errors.length > 0) {
            for (const err of errors) {
                console.error(err)
            }

            throw new Error('Errors during processing');
        }

        if (run.sync.counts.failed > 0) throw new Error(`${run.sync.counts.failed} incidents could not be written`);
    }

    async controlCenter(run: Run, code: string): Promise<void> {
        console.log(`ok - requesting ${code}`);

        const url = new URL(`/centers/${encodeURIComponent(code)}/incidents`, WILDCAD_API)

        const centerres = await fetch(url);

        if (!centerres.ok) {
            throw new Error(`Failed to Fetch WildCAD Data: ${await centerres.text()}`)
        }

        const json = await centerres.typed(Type.Array(Type.Object({
            retrieved: Type.String(),
            data: Type.Union([Type.Null(), Type.Array(IncidentSchema)])
        })));

        if (json.length !== 1) {
            console.error(centerres.headers)
            throw new Error(`Unparsable Body: ${code}: ${JSON.stringify(json)}`);
        }

        const body = json[0].data;

        if (body === null) {
            console.log(`ok - ${code} has 0 messages`);
            return;
        }

        console.log(`ok - ${code} has ${body.length} messages`);

        for (const incident of body) {
            await this.controlIncident(run, incident);
        }
    }

    async controlIncident(run: Run, incident: Incident): Promise<void> {
        const { env, sync } = run;

        const started = reportedAt(incident);

        const ended = EventSync.expiresAfter(run.hours, started, sync.cache[incident.uuid]);
        if (new Date(ended).getTime() <= Date.now()) return;

        if (run.ignored.has(incident.type.trim().toLowerCase())) {
            run.skipped++;
            return;
        }

        const position = coordinates(incident);
        if (!position) {
            run.unlocated++;
            return;
        }

        const context = templated(incident);
        const rule = await ruleFor(run.icons, context);
        const icon = rule?.icon || env.EventIcon?.trim();

        const fire = fireIdentifier(incident);

        if (env.DEBUG) console.log(`ok - incident ${incident.uuid}: ${JSON.stringify(incident)}`);

        await sync.sync({
            external: incident.uuid,
            aliases: fire ? [{ system: FIRE_SYSTEM, value: fire }] : [],
            ended,
            style: icon ? { icon } : undefined,
            event: {
                name: EventSync.clampName(render(env.EventName, context) || incident.name.trim() || `Incident ${incident.uuid}`),
                type: rule?.type || env.EventType || EVENT_SIDC,
                priority: 'none',
                geometry: {
                    type: 'Point',
                    coordinates: position
                },
                location: incident.location?.trim() ?? '',
                started,
                remarks: render(env.EventRemarks, context),
                metadata: incident
            },
            assignees: resources(incident).map((name) => ({ name, role: ASSIGNMENT_ROLE }))
        });
    }

    async eventCache(): Promise<EventCache> {
        const layer = await this.fetchLayer();

        try {
            return this.type(EventCacheSchema, layer.incoming?.ephemeral.events ?? {});
        } catch {
            return {};
        }
    }
}

await local(await Task.init(import.meta.url), import.meta.url);
export async function handler(event: Event = {}): ReturnType<typeof internal> {
    return internal(await Task.init(import.meta.url), event);
}

