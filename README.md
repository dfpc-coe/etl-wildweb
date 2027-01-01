<h1 align='center'>ETL-WildWeb CAD</h1>

<p align='center'>Bring WildWeb CAD Location data into the TAK System</p>

## Incidents as Events

WildCAD lists an incident long after it has closed, so every incident reported within the `IncidentRange` becomes a
CloudTAK Event, filed under the `wildcad` external ID system by its incident UUID:

| Event field | Source |
| ----------- | ------ |
| Name | `EventName` template - `WildCAD: {{name}}` unless changed |
| Type | `Type` of the first matching `Icons` row, otherwise `EventType` |
| Icon | `Icon` of the first matching `Icons` row, otherwise `EventIcon` |
| Location | Incident location |
| Geometry | Incident latitude & longitude - incidents without a position are skipped |
| Started | Time the incident was reported - WildCAD reports times without a zone and they are read as UTC |
| Remarks | `EventRemarks` template |
| Metadata | The full incident |
| Ended | `IncidentRange` after the incident was reported - the Event ends on its own at that time whether or not this layer is still polling |
| Channels | Inherited from the Connection the layer belongs to |

The type & icon are only set when an Event is first created, so an Event restyled or recategorised in CloudTAK keeps
its changes. Every resource assigned to an incident becomes an Assignment on its Event with the `Resource` role. Only
Assignments carrying the `WildCAD Resource` remark are managed, so people assigned to the Event by users are never
modified or removed.

Each Event also carries the NWCG Unique Fire Identifier of its incident as the `nwcg-ufi` external ID - `YYYY-UNIT-NNNNNN`
built from the year reported, the `wfdssunit` of the fiscal data and the zero padded incident number, ie
`2026-COGFX-260490`. It is the `UniqueFireIdentifier` NIFC publishes for the same fire, so another wildland fire source
can find the Event of a fire WildCAD already reported. CloudTAK allows an external ID once per Connection - when another
Event of the Connection already holds the identifier it is logged and left off this Event.

The Event ID, a digest of the last state written and the end time are cached per incident in the layer's ephemeral
store - an unchanged incident costs no CloudTAK API calls. When the cache has no record of an incident the Events visible
to the layer are indexed by external ID before a new Event is created, so an Event is never duplicated.

### Styling

| Input | Details |
| ----- | ------- |
| `EventName`, `EventRemarks` | Templates where `{{field}}` is replaced with the incident field of that name - `name`, `type`, `acres`, `fuels`, `ic`, `inc_num`, `fire_num`, `location`, `webComment`, `date` (`YYYY-MM-DD HH:mm`) and `resources` (comma separated). A line whose fields are all empty is dropped. Only plain `{{field}}` placeholders are supported |
| `EventType`, `EventIcon` | MIL-STD-2525E Symbol ID and icon of an Event that matches no `Icons` row |
| `Icons` | Rows of a [JSONata](https://jsonata.org) `Query` evaluated against the incident with the `Type` and `Icon` to use when it matches, ie `type = "Wildfire"` or `type = "Wildfire" and $number(acres) > 100` - the first match wins and a blank `Type` or `Icon` falls back to `EventType` or `EventIcon` |
| `IgnoredTypes` | Incident types that never become an Event |

Unless changed, `Icons` carries a row for the `Nonstatistical Fire`, `Wildfire`, `Prescribed Fire`, `False Alarm` and
`Smoke Check` incident types and `IgnoredTypes` lists `Resource Order`, `Miscellaneous`, `Classroom Training` and
`Manage Res Obj`. The default icons come from the Google, FEMA and GeoOps iconsets, which must be installed in
CloudTAK for the icons to render.

### CloudTAK Permissions

| Permission | Purpose |
| ---------- | ------- |
| `event:create`, `event:read`, `event:update` | Create, index and update the Event of each incident |
| `assignment:create`, `assignment:read`, `assignment:delete` | Keep the resources of an incident in step with the Assignments of its Event |

## Development

DFPC provided Lambda ETLs are currently all written in [NodeJS](https://nodejs.org/en) through the use of a AWS Lambda optimized
Docker container. Documentation for the Dockerfile can be found in the [AWS Help Center](https://docs.aws.amazon.com/lambda/latest/dg/images-create.html)

```sh
npm install
```

Add a .env file in the root directory that gives the ETL script the necessary variables to communicate with a local ETL server.
When the ETL is deployed the `ETL_API` and `ETL_LAYER` variables will be provided by the Lambda Environment

```json
{
    "ETL_API": "http://localhost:5001",
    "ETL_LAYER": "19"
}
```

To run the task, ensure the local [CloudTAK](https://github.com/dfpc-coe/CloudTAK/) server is running and then run with typescript runtime
or build to JS and run natively with node

```
npx tsx task.ts
```

```
npm run build
cp .env dist/
node dist/task.js
```

### Deployment

Deployment into the CloudTAK environment for configuration is done via automatic releases to the DFPC AWS environment.

Github actions will build and push docker releases on every version tag which can then be automatically configured via the
CloudTAK API.

Non-DFPC users will need to setup their own docker => ECS build system via something like Github Actions or AWS Codebuild.


