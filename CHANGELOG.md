# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

### Pending Release

### v5.0.0 - 2027-01-01

- :tada: **Breaking** Incidents are written as CloudTAK Events through the `@tak-ps/etl` Core SDK instead of map features - the Layer needs the `event:create`, `event:read`, `event:update`, `assignment:create`, `assignment:read` & `assignment:delete` permissions in place of `feature:*` and Layer styles no longer apply
- :tada: Add the `EventType`, `EventIcon` & `Icons` inputs - `Icons` rows pick the type & icon of an Event with a JSONata query and default to the per incident type icons of the previous Layer styles
- :tada: Add the `EventName` & `EventRemarks` template inputs, defaulting to the callsign & remarks of the previous Layer styles
- :tada: Add the `IgnoredTypes` input, defaulting to the incident types the previous Layer styles deleted
- :tada: File the NWCG Unique Fire Identifier (`YYYY-UNIT-NNNNNN`) of an incident as the `nwcg-ufi` external ID of its Event so other wildland fire sources can be matched to it
- :tada: Resources assigned to an incident become Assignments on its Event
- :rocket: An Event ends `IncidentRange` after its incident was reported, replacing the 8 hour stale time
- :white_check_mark: Add unit tests & run them in CI

### v4.17.0 - 2026-12-25

- :bug: Encode `CenterCode` when it is placed in a request path
- :arrow_up: Update `@tak-ps/node-safeurl` to v1.11.0 - guards the connect address against DNS rebinding and drops credential headers on a cross-origin redirect
- :rocket: Pass the tag name to the release workflow through the environment & add a `.dockerignore`

### v4.16.0

- :arrow_up: Update Core Dependencies

### v4.15.1 - 2027-11-17

- :bug: Ensure errors are surfaced

### v4.15.0 - 2027-11-17

- :arrow_up: Update `@tak-ps/etl` to 11.x - Output schemas are published as named schemas, as required by CloudTAK v14
- :arrow_up: Migrate to TS7 for blazing build times
- :arrow_up: Migrate off ESLint onto OXLint for blazing lint times
- :bug: Fix numerous small bugs in the codebase surfaced by OXLint

### v4.14.0

- :arrow_up: Update Core Dependencies

### v4.13.0

- :arrow_up: Update Core Dependencies

### v4.12.0

- :rocket: Add Capabilities document
- :arrow_up: Update GH Actions

### v4.11.0

- :arrow_up: Update Core Dependencies

### v4.10.0

- :arrow_up: Update Core Dependencies

### v4.9.0

- :arrow_up: Update Core Dependencies

### v4.8.0

- :arrow_up: Update Core Dependencies

### v4.7.0

- :arrow_up: Update Core Dependencies

### v4.6.0

- :arrow_up: Update Core Dependencies

### v4.6.0

- :arrow_up: Update Core Deps

### v4.5.0

- :arrow_up: Update Core Deps

### v4.4.1

- :rocket: Use new Init Fn

### v4.4.0

- :rocket: Update Deps & introduce actual start time

### v4.3.0

- :rocket: Add 72 hour option

### v4.2.0

- :rocket: Add 72 hour option

### v4.1.1

- :bug: TS Fix

### v4.1.0

- :rocket: Error resilience

### v4.0.0

- :tada: Update to `CloudTAK@v6`

### v3.4.0

- :tada: Add Capabilities API

### v3.3.0

- :rocket: Add HTTP Status code handling
- :arrow_up: Update to latest core deps

### v3.2.0

- :arrow_up: Update to latest core deps

### v3.1.0

- :rocket: Dispatch centers occasionally return `Null` as the data object instead of an empty array

### v3.0.0

- :rocket: Pass all fields through unchanged
- :arrow_up: Update to latest ETL Base to support `format` in fetch

### v2.1.0

- :rocket: Avoid Null Island or invalid geometries
- :rocket: Use Typed Fetch Calls
- :arrow_up: Update Base ETL

### v2.0.2

- :arrow_up: Update Base ETL

### v2.0.1

- :bug: Update properties response

### v2.0.0

- :rocket: Use of metadata property

### v1.8.0

- :rocket: Experiement with date features

### v1.7.2

- :arrow_up: Update ETL Dep

### v1.7.1

- :arrow_up: Update ETL Dep

### v1.7.0

- :rocket: Remove fire time and just use current time

### v1.6.0

- :rocket: Add unit parsing

### v1.5.0

- :rocket: Add support for incident filtering

### v1.4.0

- :arrow_up: Update Base ETL
- :rocket: Include IC & add properties

### v1.3.0

- :arrow_up: Add time cutoff

### v1.2.2

- :arrow_up: Bugfixes in base lib

### v1.2.1

- :arrow_up: Use new dep types

### v1.2.0

- :rocket: Make requests sequentially to beat API Gateway Rate Limiting (on their side)

### v1.1.0

- :rocket: Clean up code by using shared fns in Task

### v1.0.2

- :bug: Fix coordinate parsing as the API returns invalid coords (longs are + instead of - float values)

### v1.0.1

- :rocket: Add Environment typing

### v1.0.0

- :tada: Initial Commit
