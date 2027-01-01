# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History
### v1.3.5
- :arrow_up: Update `@tak-ps/node-cot` from 14.63.0 to 14.69.0. A `uid:folder/name.png` icon, such as the earthquake icons, is still written as `iconsetpath="uid/folder/name.png"`, which the existing tests and a manual `CoTParser.from_geojson` check confirm
- :arrow_up: Update the other dependencies: `@tak-ps/etl` 11.6.0, `eslint` 10.17.0, `tsx` 4.23.18 and `typescript-eslint` 8.79.0, and raise the ranges in `package.json` to match. A lockfile refresh also moves the transitive `minimatch` to 11.0.31, which clears GHSA-p9q2-3w37-w9wr. `npm audit` and `npm audit --production` report 0 vulnerabilities. `typescript` stays on 6.0.3, as `typescript-eslint` requires below 6.1.0
- :rocket: Use Node.js 26 for the Lambda base image (`public.ecr.aws/lambda/nodejs:26`) and the lint and deploy workflows, as in `etl-aprs`
- :pencil2: Update the licence notice in the README
- :arrow_up: Update `@tak-ps/node-cot` to 14.72.0 and the other dependencies within their ranges. `npm audit` reports 0 vulnerabilities
### v1.3.4
- :bug: Submit features with the `default` Output schema, so CloudTAK styles them with the layer's Field Mappings instead of the legacy Styles. Without a `schema`, `@tak-ps/etl` posts to the legacy `/layer/<id>/cot` endpoint, which only applies the layer's Styles and ignores its Mappings. The task publishes a single unnamed Output schema, which `@tak-ps/etl` exposes as `default`
- :rocket: **Action required:** a layer that styled this ETL with the legacy Styles needs an equivalent default Mapping (schema `default`, destination `CoreFeature`, here `{"marti":{"archive":false},"point":{"rotate":true}}`) before it upgrades. Features without a matching Mapping are still delivered as CoT, but unstyled
- :white_check_mark: Test that features are posted to `/api/connection/<id>/submit` with the schema, and that the task publishes it
- :arrow_up: Update dependencies: `@tak-ps/etl` 11.4.1, `@tak-ps/node-cot` 14.63.0, `eslint` 10.16.0 and `typescript-eslint` 8.75.0, and raise the ranges in `package.json` to match. This clears the `minimatch` advisory (GHSA-3924-r96c-gp9w) that failed the `npm audit --production` CI step; `npm audit` reports 0 vulnerabilities. `typescript` stays on 6.0.3, as `typescript-eslint` requires below 6.1.0

### v1.3.3
- :arrow_up: Update `@tak-ps/etl` to `^11.4.0`. CloudTAK v14 requires ETLs to be on ETL-Base v11 or higher. v11 publishes Output schemas as named schemas, so this task needed no change for that, and the release also works with CloudTAK v13
- :arrow_up: Update the other dependencies within their existing ranges, which clears the `npm audit --production` findings that the deploy workflow checks
- :white_check_mark: Test fixture for the contour toggle now includes the `permissions` field that CloudTAK v14 and `@tak-ps/etl` v11 require in a Layer response
### v1.3.2
- :rocket: Earthquake points and shaking contour lines are emitted with `marti_archive: false` (`<marti archive="false">`), so TAK Server no longer archives these periodically refreshed features (needs `@tak-ps/node-cot` >= 14.57.1)
- :white_check_mark: Test that points and contours carry `marti_archive: false`
- :pencil2: Updated `docs/etl-geonet-quakes.png`
- :arrow_up: `npm audit --production` reports 0 vulnerabilities. Full `npm audit` still lists `picomatch` (dev-only, via `typescript-eslint`): the advisory covers all versions up to the latest, 4.0.7, and no patched release exists yet
### v1.3.1
- :bug: Shaking contour lines now expire. They were sent as `u-d-f` drawings (no `type`), which ATAK never expires, so contours of old quakes stayed on the map. They are now sent with the earthquake point's marker type (`a-o-X-i-g-e`), so CloudTAK (`@tak-ps/node-cot` >= 14.58.0) converts them into a marker CoT with a `<shape><polyline>` and ATAK removes the line together with the marker at `stale`
- :bug: The contour marker is invisible (`marker-color` with `marker-opacity: 0`, written as `<color argb>` with alpha 0), otherwise ATAK draws an unknown-type "?" on it. It must not carry an `icon`: a valid `usericon` makes ATAK move the marker to another map group, which deletes the line it owns. The quake icon stays on the earthquake point
- :white_check_mark: Test the contour type, hidden marker and conversion through `CoTParser.from_geojson` (adds `@tak-ps/node-cot` as a devDependency)
- :arrow_up: `npm audit fix`, `npm audit` reports 0 vulnerabilities
### v1.3.0
- :tada: Optionally push GNS Science Shaking Layers MMI contour lines for every earthquake the ETL pushes, gated by a new `Include Shaking Contours` option (default off, no behaviour or network change when left off) and a `Minimum Contour MMI` option (default `3`) that drops contour lines below the chosen MMI level. Contours are re-fetched every run (no stale caching) and fetched concurrently with a small concurrency cap. A shakemap that is unavailable for an event (non-OK response, network error, timeout or invalid JSON) is skipped gracefully - logged as a warning, never blocking that event's point from being pushed
- :bug: Fix GNS shaking-layer contour colors rendering incorrectly in CloudTAK: the source service styles contours with non-standard `color`/`weight` properties, which CloudTAK ignores. Map `color` to simplestyle `stroke`, `weight` to `stroke-width`, and set `stroke-opacity` to `1`; `color`/`weight` are no longer passed through
- :white_check_mark: Add unit tests for the new `fetchQuakeContours`/`buildContourFeatures` helpers in `task.ts`, covering style mapping, minimum-MMI filtering, id format, graceful handling of HTTP errors/invalid JSON/network failures (via `node:test`'s experimental module mocking), and that the toggle being off results in zero contour fetches
- :bug: Split each contour `MultiLineString` into one `LineString` feature per part (ids `earthquake-<publicID>-mmi-<value>-<n>`), because CloudTAK's CoT endpoint only accepts Point/LineString/Polygon geometries and rejected the whole POST (400 Validation Error) when contours were included
- :pencil2: Document the two new options and the contour data source in the README
- :sparkles: `Include Shaking Contours` is a boolean toggle in CloudTAK rather than a free-text field

### v1.2.0
- :tada: Add a `capabilities.json` manifest so CloudTAK can read the task's requirements from the image. It declares a single required permission, `feature:submit` (the only CloudTAK API the task uses is `submit()`), 1024 MB memory / 120 s timeout, and a default `rate(2 minutes)` schedule. The schedule and compute values are judgement calls (nothing in the repo specifies them; features go stale after 5 minutes). The manifest is validated against `StaticCapabilitiesSchema` from `@tak-ps/etl` by a test
- :rocket: Build and push the image with `docker buildx` in the demo and production deploy jobs, embedding `capabilities.json` as the `com.cloudtak.capabilities` OCI annotation, with `docker/setup-buildx-action@v4` providing the `docker-container` builder the annotation needs. This only runs on version tags / manual dispatch, so it has not been exercised in CI or in the demo environment
- :rocket: Deliberately NOT adopting the `cloudtak-etl` CLI from `@tak-ps/etl` for the build and push: it hardcodes the destination ECR repository as `tak-vpc-<Environment>-cloudtak-tasks`, which does not match the `<stackname>-etltasks` repository used by TAK.NZ base-infra. The existing lookup through the `EcrEtlTasksRepoArn` CloudFormation export is kept unchanged
- :white_check_mark: Add a basic test suite (`npm test`, `node:test` run through `tsx`) covering the task's static config, input and output schemas and the manifest; the `lint` script now also covers `test/`
- :rocket: Use `Task.init()` for the local and Lambda entry points. No change in Lambda behaviour, `ETL_TOKEN` is always provided there
- :rocket: Require Node 24 (`engines` `>= 24`), and use Node 24 in the lint and deploy workflows (they were still on Node 18), matching the Lambda base image
- :arrow_up: Update dependencies within their existing ranges (`npm update`, no `overrides`): `@tak-ps/etl` 10.22.2, `eslint` 10.12.0 and `typescript-eslint` 8.71.1, and raise the `@tak-ps/etl` minimum to `^10.13.0` (needed for the capabilities schema). Add `tsx` ^4.23.15 as a dev dependency. `npm audit` now reports 0 vulnerabilities (7 before: 1 critical, 3 high, 3 moderate). `typescript` stays on 6.0.3 as `typescript-eslint` still limits supported versions to below 6.1.0
- :rocket: Add a `.dockerignore` so `.git`, `.github`, `node_modules`, `dist`, `test`, `docs`, `.agents`, `.env*` and markdown files are kept out of the image build context. `capabilities.json`, `task.ts`, `package*.json` and `tsconfig.json` stay in the context
- :pencil2: The `license` field in `package.json` (`AGPL-3.0-only`) was checked against the `LICENSE` file (GNU AGPL v3) and already matches; no change
- :pencil2: `package.json` was still at 1.1.2 although tags go up to v1.1.6; this release sets it to 1.2.0
- :arrow_up: Update GitHub Actions to releases that run on Node.js 24, clearing the Node.js 20 deprecation warnings: `actions/checkout` v7, `actions/setup-node` v7 and `aws-actions/configure-aws-credentials` v6. `aws-actions/amazon-ecr-login` v2 already runs on Node.js 24. Not yet run in CI on these versions
- :rocket: Pin the workflow runners to `ubuntu-24.04` instead of `ubuntu-latest`, so the `ubuntu-latest` migration to Ubuntu 26 (starting October 19, 2026) does not change the build environment unannounced
- :pencil2: Document the capabilities manifest and the OCI annotation build in the README, and audit the manifest against the task's actual API use (only `submit()`, so `feature:submit`; incoming schedule only; `stale` is set explicitly to 5 minutes). Resolves TAK-NZ/CloudTAK#167
