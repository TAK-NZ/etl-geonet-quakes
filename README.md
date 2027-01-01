# ETL-GeoNet-Quakes

<p align='center'>Earthquake epicenter locations</p>

## Data Source

[GeoNet](https://api.geonet.org.nz/)

Optionally, [GNS Science Shaking Layers](https://shakinglayers.geonet.org.nz/) MMI shaking contour lines for each
pushed earthquake.

## Configuration

- `MMI`: Minimum Modified Mercalli Intensity (-1 to 8). Default `5`
- `Max Age Minutes`: Maximum age of displayed earthquakes in minutes. Default `10080`
- `Include Shaking Contours`: Also push GNS shaking-layer MMI contour lines for each earthquake. Default `false`
- `Minimum Contour MMI`: Only emit shaking contour lines with MMI value at or above this (1-12, half-steps allowed).
  Only used when `Include Shaking Contours` is enabled. Default `3`

When `Include Shaking Contours` is enabled, the ETL fetches the MMI contour lines for every earthquake it actually
pushes (same filtering as the quake points) from the GNS Science Shaking Layers service and submits one line feature
per MMI level, re-fetched on every run. A shakemap that is not yet available for an event (or any other fetch
failure) is skipped gracefully - contours for that event are simply omitted, and the quake point is still pushed as
normal. The source service's own `color`/`weight` styling is mapped to the simplestyle `stroke`/`stroke-width`/
`stroke-opacity` properties CloudTAK actually uses for line rendering, so contour colors display correctly.

## Example Data

![Earthquake epicenter locations](docs/etl-geonet-quakes.png)

## Deployment

Deployment into the CloudTAK environment for ETL tasks is done via automatic releases to the TAK.NZ AWS environment.

Github actions will build and push docker releases on every version tag which can then be automatically configured via the
CloudTAK API.

### GitHub Actions Setup

The workflow uses GitHub variables and secrets to make it reusable across different ETL repositories.

#### Organization Variables (recommended)
- `DEMO_STACK_NAME`: Name of the demo stack (default: "Demo")
- `PROD_STACK_NAME`: Name of the production stack (default: "Prod")

#### Organization Secrets (recommended)
- `DEMO_AWS_ACCOUNT_ID`: AWS account ID for demo environment
- `DEMO_AWS_REGION`: AWS region for demo environment
- `DEMO_AWS_ROLE_ARN`: IAM role ARN for demo environment
- `PROD_AWS_ACCOUNT_ID`: AWS account ID for production environment
- `PROD_AWS_REGION`: AWS region for production environment
- `PROD_AWS_ROLE_ARN`: IAM role ARN for production environment

#### Repository Variables
- `ETL_NAME`: Name of the ETL (default: repository name)

#### Repository Secrets (alternative to organization secrets)
- `AWS_ACCOUNT_ID`: AWS account ID for the environment
- `AWS_REGION`: AWS region for the environment
- `AWS_ROLE_ARN`: IAM role ARN for the environment

These variables and secrets can be set in the GitHub organization or repository settings under Settings > Secrets and variables.

### Manual Deployment

For manual deployment you can use the `scripts/etl/deploy-etl.sh` script from the [CloudTAK](https://github.com/TAK-NZ/CloudTAK/) repo.
As an example: 
```
../CloudTAK/scripts/etl/deploy-etl.sh Demo v1.0.0 --profile tak-nz-demo
```

### CloudTAK Configuration

When registering this ETL as a task in CloudTAK:

- Use the `<repo-name>.png` file in the main folder of this repository as the Task Logo
- Use the raw GitHub URL of this README.md file as the Task Markdown Readme URL

This will ensure proper visual identification and documentation for the task in the CloudTAK interface.

### Capabilities Manifest

`capabilities.json` in the root of this repository declares what the task needs from CloudTAK:

- Compute: 1024 MB memory and a 120 second timeout
- Permissions: `feature:submit` (required), as the task only calls `submit()` to post earthquake points
- Invocations: incoming `schedule` only, defaulting to `rate(2 minutes)`

The manifest is validated against `StaticCapabilitiesSchema` from `@tak-ps/etl` by `npm test`.

On version tags (and manual dispatch) the GitHub workflow builds the image with `docker buildx` and embeds the manifest as the
`com.cloudtak.capabilities` OCI annotation, so CloudTAK can read it directly from ECR. The annotation requires the
`docker-container` builder provided by `docker/setup-buildx-action`. To inspect a pushed image:

```sh
docker buildx imagetools inspect <ecr-uri>:<tag> --raw | jq .annotations
```

The `cloudtak-etl` CLI from `@tak-ps/etl` is intentionally not used for the build, as it pushes to an ECR repository
naming scheme that differs from the one used by TAK.NZ.

## Development

TAK.NZ provided Lambda ETLs are currently all written in [NodeJS](https://nodejs.org/en) through the use of a AWS Lambda optimized
Docker container. Documentation for the Dockerfile can be found in the [AWS Help Center](https://docs.aws.amazon.com/lambda/latest/dg/images-create.html)

```sh
npm install
```

Run `npm run lint`, `npm run build` and `npm test` before opening a PR.

Add a .env file in the root directory that gives the ETL script the necessary variables to communicate with a local ETL server.
When the ETL is deployed the `ETL_API` and `ETL_LAYER` variables will be provided by the Lambda Environment

```json
{
    "ETL_API": "http://localhost:5001",
    "ETL_LAYER": "19"
}
```

To run the task, ensure the local [CloudTAK](https://github.com/TAK-NZ/CloudTAK/) server is running and then run with typescript runtime
or build to JS and run natively with node

```
ts-node task.ts
```

```
npm run build
cp .env dist/
node dist/task.js
```

## License

TAK.NZ is distributed under [AGPL-3.0-only](LICENSE)\
Copyright (C) 2025-2027 - Christian Elsen, Team Awareness Kit New Zealand (TAK.NZ)