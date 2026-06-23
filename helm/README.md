# helm — Helm Charts

The **helm** directory contains [Helm](https://helm.sh/) charts that package
Distributed TaskFlow for templated, environment-aware deployments to Kubernetes.

## Contents (planned)

- An umbrella chart composing all platform services.
- Subcharts (or a values-driven chart) for api, consumer, workers, and frontend.
- Per-environment `values-*.yaml` overrides (dev / staging / prod).
- Templated config, secrets references, autoscaling, and resource limits.

## Usage

Install or upgrade a release with `helm upgrade --install`, supplying the
appropriate environment values file. Charts are designed to layer cleanly over
the resources also expressed in [`../k8s`](../k8s).
