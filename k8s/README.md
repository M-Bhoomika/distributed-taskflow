# k8s — Kubernetes Manifests

The **k8s** directory contains raw [Kubernetes](https://kubernetes.io/)
manifests for deploying Distributed TaskFlow's services and supporting
resources.

## Contents (planned)

- Deployments / StatefulSets for each service (api, consumer, workers, frontend).
- Services, Ingress, and NetworkPolicies.
- ConfigMaps and Secrets references.
- HorizontalPodAutoscalers for elastic worker scaling.
- Observability resources (ServiceMonitors, dashboards).

## Notes

These manifests are useful for direct `kubectl apply` workflows and for
inspecting the concrete resources. For templated, environment-aware deployments,
prefer the Helm charts in [`../helm`](../helm).
