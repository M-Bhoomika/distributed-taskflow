# Infrastructure — Terraform IaC

The **Infrastructure** directory holds [Terraform](https://www.terraform.io/)
configuration that provisions the cloud resources Distributed TaskFlow runs on.

## Responsibilities

- Provision managed compute (e.g. a Kubernetes cluster) and networking.
- Provision managed data stores (PostgreSQL, Redis, Kafka) where applicable.
- Manage IAM, secrets backends, and observability infrastructure.
- Keep environments (dev / staging / prod) reproducible and version-controlled.

## Key Technologies

- Terraform (HCL)
- Remote state backend with locking
- Per-environment workspaces / variable files

## Usage

Initialize, plan, and apply with the standard Terraform workflow. Sensitive
values are supplied via `*.tfvars` files or a secrets backend and are **never**
committed (see the root `.gitignore`).
