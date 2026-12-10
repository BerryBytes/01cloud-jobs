# 01cloud-jobs (PodLogWatcher)

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Go Report Card](https://goreportcard.com/badge/github.com/berrybytes/01cloud-jobs)](https://goreportcard.com/report/github.com/berrybytes/01cloud-jobs)
[![Security Scan](https://github.com/berrybytes/01cloud-jobs/actions/workflows/security.yml/badge.svg)](https://github.com/berrybytes/01cloud-jobs/actions/workflows/security.yml)

**01cloud-jobs**, also known as `PodLogWatcher`, is a lightweight Kubernetes controller written in Go that watches logs from jobs running inside a Kubernetes cluster and securely ships them to Google Cloud Datastore.

This project exists to streamline container log management — ensuring job logs are persistently stored, structured, and easily searchable for troubleshooting and auditing short-lived workloads.

---

## Table of Contents

- [Features](#features)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Running Locally](#running-locally)
- [Deployment](#deployment)
- [Spec-Driven Development](#spec-driven-development)
- [Contributing](#contributing)
- [Security](#security)
- [License](#license)

---

## Features

- **Automated Log Shipping** — Continuously monitors pods and automatically pushes logs to GCP Datastore.
- **Dynamic Configuration** — Connects to Kubernetes clusters whether running in-cluster or externally via `.kube/config`.
- **Lightweight Runtime** — Packaged as a minimal Docker image with low operational overhead.
- **Security-First** — Integrates pre-commit tooling (`trivy`, `gitleaks`) to enforce security best practices from day one.

---

## Prerequisites

Before running `01cloud-jobs`, ensure the following are in place:

- **Go 1.27.5+**
- **Google Cloud Platform (GCP)** — A GCP project with Datastore access configured.
- **Kubernetes Environment** — A local or remote kubeconfig, or in-cluster service account credentials.

### Required Environment Variables

```bash
export GCLOUD_PROJECT="YOUR_PROJECT_NAME"
export GCLOUD_NAMESPACE="YOUR_NAMESPACE"
```

> **Note:** If running locally, authenticate with GCP using:
> ```bash
> gcloud auth application-default login
> ```

---

## Installation

Clone the repository and build the binary:

```bash
git clone https://github.com/berrybytes/01cloud-jobs.git
cd 01cloud-jobs
go build -o 01cloud-jobs .
```

The compiled binary will be output as `01cloud-jobs`.

---

## Running Locally

### Outside the Cluster

Provide your kubeconfig path explicitly:

```bash
./01cloud-jobs --kubeconfig=$HOME/.kube/config
```

> **GKE:** client-go no longer bundles the GCP auth plugin. For GKE kubeconfigs, install
> [`gke-gcloud-auth-plugin`](https://cloud.google.com/kubernetes-engine/docs/how-to/cluster-access-for-kubectl#install_plugin)
> (`gcloud components install gke-gcloud-auth-plugin`).

### Inside the Cluster

When running inside a Kubernetes pod (using in-cluster service account tokens), the `--kubeconfig` flag can be omitted:

```bash
./01cloud-jobs
```

---

## Deployment

### 1. Build the Container Image

```bash
docker build -t ghcr.io/<your-org>/01cloud-jobs:latest .
```

### 2. Push the Image

```bash
docker push ghcr.io/<your-org>/01cloud-jobs:latest
```

### 3. Deploy to Kubernetes

Apply your GCP credentials secret and Deployment manifest:

```bash
kubectl apply -f path/to/your-secrets.yaml
kubectl apply -f path/to/your-deployment.yaml
```

> Your secrets manifest should expose `GCLOUD_PROJECT` and `GCLOUD_NAMESPACE` as environment variables, along with any GCP service account credentials required for Datastore access.

---

## Spec-Driven Development

This project uses [GitHub Spec Kit](https://github.com/github/spec-kit) with Claude Code. Project principles live in `.specify/memory/constitution.md`, and each feature gets a folder under `specs/`.

```bash
uv tool install specify-cli   # once per machine
claude                        # start Claude Code in the repo root
```

Then, in Claude Code: `/speckit-specify` → `/speckit-plan` → `/speckit-tasks` → `/speckit-implement` → `/speckit-converge` (optional: `/speckit-clarify`, `/speckit-checklist`, `/speckit-analyze`).

---

## Contributing

Contributions are welcome! Please read the [Contributing Guidelines](CONTRIBUTING.md) before submitting a pull request. By participating in this project, you agree to abide by its terms.

If you have an idea, found a bug, or want to improve the project:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/your-feature`)
3. Commit your changes (`git commit -m 'Add your feature'`)
4. Push to your branch (`git push origin feature/your-feature`)
5. Open a Pull Request

---

## Security

If you discover a security vulnerability, please do **not** open a public issue. Instead, refer to our [Security Policy](SECURITY.md) for responsible disclosure instructions.

---

## License

This project is licensed under the [Apache 2.0 License](LICENSE).

Copyright © 2026 BerryBytes and 01cloud-jobs contributors.
