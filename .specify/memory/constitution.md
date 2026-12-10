<!--
Sync Impact Report
- Version change: template -> 1.0.0
- Added principles: I-V (initial ratification)
- Added sections: Technology & Security Constraints, Development Workflow
- Templates requiring updates: none (plan/spec/tasks templates reference the constitution generically)
-->

# 01cloud-jobs Constitution

## Core Principles

### I. Controller Correctness First
01cloud-jobs is a Kubernetes controller. All cluster interaction MUST go through
client-go informers, listers and work queues; polling the API server directly is
not allowed. Reconcile handlers MUST be idempotent and safe to retry, and failed
items MUST be requeued with rate limiting, never dropped silently. Shutdown MUST be
graceful on SIGTERM/SIGINT.

### II. Test What You Change
New or changed behavior MUST ship with Go tests (`go test ./...`). Controller logic
SHOULD be tested against fake clientsets (`k8s.io/client-go/kubernetes/fake`) and
external services (Firestore/Datastore, the 01cloud API) MUST sit behind interfaces
so they can be faked. A bug fix starts with a test that reproduces it.

### III. Secure by Default
Secrets and credentials (`API_SECRET`, GCP credentials, kubeconfig) MUST come from
the environment or mounted files and MUST NOT be committed, logged or embedded in
images. The container MUST run as a non-root user. Pre-commit security hooks
(gitleaks, trivy) MUST pass before merge. RBAC requested by the controller MUST be
the minimum needed.

### IV. Observability
Logging uses `klog/v2` with meaningful levels; errors MUST be logged with enough
context (namespace, job/pod name) to act on. Log shipping failures MUST be visible,
not swallowed.

### V. Simplicity and Minimal Dependencies
Prefer the standard library and existing dependencies. A new module dependency
MUST be justified in the plan. Keep the binary small and the runtime footprint low;
no speculative abstractions (YAGNI).

## Technology & Security Constraints

- Language: Go, pinned to the latest stable release in `go.mod` and the `Dockerfile`
  (currently Go 1.27.5). Go has no LTS line: only the two newest minor releases get
  security fixes, so the toolchain MUST be kept within that window.
- Kubernetes libraries (`k8s.io/api`, `apimachinery`, `client-go`) MUST be kept on
  matching versions.
- Storage target: Google Cloud Firestore/Datastore.
- Code MUST pass `gofmt`, `go vet` and `go build ./...`.

## Development Workflow

- Features follow Spec Kit: `/speckit-specify` -> (`/speckit-clarify`) -> `/speckit-plan`
  -> `/speckit-tasks` -> `/speckit-implement` -> `/speckit-converge`. Specs live in
  `specs/NNN-feature-name/` and are committed with the code.
- Commits follow Conventional Commits (enforced by commitlint).
- Changes land via pull request with at least one review; CI and pre-commit checks
  MUST be green.

## Governance

This constitution supersedes other practice documents where they conflict. Every
plan produced by `/speckit-plan` MUST include a Constitution Check; deviations MUST be
justified in the plan's Complexity Tracking section. Amendments are made with
`/speckit-constitution`, versioned with semantic versioning (MAJOR: principle
removed or redefined; MINOR: principle or section added; PATCH: wording), and
reviewed like any other change. See `README.md` and `CONTRIBUTING.md` for runtime
development guidance.

**Version**: 1.0.0 | **Ratified**: 2026-12-10 | **Last Amended**: 2026-12-10
