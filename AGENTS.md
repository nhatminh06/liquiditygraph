# LiquidityGraph agent instructions

These instructions apply to every coding agent in this repository. Read the linked sources of truth before changing the project.

## Project identity

Build a reproducible financial risk intelligence and MLOps platform, with systems engineering and infrastructure qualification before scale claims. Preserve the three-module course requirements in the [matrix](docs/ROADMAP.md). Keep public financial observations, synthetic transactions and simulated exposure relationships distinct; never present simulations as authentic interbank data or unverified labels as ground truth. Follow the [architecture](docs/ARCHITECTURE.md).

## Resource constraints

- Plan for a 16 GB RAM host with approximately 70 GB free storage. Check current capacity before heavy work.
- Cap aggregate container memory at 8 GB and project-attributable local storage at 40 GB. Target at least 30 GB free disk; stop resource-intensive operations below 25 GB.
- Run only one heavy infrastructure profile at a time. Never deploy the full stack or generate a 100+ GB dataset locally.
- Reassess these limits only after explicit owner approval. See the [resource budget](docs/ARCHITECTURE.md).

## Engineering skills

Discover installed skills before execution. Use Ponytail to prevent overengineering; relevant Superpowers skills for planning, TDD, debugging and verification; Graphify when repository dependency relationships merit analysis; Context7 for version-specific documentation; Trail of Bits for security-sensitive changes; and Diagram Design for architecture documentation when available. Report unavailable skills. Record actual invocations, findings and resulting decisions in the execution report; preserve durable evidence in the canonical docs when needed.

## Engineering standards

Prefer simple, maintainable and reproducible implementations. Pin qualified dependencies and container images to immutable versions or digests. Require automated tests and Python coverage strictly above 80%. Never bypass security or acceptance gates, fabricate benchmarks or qualification evidence, or conflate implemented, tested, qualified and deployed states. Use the [qualification plan](docs/ARCHITECTURE.md) before declaring compatibility.

## Git and GitOps

Use feature branches, pull requests and atomic, descriptive commits. GitHub Actions handles CI; Argo CD reconciles approved GitOps state for CD. Require manual deployment promotion. Never push, merge, provision cloud resources, activate billing, force-push or perform destructive Git operations without authorization.

## Host protection

Protect existing SCReAM research and CogniFlow resources. Never run global Docker pruning or delete unrelated containers, images, volumes or networks. Never modify host configuration without authorization. Do not expose credentials or commit secrets.

## Milestone execution

Read the requirements and milestones in the [roadmap](docs/ROADMAP.md), plus decisions and qualification plan in [architecture](docs/ARCHITECTURE.md), before implementation. Execute only the authorized milestone. Verify its acceptance criteria before declaring PASS. Record blockers, deviations, resource use and reproducible evidence; update milestone documentation after execution. Stop at the authorized milestone boundary.

## Sources of truth

The [roadmap](docs/ROADMAP.md) holds requirements, milestones, progress and blockers. The [architecture](docs/ARCHITECTURE.md) holds diagrams, decisions, qualification plans and budgets. Update the relevant source when decisions change.

## Mandatory minimalism

Apply Ponytail throughout. Before creating a file, ask whether it serves a current functional requirement, whether its content belongs in an existing file, and whether it is needed for execution, testing, reproducibility or course submission. Do not create empty directories, placeholder modules, `.gitkeep` files, per-milestone or per-ADR documents, redundant reports, unused configuration, speculative interfaces or microservices. Do not commit Graphify artifacts by default or add dependencies without a concrete implementation requirement. Create source directories, tests, manifests, Makefiles, infrastructure configuration and CI workflows only when their implementation begins. Return routine audits, skill usage and verification in execution reports; version essential reproducibility evidence when required.
