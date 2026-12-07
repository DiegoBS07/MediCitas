# Declaration of AI use

## 1. Tool

| Item | Value |
|---|---|
| Tool | Claude Code (Anthropic), agentic coding assistant running in the team's terminal with access to the repository and the local Docker stack |
| Model | Claude Opus (Anthropic) |
| Period | The whole project (November 2026) |
| Access granted | Read/write in the working copy; run commands (npm, Docker Compose, psql inside the containers); **NO** Git commits, pushes or pull requests (explicit team rule: the team versions and pushes every change themselves.). **NO** design decisions. **NO** code generation without explicit approval.|

## 2. How the work was organized

1. **The team wrote the master prompt:** The master prompt included: architecture planes, required technologies, phased work with approval gates, rules (ESM, English artifacts, never ask for or write secrets, never print tokens, manual actions requested and confirmed).
2. **Approval gates:** The work was split into phases. At the end of each phase the assistant delivered a report (files, risks, commands, results) and stopped until a team member explicitly authorized the next one.
3. **Commits:** Every commit in the history was made by a team member after reviewing the work. The assistant only proposed lists of commits.
4. **Manual actions:** (starting Docker Desktop, approvals, commits) were requested from the team and confirmed before continuing.

## 3. What the assistant produced

* Source code of the shared plane (kernel, observability, identity, messaging, cache, runtime) and of the eight services; database bootstrap, migrations and seeds; the Keycloak realm generator.
* Tests: unit, and integration against the running containers.
* Documentation: the README, the data model and dictionary, seed data, index justification, multi-tenancy comparison, cache report, the DBML sources of the ER diagrams, the demo script, and part of this declaration's factual sections.
* Evidence tools and the measurements they produced.

## 4. What the team produced or decided

* The master prompt and its rules (It contains the whole context, design, infrostructures, modules, services, and the development process); the system architecture diagram (`docs/architecture/System Architecture MediCitas.excalidraw` / `.png`); the initial repository structure and the first placeholder Dockerfiles.
* Approval of every phase, every Design Processing decision, and of the deviations reported by the assistant.
* Dockerfiles with images corresponding each of the services, the gateway and the database; the `docker-compose.yml` file to run the whole project.
* All Git history (commit granularity and messages).
* Refactoring of the overall docuementation, the README, the data model and dictionary, the seed data, the index justification, the multi-tenancy comparison, the cache report, and the demo script.
* Verification of compliance with functional requirements, non-functional requirements, and the acceptance criteria of the project.

---

## Stage 2: analytics layer

Declaration of the Stage 2 increment (branch `OLAP`): batch extraction, PySpark ETL, Airflow, a warehouse catalogued in Hive Metastore, and Superset. The subsections marked *[to be completed by the team]* are written and signed by the team members.

### 1. Tool

| Item | Value |
|---|---|
| Tool | Claude Code (Anthropic), coding assistant working on the local copy of the repository and on the team's local Docker stack |
| Model | Claude Opus (Anthropic) |
| Period | The whole development of the analytics layer (December 2026) |
| Access granted | Read/write in the working copy of the `OLAP` branch; run commands (Docker Compose, pytest and tools inside the containers); use of the built-in browser to review Airflow and Superset on `localhost` with the development accounts of `.env.example`. **NO** commits, pushes or pull requests: the team versioned the whole history. **NO** design decisions of its own: the team approved every decision |

### 2. How the work was organized

1. **Architecture decision approved before any code.** The assistant drafted a decision document with alternatives, benefits, challenges and risks for each topic; the team reviewed it, requested changes (for example, the 8 GB memory profile, identifying Stage 1 by commit, leaving the OLTP documentation untouched) and approved it. No code was written without that approval.
2. **Staged plan with status.** From the approved decision, a detailed plan with technical contracts, steps and acceptance criteria was drafted; the team approved it, and from then on only the status of each stage and the exact point where the work stood were updated.
3. **Approval gates.** At the end of each stage, the assistant ran its acceptance criteria, reported files, results and a proposed commit message, and stopped. The team reviewed the work, made the commit and authorized the next stage.
4. **New decisions.** Every choice not covered by the approved decision was put to the team before being implemented (for example: invalidating the Superset cache by updating the datasets, because `cachekey/invalidate` does not work in 5.0.0; the double gate check in the views; adding the partition predicate to the indicator queries rather than to Superset).

### 3. What the assistant produced

* Code of the analytics plane: the `medicitas_analytics` package (extraction, staging, data quality, dimensions, facts, publication, orchestration, performance generator, traceability-matrix tool), the DAG, the catalog DDL, the indicator queries, the Superset provisioning and dashboard export, the Dockerfiles and the analytics part of `docker-compose.yml`, the OLTP migrations for extraction, and the control-database migration.
* Unit, integration and acceptance tests (pytest), the control data set with its hand-derived expected values (`analytics-plane/tests/expected/`), and the optimization experiment.
* The documentation in `docs/analytics/`, based on the approved decision and on the code.
* The measurements and the evidence: JUnit reports, the generated matrix, the experiment results and the pipeline logs.

### 4. What the team produced or decided

*[to be completed by the team]*

* Selection and approval of every architecture decision and of every deviation reported by the assistant.
* Cross-review of the control set's expected values by a member other than their author.
* Review of the code and of the documentation; every commit and commit message in the history.
* *[other parts done by the team]*

### 5. Verifications performed by the group

*[to be completed by the team]* Verifiable facts that can be cited:

* The whole test suite was run in a container against the full stack; the [matrix](analytics/testing.md) is generated from those reports and fails if a requirement has no passing test.
* The Stage 1 Vitest suite was run again after every change to the OLTP or to the compose file.
* The control set's expected values were derived without using the ETL and recomputed with an independent script before running the pipeline.
* The stack was started from empty volumes and walked end to end: an OLTP operation → its indicator in Superset, the dashboard and its filters with a clinic account, the DAG, a repetition without duplicates, and the recovery of an interrupted publication.
* *[manual reviews by the team: what each member reviewed and how]*

### 6. Responsibility

*[to be completed by the team]* Each member can explain and defend the parts of the system under their responsibility, the alternatives that were discarded and the evidence that supports each choice.
