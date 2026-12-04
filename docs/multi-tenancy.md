# Multi-tenancy: strategies compared and the decision

| Criterion | 1. Schema/database per tenant | 2. Discriminator column (`tenant_id`) | 3. Discriminator + Row-Level Security |
|---|---|---|---|
| Isolation strength | Physical separation | Depends on **every** query filtering by tenant | Application filter **and** an engine-enforced policy |
| Onboarding a clinic (RF1) | DDL per tenant | One `INSERT` | One `INSERT` |
| Migrations | N copies to keep in sync | One schema per service | One schema per service plus policies |
| Connection pooling | Pool or `search_path` per tenant (leak risk if not reset) | Single pool | Single pool; context set per transaction |
| Performance | No per-query overhead | No overhead | Small: one leakproof predicate, served by indexes leading with `tenant_id` |
| A forgotten filter | Cannot leak | **Leaks every tenant** | Returns only the current tenant; no context → zero rows |

**Decision: strategy 3.** Every tenant-scoped table has `tenant_id NOT NULL`, composite foreign keys and unique constraints include it, and forced RLS policies compare it with `app.tenant_id`, set per transaction with `set_config(…, true)` from the **validated token** (never from the request). Runtime database roles own nothing and cannot bypass RLS. Schema-per-tenant was rejected for its onboarding DDL and N-fold migrations; the discriminator alone was rejected because one forgotten predicate exposes every clinic.

**Module 2 — measured on the same queries** (`npm run bench:tenancy`, 100 runs, seed and ×23 history, full report in [`data/multi-tenancy-comparison.md`](data/multi-tenancy-comparison.md)):

| | Discriminator only | RLS only | Both (production) |
|---|---|---|---|
| Plans and indexes | same | same | same |
| RF7 availability (exec / planning, ms) | 0.22 / 1.16 | 0.24 / 1.70 | 0.27 / 1.73 |
| Buggy query without the tenant filter | **62,725 rows from 20 tenants** | 20,954 rows, 1 tenant | 20,954 rows, 1 tenant |
| No tenant context | — | 0 rows | 0 rows |

RLS costs ≈ 0.5 ms of planning on the most complex query and less than 0.1 ms of execution, and turns a forgotten filter from a cross-clinic leak into a tenant-scoped result.

## Identity and clinic (delegated identity)

* **Realm.** `medicitas`, imported at startup from `shared-plane/identity/keycloak/realm-medicitas.json` (secrets injected from `.env`). Realm roles `platform_admin`, `clinic_admin`, `receptionist`, `health_professional`, exactly one per user. Clients: `medicitas-api` (the token audience), `medicitas-cli` (password grant, local evaluation only) and `medicitas-provisioner` (service account of the two provisioning sagas, user management only, no realm administration).
* **How an identity is tied to its clinic.** The clinic is a user attribute `tenant_id`, editable only by administrators in the realm's user profile. The RF1/RF2 sagas set it from the caller's validated context, never from the request body, and a protocol mapper emits it as the `tenant_id` claim. The platform administrator has none, and no role in the application databases.
* **Validation.** The gateway and every service check the signature against the realm public keys (JWKS, RS256), the issuer, the audience and the expiry, and reject inconsistent claims (a clinic role without `tenant_id`, a platform administrator with one, two roles). Roles are then translated into domain permissions.
* **Deactivation.** A deactivated user is disabled in Keycloak and its sessions are revoked; an access token already issued stays valid for at most its 5-minute lifetime, an accepted window.

| Alternative | Why rejected |
|---|---|
| Keycloak Organizations | A user may belong to several organizations; "exactly one clinic" would need extra rules |
| One realm per clinic | Onboarding would create realms, and the services would have to trust one issuer per clinic |
| Clinic taken from group membership | Group paths are mutable and a user can be in several groups |
| Clinic sent by the client | Violates I5 |
| Look the clinic up in user-management on every request | A remote call per request, while the signed claim already carries it |
