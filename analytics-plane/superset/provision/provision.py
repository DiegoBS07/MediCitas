"""Idempotent provisioning of Superset for the MediCitas analytics plane (decision D08.5).

Executed by the superset-init one-shot (bootstrap/superset/superset-init.sh) after
``superset db upgrade`` and ``superset init``, inside the Superset application context, so it uses
the same models and security manager as the web application. Every step converges to the state
described by the environment and can run any number of times.

Phases (``superset-init`` runs ``base``, imports the dashboard bundle, then runs ``access``):

  * ``base`` (Etapa 2): administrator reserved for the evaluator and the "MediCitas Warehouse"
    connection to the Spark Thrift Server (``allow_dml=false``, hidden from SQL Lab).
  * ``access`` (Etapa 9, decisions D09.2 and D09.3), once the bundle created the datasets:
      - ``clinic_viewer``: the minimal role of a clinic account — read the "Indicadores de citas"
        dashboard and its charts (chart data API), its native filters, and ONLY the datasets
        ``v_appointment_analytics`` and ``v_load_status``; no SQL Lab, no editing, no CSV or export,
        no explore, no ``v_pipeline_operations`` and no base table;
      - one role ``clinic_<slug>`` per seed clinic (``clinics.json``) carrying a *Regular* RLS rule
        ``tenant_id = '<uuid>'`` on EVERY exposed dataset, and one account ``admin.<slug>`` with
        ``clinic_viewer`` + ``clinic_<slug>`` (password ``SUPERSET_CLINIC_USER_PASSWORD``);
      - the pipeline service account (``SUPERSET_PIPELINE_USERNAME``): only ``can_read``/``can_write``
        on Dataset plus access to the exposed datasets, which it co-owns, so it can invalidate their
        cache with ``PUT /api/v1/dataset/{id}`` (developers' decision, Etapa 0) and nothing else.
    The permissions of these roles are set exactly (anything else is removed) on every run.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

logger = logging.getLogger("medicitas.superset.provision")

WAREHOUSE_DATABASE_NAME = "MediCitas Warehouse"
WAREHOUSE_SCHEMA = "medicitas_dw"
ADMIN_ROLE_NAME = "Admin"
CLINIC_VIEWER_ROLE = "clinic_viewer"
PIPELINE_ROLE = "pipeline_cache_invalidation"
CLINICS_FILE = Path(__file__).with_name("clinics.json")

# Datasets of the bundle (step 9.2). Clinics read the first two; the RLS covers all three.
CLINIC_DATASETS = ("v_appointment_analytics", "v_load_status")
EXPOSED_DATASETS = (*CLINIC_DATASETS, "v_pipeline_operations")

# D09.3: everything a clinic account needs to see its dashboard, and nothing more.
CLINIC_VIEWER_PERMISSIONS: tuple[tuple[str, str], ...] = (
    ("can_read", "Dashboard"),
    ("can_read", "Chart"),                               # chart data API (/api/v1/chart/data)
    ("can_dashboard", "Superset"),                       # the dashboard page
    ("can_read", "DashboardFilterStateRestApi"),         # native filter state of the page
    ("can_write", "DashboardFilterStateRestApi"),
    ("can_time_range", "Api"),                           # period filter
    ("can_log", "Superset"),
    ("can_get", "MenuApi"),
    ("menu_access", "Dashboards"),
)
# Developers' decision, Etapa 0: cache invalidation by updating each exposed dataset.
PIPELINE_PERMISSIONS: tuple[tuple[str, str], ...] = (
    ("can_read", "Dataset"),
    ("can_write", "Dataset"),
    ("can_read", "SecurityRestApi"),  # CSRF token for the PUT (FAB's security API is otherwise off)
)


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} must be set for the Superset provisioning")
    return value


@dataclass(frozen=True)
class Clinic:
    slug: str
    tenant_id: str
    name: str

    @property
    def role(self) -> str:
        return f"clinic_{self.slug}"

    @property
    def username(self) -> str:
        return f"admin.{self.slug}"


@dataclass(frozen=True)
class ProvisionSettings:
    """Desired state, read once from the environment (secrets never live in the repository)."""

    admin_username: str
    admin_password: str
    warehouse_uri: str

    @classmethod
    def from_environment(cls) -> ProvisionSettings:
        return cls(
            admin_username=_required("SUPERSET_ADMIN_USERNAME"),
            admin_password=_required("SUPERSET_ADMIN_PASSWORD"),
            warehouse_uri=_required("SUPERSET_WAREHOUSE_URI"),
        )


@dataclass(frozen=True)
class AccessSettings:
    clinic_password: str
    pipeline_username: str
    pipeline_password: str
    clinics: tuple[Clinic, ...]

    @classmethod
    def from_environment(cls, clinics_file: Path = CLINICS_FILE) -> AccessSettings:
        data = json.loads(clinics_file.read_text("utf-8"))
        return cls(
            clinic_password=_required("SUPERSET_CLINIC_USER_PASSWORD"),
            pipeline_username=_required("SUPERSET_PIPELINE_USERNAME"),
            pipeline_password=_required("SUPERSET_PIPELINE_PASSWORD"),
            clinics=tuple(Clinic(**clinic) for clinic in data["clinics"]),
        )


class ProvisionStep(Protocol):
    """One idempotent unit of the provisioning: compares the current state with the desired one
    and applies only the difference."""

    description: str

    def apply(self) -> None: ...


class AdministratorStep:
    """Ensures the evaluator's administrator exists with the Admin role and the password of .env."""

    description = "administrator account"

    def __init__(self, security_manager, username: str, password: str) -> None:
        self._security_manager = security_manager
        self._username = username
        self._password = password

    def apply(self) -> None:
        admin_role = self._security_manager.find_role(ADMIN_ROLE_NAME)
        if admin_role is None:
            raise RuntimeError("Role Admin not found: superset init must run before provisioning")

        user = self._security_manager.find_user(username=self._username)
        if user is None:
            created = self._security_manager.add_user(
                username=self._username,
                first_name="Admin",
                last_name="Evaluador",
                email=f"{self._username}@medicitas.local",
                role=admin_role,
                password=self._password,
            )
            if not created:
                raise RuntimeError(f"Superset could not create the administrator {self._username}")
            logger.info("created administrator %s", self._username)
            return

        # Re-applied on every run so a password change in .env takes effect.
        self._security_manager.reset_password(user.id, self._password)
        if admin_role not in user.roles:
            user.roles.append(admin_role)
            self._security_manager.update_user(user)
        logger.info("administrator %s already exists: password and role re-applied", self._username)


class WarehouseConnectionStep:
    """Ensures the read-only "MediCitas Warehouse" connection to the Spark Thrift Server.

    Spark SQL is reached through the HiveServer2 protocol (PyHive, ``hive://``). The connection
    never allows DML, CTAS/CVAS, uploads or asynchronous queries, and is not exposed in SQL Lab.
    Superset registers its database_access permission on insert (after_insert listener of the
    Database model), which Etapa 9 grants to the clinic roles.
    """

    description = "warehouse connection"

    def __init__(self, session, database_model, name: str, uri: str) -> None:
        self._session = session
        self._database_model = database_model
        self._name = name
        self._uri = uri

    def apply(self) -> None:
        database = (
            self._session.query(self._database_model)
            .filter_by(database_name=self._name)
            .one_or_none()
        )
        created = database is None
        if created:
            database = self._database_model(database_name=self._name)
            self._session.add(database)

        database.set_sqlalchemy_uri(self._uri)
        database.allow_dml = False
        database.expose_in_sqllab = False
        database.allow_run_async = False
        database.allow_ctas = False
        database.allow_cvas = False
        database.allow_file_upload = False
        database.impersonate_user = False
        self._session.commit()
        logger.info("%s connection %r", "created" if created else "updated", self._name)


class ExposedDatasets:
    """The bundle's datasets on the warehouse connection, by table name."""

    def __init__(self, session, table_model, database_model) -> None:
        self._session = session
        self._table_model = table_model
        self._database_model = database_model

    def get(self, names) -> list:
        database = self._session.query(self._database_model).filter_by(database_name=WAREHOUSE_DATABASE_NAME).one()
        found = {table.table_name: table for table in self._session.query(self._table_model).filter(
            self._table_model.database_id == database.id, self._table_model.schema == WAREHOUSE_SCHEMA,
            self._table_model.table_name.in_(list(names)))}
        missing = sorted(set(names) - set(found))
        if missing:
            raise RuntimeError(f"datasets {missing} not found: the dashboard bundle must be imported first")
        return [found[name] for name in names]


class RoleStep:
    """Creates a role and sets its permissions EXACTLY: the listed (permission, view) pairs plus
    ``datasource_access`` on the given datasets. Anything else the role had is removed."""

    def __init__(self, session, security_manager, name: str, permissions, datasets) -> None:
        self._session = session
        self._sm = security_manager
        self._name = name
        self._permissions = tuple(permissions)
        self._datasets = datasets
        self.description = f"role {name}"

    def apply(self) -> None:
        role = self._sm.find_role(self._name) or self._sm.add_role(self._name)
        wanted = []
        for permission, view in self._permissions:
            pvm = self._sm.find_permission_view_menu(permission, view)
            if pvm is None:
                raise RuntimeError(f"permission {permission} on {view} does not exist in this Superset")
            wanted.append(pvm)
        for dataset in self._datasets():
            wanted.append(self._sm.add_permission_view_menu("datasource_access", dataset.get_perm()))
        role.permissions = wanted
        self._session.commit()
        logger.info("role %s: %d permissions", self._name, len(wanted))


class UserStep:
    """An account with exactly the given roles and the password of .env."""

    def __init__(self, session, security_manager, username: str, password: str, roles, first: str, last: str) -> None:
        self._session = session
        self._sm = security_manager
        self._username = username
        self._password = password
        self._roles = tuple(roles)
        self._names = (first, last)
        self.description = f"account {username}"

    def apply(self) -> None:
        roles = [self._sm.find_role(name) for name in self._roles]
        if any(role is None for role in roles):
            raise RuntimeError(f"roles {self._roles} must exist before account {self._username}")
        user = self._sm.find_user(username=self._username)
        if user is None:
            user = self._sm.add_user(username=self._username, first_name=self._names[0], last_name=self._names[1],
                                     email=f"{self._username}@medicitas.local", role=roles[0],
                                     password=self._password)
            if not user:
                raise RuntimeError(f"Superset could not create the account {self._username}")
        else:
            self._sm.reset_password(user.id, self._password)
        user.roles = roles
        user.active = True
        self._session.commit()
        logger.info("account %s with roles %s", self._username, ", ".join(self._roles))


class RowLevelSecurityStep:
    """A *Regular* RLS rule ``tenant_id = '<uuid>'`` for one clinic role on every exposed dataset
    (D09.2): whatever a clinic account queries through those datasets, Superset adds the clause."""

    def __init__(self, session, filter_model, filter_type, security_manager, clinic: Clinic, datasets) -> None:
        self._session = session
        self._filter_model = filter_model
        self._filter_type = filter_type
        self._sm = security_manager
        self._clinic = clinic
        self._datasets = datasets
        self.description = f"RLS of {clinic.role}"

    def apply(self) -> None:
        name = f"rls_{self._clinic.slug}"
        rule = self._session.query(self._filter_model).filter_by(name=name).one_or_none()
        if rule is None:
            rule = self._filter_model(name=name)
            self._session.add(rule)
        rule.description = f"Solo filas de {self._clinic.name}"
        rule.filter_type = self._filter_type
        rule.clause = f"tenant_id = '{self._clinic.tenant_id}'"
        rule.group_key = None
        rule.roles = [self._sm.find_role(self._clinic.role)]
        rule.tables = list(self._datasets())
        self._session.commit()
        logger.info("RLS %s on %d datasets", name, len(rule.tables))


class DatasetOwnershipStep:
    """The pipeline account co-owns the exposed datasets: Superset only lets owners (or admins)
    update a dataset, and updating it is how the cache is invalidated."""

    description = "dataset owners"

    def __init__(self, session, security_manager, username: str, datasets) -> None:
        self._session = session
        self._sm = security_manager
        self._username = username
        self._datasets = datasets

    def apply(self) -> None:
        user = self._sm.find_user(username=self._username)
        for dataset in self._datasets():
            if user not in dataset.owners:
                dataset.owners.append(user)
        self._session.commit()
        logger.info("%s co-owns the exposed datasets", self._username)


def build_steps(settings: ProvisionSettings) -> list[ProvisionStep]:
    """Composition root of the ``base`` phase."""
    from superset import db, security_manager
    from superset.models.core import Database

    return [
        AdministratorStep(security_manager, settings.admin_username, settings.admin_password),
        WarehouseConnectionStep(db.session, Database, WAREHOUSE_DATABASE_NAME, settings.warehouse_uri),
    ]


def build_access_steps(settings: ProvisionSettings, access: AccessSettings) -> list[ProvisionStep]:
    """Composition root of the ``access`` phase (after the bundle import)."""
    from superset import db, security_manager
    from superset.connectors.sqla.models import RowLevelSecurityFilter, SqlaTable
    from superset.models.core import Database
    from superset.utils.core import RowLevelSecurityFilterType

    datasets = ExposedDatasets(db.session, SqlaTable, Database)
    steps: list[ProvisionStep] = [
        # Re-applied after the import, which may carry the connection settings of the bundle.
        WarehouseConnectionStep(db.session, Database, WAREHOUSE_DATABASE_NAME, settings.warehouse_uri),
        RoleStep(db.session, security_manager, CLINIC_VIEWER_ROLE, CLINIC_VIEWER_PERMISSIONS,
                 lambda: datasets.get(CLINIC_DATASETS)),
    ]
    for clinic in access.clinics:
        steps += [
            RoleStep(db.session, security_manager, clinic.role, (), lambda: []),
            RowLevelSecurityStep(db.session, RowLevelSecurityFilter, RowLevelSecurityFilterType.REGULAR,
                                 security_manager, clinic, lambda: datasets.get(EXPOSED_DATASETS)),
            UserStep(db.session, security_manager, clinic.username, access.clinic_password,
                     (CLINIC_VIEWER_ROLE, clinic.role), "Administración", clinic.name),
        ]
    steps += [
        RoleStep(db.session, security_manager, PIPELINE_ROLE, PIPELINE_PERMISSIONS,
                 lambda: datasets.get(EXPOSED_DATASETS)),
        UserStep(db.session, security_manager, access.pipeline_username, access.pipeline_password,
                 (PIPELINE_ROLE,), "Pipeline", "MediCitas"),
        DatasetOwnershipStep(db.session, security_manager, access.pipeline_username,
                             lambda: datasets.get(EXPOSED_DATASETS)),
    ]
    return steps


def main() -> None:
    parser = argparse.ArgumentParser(description="Idempotent Superset provisioning (D08.5)")
    parser.add_argument("--phase", choices=("base", "access"), default="base")
    phase = parser.parse_args().phase
    logging.basicConfig(level=logging.INFO, format="[provision] %(message)s")
    settings = ProvisionSettings.from_environment()
    access = AccessSettings.from_environment() if phase == "access" else None

    from superset.app import create_app

    app = create_app()
    with app.app_context():
        steps = build_steps(settings) if access is None else build_access_steps(settings, access)
        for step in steps:
            logger.info("applying %s", step.description)
            step.apply()
    logger.info("done (%s)", phase)


if __name__ == "__main__":
    main()
