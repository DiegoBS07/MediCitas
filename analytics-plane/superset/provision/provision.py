"""Idempotent provisioning of Superset for the MediCitas analytics plane (decision D08.5).

Executed by the superset-init one-shot (bootstrap/superset/superset-init.sh) after
``superset db upgrade`` and ``superset init``, inside the Superset application context, so it uses
the same models and security manager as the web application. Every step converges to the state
described by the environment and can run any number of times.

Steps:
  * Etapa 2 (base): administrator reserved for the evaluator and the "MediCitas Warehouse"
    connection to the Spark Thrift Server (``allow_dml=false``, hidden from SQL Lab).
  * Etapa 9 adds, as further steps: clinic roles, clinic accounts, the pipeline service account
    and the RLS rules over every exposed dataset (decisions D09.2 and D09.3).
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from typing import Protocol

logger = logging.getLogger("medicitas.superset.provision")

WAREHOUSE_DATABASE_NAME = "MediCitas Warehouse"
ADMIN_ROLE_NAME = "Admin"


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} must be set for the Superset provisioning")
    return value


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


def build_steps(settings: ProvisionSettings) -> list[ProvisionStep]:
    """Composition root: wires each step to the Superset objects it needs."""
    from superset import db, security_manager
    from superset.models.core import Database

    return [
        AdministratorStep(security_manager, settings.admin_username, settings.admin_password),
        WarehouseConnectionStep(db.session, Database, WAREHOUSE_DATABASE_NAME, settings.warehouse_uri),
    ]


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="[provision] %(message)s")
    settings = ProvisionSettings.from_environment()

    from superset.app import create_app

    app = create_app()
    with app.app_context():
        for step in build_steps(settings):
            logger.info("applying %s", step.description)
            step.apply()
    logger.info("done")


if __name__ == "__main__":
    main()
