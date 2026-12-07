"""Composition root shared by the publication jobs that run on the Thrift Server (publish, recover,
gc): no Spark application is started; every catalog statement goes through one HiveServer2 session."""

from __future__ import annotations

from dataclasses import dataclass

from medicitas_analytics.application.publication import PublicationGate, PublicationProtocol
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.infrastructure.catalog import MetastoreCatalog, ThriftSqlRunner
from medicitas_analytics.infrastructure.control import PublicationJournalRepository
from medicitas_analytics.infrastructure.faults import FaultInjector, NoOpFaultInjector


@dataclass(frozen=True)
class PublicationServices:
    runner: ThriftSqlRunner
    catalog: MetastoreCatalog
    journal: PublicationJournalRepository
    gate: PublicationGate
    protocol: PublicationProtocol


def publication_services(config: AnalyticsConfig, faults: FaultInjector | None = None) -> PublicationServices:
    runner = ThriftSqlRunner(config.require_thrift())
    catalog = MetastoreCatalog(runner, config.space)
    journal = PublicationJournalRepository(config.control, config.control_schema)
    gate = PublicationGate(catalog, config.lake)
    protocol = PublicationProtocol(journal, catalog, gate, faults or NoOpFaultInjector())
    return PublicationServices(runner, catalog, journal, gate, protocol)
