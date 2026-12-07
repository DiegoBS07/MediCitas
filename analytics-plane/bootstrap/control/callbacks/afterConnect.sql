-- Flyway callback: runs on every connection Flyway opens, before any migration or history-table
-- statement, so every object it creates belongs to the NOLOGIN owner role (developers' decision,
-- Etapa 1). Flyway itself connects as the analytics-postgres superuser.
SET ROLE analytics_control_owner;
