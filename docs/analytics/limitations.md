# Riesgos y límites declarados

Límites conocidos del diseño y de la implementación, con su mitigación o la razón por la que se aceptan.

## 1. Datos y modelo

| Límite | Efecto | Mitigación o razón |
|---|---|---|
| Transacciones largas en el OLTP | Retienen el `xmin` del snapshot y agrandan la relectura del lote siguiente | La relectura no duplica (deduplicación por versión); `run_metrics.overlap_rows` la mide |
| La historia del SCD2 empieza en la primera observación | No se conoce la especialidad de un profesional antes de su primera extracción; la primera versión cubre desde `0001-01-01` | El OLTP no guarda historial de especialidades; es el mejor dato disponible |
| Dos cambios de especialidad entre dos lotes | Solo se registra el último | Con el DAG horario, la ventana es de una hora |
| Correcciones retroactivas | Un cambio con un `replicated_at` anterior a la versión vigente no reescribe la historia | Se aplica como observación en orden de extracción |
| Especialidad conocida tarde por el scheduler | Una cita creada antes de que el scheduler recibiera el cambio queda con la versión anterior | Es coherente con lo que sabía el sistema de reservas en ese instante |
| `held` y `released` no son hechos | Las reservas temporales expiradas o liberadas no aparecen en los indicadores | Se cuentan como diferidas y fuera de alcance en la conciliación de cada corrida |
| Cambio de zona horaria de una clínica | Recalcularía las fechas locales de su historia | El OLTP no lo permite hoy |
| Colisión de claves `xxhash64` | Dos claves de negocio con la misma clave sustituta | La validación de unicidad aborta la publicación |
| Snapshot acumulativo | Los indicadores describen el estado actual de cada cita, no su estado en una fecha pasada | Es la granularidad que piden los indicadores; el historial completo de versiones queda en los lotes crudos |
| Nombres de profesionales | Son datos personales del personal | Necesarios para el desglose por profesional; no son datos de pacientes |

## 2. Publicación y consulta

| Límite | Efecto | Mitigación o razón |
|---|---|---|
| Primera publicación de un espacio | Antes de que el hecho tenga alguna partición registrada, `v_appointment_analytics` devuelve 0 filas con la compuerta cerrada en lugar del error (Spark descarta la consulta al saber que la tabla está vacía) | Esas 0 filas son exactamente el estado anterior; nunca un resultado parcial. Las otras dos vistas fallan correctamente |
| Caché de metadatos del Thrift Server | Una sesión podría ver una `LOCATION` vieja | Sesión única (`singleSession=true`) + `REFRESH TABLE` en la publicación + TTL de 10 s para la caché de metadatos |
| Sesión única del Thrift Server | Todas las conexiones comparten la base actual (`USE`) | Todo el SQL usa nombres calificados; los datasets de Superset declaran su esquema |
| `warehouse-ddl` en cada `docker compose up` | Vuelve a escribir las dos filas fijas de la compuerta; durante ese instante una consulta podría ver la compuerta sin filas | Las vistas fallan o devuelven 0 filas, nunca datos parciales; la validación de cada publicación comprueba la compuerta |
| Superset no poda particiones | El filtro de periodo del tablero es por fecha; añadirle el predicado del mes requeriría plantillas Jinja | Las plantillas están desactivadas para que una cuenta de clínica no pueda inyectar SQL; con el volumen de `main` no se nota |
| Invalidación de caché de Superset | `POST /api/v1/cachekey/invalidate` no funciona en Superset 5.0.0 (la tabla de claves queda vacía) | El pipeline actualiza los datasets expuestos, lo que cambia la clave de caché de sus gráficos; las entradas viejas expiran por tiempo |
| Lote, no tiempo real | Hasta una hora de retraso con el DAG activo | El dashboard lo dice y muestra la última carga |

## 3. Seguridad

| Límite | Efecto | Mitigación o razón |
|---|---|---|
| El Thrift Server no autentica clientes | Cualquier proceso en `analytics-internal` podría consultarlo | Red interna sin puertos al host; conexión de Superset sin DML; clínicas sin SQL Lab |
| Contraseña común de las cuentas de clínica | Las tres cuentas de prueba comparten `SUPERSET_CLINIC_USER_PASSWORD` | Son cuentas locales de prueba con datos sintéticos; en un entorno compartido se cambian en `.env` |
| Superset no se integra con Keycloak | Las cuentas de Superset son locales | El enunciado no lo exige; la autenticación de la aplicación de la Etapa 1 se conserva |

## 4. Entorno y medición

| Límite | Efecto | Mitigación o razón |
|---|---|---|
| Máquinas de 8 GB | Menos núcleos y memoria para Spark; conjunto de rendimiento más pequeño | Perfil de 8 GB por defecto (pico medido de la pila completa entre 4,2 y 5,2 GiB, bajo el tope de 6 GB), perfil de 16 GB comentado en `.env.example`, `.wslconfig` documentado en [operations.md](operations.md#3-perfiles-de-memoria) |
| Spark en modo local | Sin clúster: un driver con `local[2]` (8 GB) o `local[4]` (16 GB) | Suficiente para el volumen del proyecto; el enunciado no pide clúster |
| Experimento de optimización | Volumen pequeño frente a los costos fijos, caché de páginas del SO sin vaciar, un solo perfil medido | Detallado en [performance-report.md](performance-report.md#10-limitaciones) |
| Documentación del OLTP | `docs/erd/` y `docs/data/` no reflejan `change_xid` ni las cuentas de extracción | La documentación de la Etapa 1 no se modifica; los cambios están en [changes-from-stage-1.md](changes-from-stage-1.md) |
