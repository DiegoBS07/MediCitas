# Declaración de uso de IA (capa analítica)

> **Borrador.** Las secciones 1 a 3 describen hechos registrados durante el desarrollo. Las marcadas con *[completar por el equipo]* las escriben y firman los integrantes. La declaración de la Etapa 1 está en `docs/ai-usage-declaration.md` y no se modifica.

## 1. Herramienta

| Elemento | Valor |
|---|---|
| Herramienta | Claude Code (Anthropic), asistente de programación que trabaja en la copia local del repositorio y en la pila Docker local del equipo |
| Modelo | Claude Opus (Anthropic) |
| Periodo | Desarrollo completo de la capa analítica (diciembre de 2026) |
| Acceso | Lectura y escritura en la copia de trabajo de la rama `OLAP`; ejecución de comandos (Docker Compose, pytest y herramientas dentro de los contenedores); uso del navegador integrado para revisar Airflow y Superset en `localhost` con las cuentas de desarrollo de `.env.example`. **Sin** commits, push ni pull requests: todo el historial lo versionó el equipo. **Sin** decisiones de diseño propias: cada decisión la aprobó el equipo |

## 2. Organización del trabajo

1. **Decisión de arquitectura aprobada antes del código.** El asistente redactó un documento de decisiones con alternativas, beneficios, retos y riesgos para cada tema; el equipo lo revisó, pidió cambios (por ejemplo, perfil de 8 GB, identificación de la Etapa 1 por commit, documentación OLTP intacta) y lo aprobó. Sin aprobación no se escribía código.
2. **Plan por etapas con estado.** A partir de la decisión aprobada se redactó un plan detallado con contratos técnicos, pasos y criterios de aceptación; el equipo lo aprobó y desde entonces solo se actualizaba el estado de cada etapa y el punto exacto donde quedaba el trabajo.
3. **Puertas de aprobación.** Al cerrar cada etapa, el asistente ejecutaba sus criterios de aceptación, informaba archivos, resultados y una propuesta de mensaje de commit, y se detenía. El equipo revisaba, hacía el commit y autorizaba la etapa siguiente.
4. **Decisiones nuevas.** Toda elección no cubierta por la decisión aprobada se consultó al equipo antes de implementarla (por ejemplo: invalidar la caché de Superset actualizando los datasets porque `cachekey/invalidate` no funciona en 5.0.0; el doble chequeo de la compuerta en las vistas; añadir el predicado de partición a las consultas de indicadores y no a Superset).

## 3. Qué produjo el asistente

- Código del plano analítico: paquete `medicitas_analytics` (extracción, staging, calidad, dimensiones, hechos, publicación, orquestación, generador de rendimiento, herramienta de la matriz), el DAG, el DDL del catálogo, las consultas de los indicadores, la provisión de Superset y la exportación del dashboard, los Dockerfiles y la sección analítica de `docker-compose.yml`, las migraciones del OLTP para la extracción y la de control.
- Pruebas unitarias, de integración y de aceptación (pytest), el conjunto de control en formato de lotes y el experimento de optimización.
- Esta documentación (`docs/analytics/`) y el diagrama de arquitectura, a partir de la decisión aprobada y del código.
- Las mediciones y la evidencia: reportes JUnit, matriz generada, resultados del experimento y logs del pipeline.

## 4. Qué produjo o decidió el equipo

*[completar por el equipo]*

- Selección y aprobación de cada decisión de arquitectura y de cada desviación informada por el asistente.
- Derivación a mano de los valores esperados del conjunto de control (`analytics-plane/tests/expected/`) y su revisión cruzada por un integrante distinto del autor.
- Revisión del código y de la documentación, commits y mensajes del historial.
- *[otras partes hechas por el equipo]*

## 5. Verificaciones realizadas por el grupo

*[completar por el equipo]* Hechos verificables que pueden citarse:

- Toda la batería de pruebas se ejecutó en contenedor contra la pila completa; la matriz [testing.md](testing.md) se genera de esos reportes y falla si un requisito no tiene una prueba aprobada.
- La suite Vitest de la Etapa 1 se volvió a ejecutar después de cada cambio al OLTP o al compose.
- Los valores esperados del conjunto de control se derivaron sin usar el ETL y se recalcularon con un script independiente antes de ejecutar el pipeline.
- La pila se levantó desde volúmenes vacíos y se recorrió de punta a punta: operación en el OLTP → indicador en Superset, dashboard y filtros con una cuenta de clínica, DAG, repetición sin duplicados y recuperación de una publicación interrumpida.
- *[revisiones manuales del equipo: qué revisó cada integrante y cómo]*

## 6. Responsabilidad

*[completar por el equipo]* Cada integrante puede explicar y defender las partes del sistema a su cargo, las alternativas descartadas y la evidencia que sostiene cada elección.
