"""Measured optimization of the analytics plane (Etapa 11; requirement E2-12; decisions D11.1, D11.2).

Run inside the ``analytics-tests`` container, whose working directory is ``analytics-plane``:

    docker compose run --rm analytics-tests python -m benchmarks.partition_pruning --seed 20261206 --appointments 500000
"""
