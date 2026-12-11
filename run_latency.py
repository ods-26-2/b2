from __future__ import annotations

import csv
import os
from pathlib import Path
import sys
from typing import Any
from unittest.mock import patch

from tests.integration.flows import LatencyFlow, build_flows
from tests.integration.kafka_client import KafkaIntegrationError, publish_and_measure


ROOT = Path(__file__).resolve().parent
REPORT_PATH = ROOT / "results" / "relatorio_latencia.csv"
BROKER_ENV_VARS = (
    ("nuvem", "ODS_KAFKA_NUVEM_BOOTSTRAP_SERVERS"),
    ("jetson", "ODS_KAFKA_JETSON_BOOTSTRAP_SERVERS"),
)


def _configured_brokers(
    environ: dict[str, str] | None = None,
) -> tuple[tuple[str, str], ...]:
    environment = os.environ if environ is None else environ
    brokers = []
    missing = []
    for broker_name, env_name in BROKER_ENV_VARS:
        bootstrap_servers = environment.get(env_name, "").strip()
        if not bootstrap_servers:
            missing.append(env_name)
        else:
            brokers.append((broker_name, bootstrap_servers))
    if missing:
        raise RuntimeError(
            "Configure os endpoints Kafka de teste/staging antes de executar: "
            + ", ".join(missing)
        )
    return tuple(brokers)


def _record(
    broker: str,
    flow: LatencyFlow,
    result: str,
    latency_ms: float | None = None,
    detail: str = "",
) -> dict[str, Any]:
    return {
        "broker": broker,
        "component": flow.component,
        "flow": flow.name,
        "result": result,
        "latency_ms": "" if latency_ms is None else f"{latency_ms:.3f}",
        "detail": detail.strip().replace("\r", " ").replace("\n", " ")[:1200],
    }


def _measure_broker(
    broker_name: str,
    bootstrap_servers: str,
    flows: list[LatencyFlow] | None = None,
) -> list[dict[str, Any]]:
    records = []
    configured_flows = build_flows() if flows is None else flows
    print(f"\n=== Barramento {broker_name}: {bootstrap_servers} ===", flush=True)
    with patch.dict(
        os.environ,
        {"ODS_KAFKA_BOOTSTRAP_SERVERS": bootstrap_servers},
    ):
        for flow in configured_flows:
            if flow.blocked_reason:
                records.append(_record(broker_name, flow, "BLOQUEADO", detail=flow.blocked_reason))
                print(f"{flow.component}: BLOQUEADO - {flow.blocked_reason}", flush=True)
                continue
            if flow.request is None:
                raise RuntimeError(f"Fluxo {flow.component} não tem requisição configurada.")
            try:
                _, latency_ms = publish_and_measure(
                    flow.input_topic,
                    flow.request,
                    flow.output_topic,
                    flow.matches,
                )
            except KafkaIntegrationError as error:
                records.append(_record(broker_name, flow, "SEM RESPOSTA", detail=str(error)))
                print(f"{flow.component}: SEM RESPOSTA - {error}", flush=True)
                continue
            records.append(_record(broker_name, flow, "MEDIDO", latency_ms))
            print(f"{flow.component}: {latency_ms:.3f} ms", flush=True)
    return records


def _write_report(records: list[dict[str, Any]]) -> None:
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with REPORT_PATH.open("w", encoding="utf-8-sig", newline="") as destination:
        writer = csv.writer(destination, delimiter=";")
        writer.writerow(
            [
                "Barramento",
                "Componente",
                "Fluxo medido",
                "Resultado",
                "Latência (ms)",
                "Observações",
            ]
        )
        for record in records:
            writer.writerow(
                [
                    record["broker"],
                    record["component"],
                    record["flow"],
                    record["result"],
                    record["latency_ms"],
                    record["detail"],
                ]
            )


def main() -> int:
    brokers = _configured_brokers()
    records = []
    for broker_name, bootstrap_servers in brokers:
        records.extend(_measure_broker(broker_name, bootstrap_servers))
    _write_report(records)
    print(f"\nRelatório de latência atualizado: {REPORT_PATH}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (RuntimeError, OSError) as error:
        print(f"Erro ao executar medições: {error}", file=sys.stderr)
        sys.exit(1)
