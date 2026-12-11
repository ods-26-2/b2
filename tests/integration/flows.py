from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import os
import uuid
from typing import Any, Callable

from tests.integration.kafka_client import new_event, new_request


@dataclass(frozen=True)
class LatencyFlow:
    component: str
    name: str
    input_topic: str
    output_topic: str
    request: dict[str, Any] | None
    matches: Callable[[dict[str, Any]], bool]
    blocked_reason: str = ""


def _correlation_matcher(request: dict[str, Any]) -> Callable[[dict[str, Any]], bool]:
    message_id = request["message_id"]
    return lambda response: response.get("correlation_id") == message_id


def _event_matcher(source_id: str, session_id: str) -> Callable[[dict[str, Any]], bool]:
    return lambda response: (
        response.get("source_id") == source_id
        and response.get("session_id") == session_id
    )


def _event_flow(
    component: str,
    output_topic: str,
    detections: dict[str, Any],
    source_id: str,
    session_id: str,
) -> LatencyFlow:
    return LatencyFlow(
        component=component,
        name=f"ods.i1.detections -> {output_topic}",
        input_topic="ods.i1.detections",
        output_topic=output_topic,
        request=detections,
        matches=_event_matcher(source_id, session_id),
    )


def build_flows() -> list[LatencyFlow]:
    flows: list[LatencyFlow] = []

    for component, output_topic, bbox in (
        ("I2", "ods.i2.tracks", [100, 40, 240, 450]),
        ("I9", "ods.i9.ppe_compliance", [100, 40, 360, 470]),
    ):
        session_id = str(uuid.uuid4())
        source_id = f"b4-test-{uuid.uuid4().hex[:8]}"
        detections = new_event(
            "ods.i1.detections",
            "I1",
            source_id,
            session_id,
            0,
            "b4-test-model",
            {
                "frame_index": 0,
                "image_width": 640,
                "image_height": 480,
                "detections": [
                    {
                        "detection_id": 0,
                        "class": "person",
                        "confidence": 0.99,
                        "bbox": bbox,
                    }
                ],
            },
        )
        flows.append(
            _event_flow(component, output_topic, detections, source_id, session_id)
        )

    source_id = os.environ.get("ODS_TEST_SOURCE_ID", "").strip()
    if source_id:
        session_id = str(uuid.uuid4())
        tracks = new_event(
            "ods.i2.tracks",
            "I2",
            source_id,
            session_id,
            0,
            "b4-test-model",
            {"frame_index": 0, "tracks": []},
        )
        flows.append(
            LatencyFlow(
                component="S1",
                name="ods.i2.tracks -> ods.s1.position",
                input_topic="ods.i2.tracks",
                output_topic="ods.s1.position",
                request=tracks,
                matches=_event_matcher(source_id, session_id),
            )
        )
    else:
        flows.append(
            LatencyFlow(
                component="S1",
                name="ods.i2.tracks -> ods.s1.position",
                input_topic="ods.i2.tracks",
                output_topic="ods.s1.position",
                request=None,
                matches=lambda _response: False,
                blocked_reason=(
                    "Defina ODS_TEST_SOURCE_ID para uma fonte de teste cadastrada no ZONES do S1."
                ),
            )
        )

    requests = (
        (
            "P6",
            "Replay SEEK",
            "ods.p6.replay.command",
            "ods.p6.replay.reply",
            new_request(
                "ods.p6.replay.command",
                "command",
                "B4",
                "P6",
                {
                    "action": "SEEK",
                    "recording_id": f"b4-missing-{uuid.uuid4()}",
                    "position_ms": 1,
                },
            ),
        ),
        (
            "P7",
            "Move fora do limite",
            "ods.p7.move.command",
            "ods.p7.move.reply",
            new_request(
                "ods.p7.move.command",
                "command",
                "A4",
                "P7",
                {
                    "source_id": "pt0",
                    "pan_deg": 0.0,
                    "tilt_deg": 90.0,
                    "speed_deg_s": 10.0,
                },
            ),
        ),
        (
            "S2",
            "Comando de regra inválida",
            "ods.s2.rules.command",
            "ods.s2.rules.reply",
            new_request(
                "ods.s2.rules.command",
                "command",
                "A5",
                "S2",
                {
                    "artifact_version": "b4-invalid-rules",
                    "rules": [
                        {
                            "rule_id": "b4-invalid-rule",
                            "event_type": "B4_INVALID_EVENT_TYPE",
                            "min_confidence": 0.7,
                            "uncertain_below": 0.85,
                            "min_duration_ms": 1000,
                            "debounce_ms": 0,
                        }
                    ],
                },
            ),
        ),
        (
            "S3",
            "Comando de alerta inválido",
            "ods.s3.alert.command",
            "ods.s3.alert.reply",
            new_request(
                "ods.s3.alert.command",
                "command",
                "A5",
                "S3",
                {
                    "title": "B4 integration test",
                    "message": "Invalid channel test; no alert should be created.",
                    "severity": "MEDIUM",
                    "recipients": ["group:portaria"],
                    "channels": ["B4_INVALID_CHANNEL"],
                },
            ),
        ),
        (
            "S4",
            "Consulta de clipe inexistente",
            "ods.s4.clip.query",
            "ods.s4.clip.reply",
            new_request(
                "ods.s4.clip.query",
                "query",
                "B4",
                "S4",
                {"clip_id": str(uuid.uuid4())},
            ),
        ),
        (
            "S5",
            "Consulta de métricas",
            "ods.s5.metrics.query",
            "ods.s5.metrics.reply",
            _metrics_query(),
        ),
        (
            "S6",
            "Comando de léxico inexistente",
            "ods.s6.synthesis.command",
            "ods.s6.synthesis.reply",
            new_request(
                "ods.s6.synthesis.command",
                "command",
                "A6",
                "S6",
                {
                    "glosses": ["B4_UNKNOWN_SIGN"],
                    "speed_factor": 1.0,
                    "lexicon_version": "b4-no-such-lexicon",
                },
            ),
        ),
    )
    for component, name, input_topic, output_topic, request in requests:
        flows.append(
            LatencyFlow(
                component=component,
                name=name,
                input_topic=input_topic,
                output_topic=output_topic,
                request=request,
                matches=_correlation_matcher(request),
            )
        )
    return flows


def _metrics_query() -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return new_request(
        "ods.s5.metrics.query",
        "query",
        "A8",
        "S5",
        {
            "metric": "EVENT",
            "period_start_at": start.isoformat(timespec="milliseconds").replace(
                "+00:00", "Z"
            ),
            "period_end_at": now.isoformat(timespec="milliseconds").replace(
                "+00:00", "Z"
            ),
            "granularity": "1h",
        },
    )
