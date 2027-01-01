"""Shared HTTP retry session, idempotent LZ4 Kafka publisher, and local watermark state."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import requests
from confluent_kafka import Producer
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


def build_http_session(timeout_retries: int = 5) -> requests.Session:
    """Create a requests.Session with automatic exponential backoff on 429/5xx responses."""
    retry_strategy = Retry(
        total=timeout_retries,
        backoff_factor=1.0,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session = requests.Session()
    session.headers.update({"User-Agent": "Enterprise-Open-Data-Lakehouse/2.1"})
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


class KafkaJsonPublisher:
    """Publish JSON messages to Kafka with idempotence, LZ4 compression, and backpressure."""

    def __init__(self, bootstrap_servers: str, default_topic: str | None = None) -> None:
        self.default_topic = default_topic
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "enable.idempotence": True,
                "compression.type": "lz4",
                "linger.ms": 5,
                "batch.num.messages": 1000,
                "queue.buffering.max.messages": 100_000,
            }
        )

    def publish(
        self,
        message: dict[str, Any],
        key: str | None = None,
        topic: str | None = None,
    ) -> None:
        """Serialize and publish a JSON message to Kafka with optional partition key."""
        target_topic = topic or self.default_topic
        if not target_topic:
            raise ValueError("A Kafka topic must be specified either at init or publish time.")

        payload = json.dumps(message).encode("utf-8")
        encoded_key = key.encode("utf-8") if key else None

        while True:
            try:
                self.producer.produce(topic=target_topic, key=encoded_key, value=payload)
                self.producer.poll(0)
                break
            except BufferError:
                self.producer.poll(1.0)

    def flush(self, timeout: int = 30) -> None:
        """Drain all queued messages and raise if any remain undelivered."""
        remaining = self.producer.flush(timeout=timeout)
        if remaining > 0:
            raise RuntimeError(f"{remaining} Kafka messages were not delivered within {timeout}s")


def load_state(state_path: str | Path = ".ingest_state.json") -> dict[str, Any]:
    """Load ingestion watermarks from a local JSON state file."""
    path = Path(state_path)
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}


def save_state(state: dict[str, Any], state_path: str | Path = ".ingest_state.json") -> None:
    """Atomically persist ingestion watermarks to a local JSON state file."""
    path = Path(state_path)
    tmp_path = path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp_path, path)
