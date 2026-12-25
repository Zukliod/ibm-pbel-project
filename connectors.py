"""IBM Event Streams and Cloudant connectors configured only from environment."""

from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass
from typing import Any, Mapping
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request, urlopen

from pipeline import InboundRecord, PipelineError


class IntegrationError(PipelineError):
    pass


@dataclass(frozen=True)
class Settings:
    mode: str
    configuration_error: str | None
    kafka_brokers: str = ""
    kafka_topic: str = ""
    kafka_api_key: str = ""
    kafka_username: str = "token"
    kafka_group_id: str = "pbel-workstation"
    max_records: int = 100
    poll_timeout: float = 3.0
    cloudant_url: str = ""
    cloudant_database: str = ""
    cloudant_api_key: str = ""


def load_settings(environ: Mapping[str, str] | None = None) -> Settings:
    env = os.environ if environ is None else environ
    required = {
        "ES_KAFKA_BROKERS": env.get("ES_KAFKA_BROKERS", "").strip(),
        "ES_TOPIC": env.get("ES_TOPIC", "").strip(),
        "ES_API_KEY": env.get("ES_API_KEY", "").strip(),
        "CLOUDANT_URL": env.get("CLOUDANT_URL", "").strip(),
        "CLOUDANT_DATABASE": env.get("CLOUDANT_DATABASE", "").strip(),
        "CLOUDANT_API_KEY": env.get("CLOUDANT_API_KEY", "").strip(),
    }
    if not any(required.values()):
        return Settings(mode="local", configuration_error=None)

    missing = [key for key, value in required.items() if not value]
    if missing:
        return Settings(
            mode="misconfigured",
            configuration_error="Missing required settings: " + ", ".join(missing),
        )

    try:
        cloudant_parts = urlsplit(required["CLOUDANT_URL"])
    except ValueError:
        return Settings(
            mode="misconfigured",
            configuration_error="CLOUDANT_URL is not a valid HTTPS service root URL.",
        )
    if (
        cloudant_parts.scheme != "https"
        or not cloudant_parts.hostname
        or cloudant_parts.username
        or cloudant_parts.password
        or cloudant_parts.query
        or cloudant_parts.fragment
        or cloudant_parts.path not in ("", "/")
    ):
        return Settings(
            mode="misconfigured",
            configuration_error="CLOUDANT_URL must be an HTTPS service root URL without embedded credentials.",
        )

    database = required["CLOUDANT_DATABASE"]
    if not database[0].islower() or not all(ch.islower() or ch.isdigit() or ch in "_$()+-" for ch in database):
        return Settings(
            mode="misconfigured",
            configuration_error="CLOUDANT_DATABASE must use lowercase letters, digits, or _ $ ( ) + -.",
        )

    try:
        max_records = int(env.get("ES_MAX_RECORDS", "100"))
        poll_timeout = float(env.get("ES_POLL_TIMEOUT_SECONDS", "3"))
    except ValueError:
        return Settings(mode="misconfigured", configuration_error="ES_MAX_RECORDS and ES_POLL_TIMEOUT_SECONDS must be numeric.")
    if not 1 <= max_records <= 1000 or not 0.1 <= poll_timeout <= 30:
        return Settings(mode="misconfigured", configuration_error="Batch size must be 1–1000 and poll timeout 0.1–30 seconds.")

    return Settings(
        mode="ibm_cloud",
        configuration_error=None,
        kafka_brokers=required["ES_KAFKA_BROKERS"],
        kafka_topic=required["ES_TOPIC"],
        kafka_api_key=required["ES_API_KEY"],
        kafka_username=env.get("ES_KAFKA_USERNAME", "token").strip() or "token",
        kafka_group_id=env.get("ES_GROUP_ID", "pbel-workstation").strip() or "pbel-workstation",
        max_records=max_records,
        poll_timeout=poll_timeout,
        cloudant_url=required["CLOUDANT_URL"].rstrip("/"),
        cloudant_database=database,
        cloudant_api_key=required["CLOUDANT_API_KEY"],
    )


class KafkaBatch:
    def __init__(self, consumer: Any, records: list[InboundRecord]) -> None:
        self.consumer = consumer
        self.records = records

    def commit(self) -> None:
        try:
            committed = self.consumer.commit(asynchronous=False)
        except Exception as exc:
            raise IntegrationError("Event Streams offset commit failed; records may be replayed.") from exc
        if committed and any(partition.error for partition in committed):
            raise IntegrationError("Event Streams offset commit failed; records may be replayed.")

    def close(self) -> None:
        try:
            self.consumer.close()
        except Exception as exc:
            raise IntegrationError("Event Streams consumer cleanup failed.") from exc


class EventStreamsSource:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def fetch_batch(self) -> KafkaBatch:
        try:
            from confluent_kafka import Consumer
        except ImportError as exc:
            raise IntegrationError("The confluent-kafka package is required for IBM Cloud mode.") from exc

        config = {
            "bootstrap.servers": self.settings.kafka_brokers,
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": self.settings.kafka_username,
            "sasl.password": self.settings.kafka_api_key,
            "group.id": self.settings.kafka_group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
        consumer: Any | None = None
        try:
            consumer = Consumer(config)
            metadata = consumer.list_topics(
                topic=self.settings.kafka_topic,
                timeout=self.settings.poll_timeout,
            )
            topic_metadata = metadata.topics.get(self.settings.kafka_topic)
            if topic_metadata is None or topic_metadata.error:
                raise IntegrationError("Configured Event Streams topic is unavailable.")
            consumer.subscribe([self.settings.kafka_topic])
            messages = consumer.consume(
                num_messages=self.settings.max_records,
                timeout=self.settings.poll_timeout,
            )
        except IntegrationError:
            if consumer is not None:
                consumer.close()
            raise
        except Exception as exc:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception as close_error:
                    raise IntegrationError("Event Streams connection failed and consumer cleanup failed.") from close_error
            raise IntegrationError(f"Event Streams connection or consumption failed ({type(exc).__name__}).") from exc

        records: list[InboundRecord] = []
        for message in messages:
            if message.error():
                try:
                    consumer.close()
                except Exception as exc:
                    raise IntegrationError("Event Streams message failed and consumer cleanup failed.") from exc
                raise IntegrationError("Event Streams returned a Kafka message error.")
            raw_value = message.value()
            if raw_value is None:
                records.append(InboundRecord(error="Message has no JSON value."))
                continue
            try:
                value = json.loads(raw_value.decode("utf-8"))
                records.append(InboundRecord(value=value))
            except (UnicodeDecodeError, json.JSONDecodeError, RecursionError):
                records.append(InboundRecord(error="Message is not valid UTF-8 JSON."))
        return KafkaBatch(consumer, records)


class IamTokenProvider:
    TOKEN_URL = "https://iam.cloud.ibm.com/identity/token"

    def __init__(self, api_key: str) -> None:
        self.api_key = api_key
        self._token = ""
        self._expires_at = 0.0
        self._lock = threading.Lock()

    def get_token(self) -> str:
        with self._lock:
            if self._token and time.monotonic() < self._expires_at:
                return self._token
            body = urlencode({
                "grant_type": "urn:ibm:params:oauth:grant-type:apikey",
                "apikey": self.api_key,
            }).encode("utf-8")
            request = Request(self.TOKEN_URL, data=body, headers={"Content-Type": "application/x-www-form-urlencoded"})
            try:
                with urlopen(request, timeout=10) as response:
                    token_data = json.loads(response.read())
            except HTTPError as exc:
                raise IntegrationError(f"IBM IAM token request failed (HTTP {exc.code}).") from exc
            except (URLError, TimeoutError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise IntegrationError("IBM IAM token request failed (network or response error).") from exc
            if not isinstance(token_data, dict):
                raise IntegrationError("IBM IAM returned an invalid token response.")
            token = token_data.get("access_token")
            if not isinstance(token, str) or not token:
                raise IntegrationError("IBM IAM did not return an access token.")
            self._token = token
            self._expires_at = time.monotonic() + max(0, int(token_data.get("expires_in", 0)) - 60)
            return token


class CloudantSink:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.tokens = IamTokenProvider(settings.cloudant_api_key)

    def _request(self, method: str, url: str, token: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any] | None]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        request = Request(
            url,
            data=data,
            method=method,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        )
        try:
            with urlopen(request, timeout=20) as response:
                response_body = response.read()
                parsed = json.loads(response_body) if response_body else None
                return response.status, parsed
        except HTTPError as exc:
            if exc.code == 409:
                return exc.code, None
            raise IntegrationError(f"Cloudant request failed (HTTP {exc.code}).") from exc
        except (URLError, TimeoutError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise IntegrationError("Cloudant request failed (network or response error).") from exc

    def deliver(self, document: dict[str, Any]) -> bool:
        token = self.tokens.get_token()
        database_url = f"{self.settings.cloudant_url}/{quote(self.settings.cloudant_database, safe='')}"
        document_url = f"{database_url}/{quote(document['_id'], safe='')}"
        status, _ = self._request("PUT", document_url, token, document)
        if status != 409:
            return False

        _, existing = self._request("GET", document_url, token)
        comparable_fields = ("event_id", "dataset", "event_timestamp", "payload")
        if existing and all(existing.get(field) == document.get(field) for field in comparable_fields):
            return True
        raise IntegrationError("Cloudant document ID conflict: existing content differs.")
