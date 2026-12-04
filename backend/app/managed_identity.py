"""Server-owned Kafka connection identity used by managed agent services."""

from uuid import NAMESPACE_URL, uuid5

INTERNAL_CONNECTION_ID = uuid5(NAMESPACE_URL, "diploma:managed:internal-kafka")
INTERNAL_CONNECTION_NAME = "__managed_internal_kafka__"
INTERNAL_BOOTSTRAP = ("kafka:9092",)
INTERNAL_PROTOCOL = "SASL_PLAINTEXT"
