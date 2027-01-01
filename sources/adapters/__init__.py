"""Keyless US Government data adapters feeding Kafka Bronze topics."""

from .cms_nadac import fetch_and_publish as ingest_nadac
from .nih_rxnorm import fetch_and_publish as ingest_rxnorm
from .openfda_disruptions import fetch_and_publish as ingest_disruptions
from .openfda_faers import fetch_and_publish as ingest_faers
from .openfda_ndc import fetch_and_publish as ingest_ndc

__all__ = [
    "ingest_ndc",
    "ingest_disruptions",
    "ingest_faers",
    "ingest_nadac",
    "ingest_rxnorm",
]
