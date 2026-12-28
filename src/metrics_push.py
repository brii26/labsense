"""Push this process's metrics to the Pushgateway, so batch jobs that exit stay scrapeable."""

import logging
import os

from prometheus_client import REGISTRY, CollectorRegistry, push_to_gateway

log = logging.getLogger(__name__)


def push(job: str, registry: CollectorRegistry | None = None) -> bool:
    """Push `registry` (or default REGISTRY) under `job` when LABSENSE_PUSHGATEWAY is set.

    A gateway that is down only logs a warning: a metric must never fail the batch job.
    """
    address = os.environ.get("LABSENSE_PUSHGATEWAY")
    if not address:
        return False
    try:
        push_to_gateway(address, job=job, registry=registry or REGISTRY)
    except OSError as e:
        log.warning("pushgateway %s unreachable: %s", address, e)
        return False
    return True
