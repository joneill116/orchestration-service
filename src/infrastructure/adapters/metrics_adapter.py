"""
Metrics Adapter - Observability Implementation
Implements comprehensive metrics collection following SRE best practices.
"""

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from ...domain.ports import MetricsPort
from ..database.entities import MetricsEntity

logger = logging.getLogger(__name__)


@dataclass
class MetricsBatch:
    """Batches metrics for efficient storage"""

    metrics: list = field(default_factory=list)
    max_size: int = 100

    def add(self, metric: Dict[str, Any]) -> bool:
        """Add metric to batch, returns True if batch is full"""
        self.metrics.append(metric)
        return len(self.metrics) >= self.max_size

    def clear(self):
        """Clear the batch"""
        self.metrics.clear()


class MetricsAdapter(MetricsPort):
    """
    Metrics adapter with batching and async processing.
    Implements comprehensive observability patterns.
    """

    def __init__(self, session: AsyncSession):
        self.session = session
        self.batch = MetricsBatch()
        self._flush_task: Optional[asyncio.Task] = None
        self._start_background_flush()

    async def record_operation(
        self,
        operation: str,
        duration_ms: float,
        success: bool = True,
        metadata: Dict[str, Any] = None,
    ) -> None:
        """Record operation metrics with detailed context"""

        metric_data = {
            "metric_name": f"operation_{operation}",
            "metric_type": "histogram",
            "value": {
                "duration_ms": duration_ms,
                "success": success,
                "timestamp": datetime.utcnow().isoformat(),
            },
            "labels": {
                "operation": operation,
                "success": str(success),
                **(metadata or {}),
            },
            "timestamp": datetime.utcnow(),
        }

        await self._add_metric(metric_data)

        # Also record as counter for success/failure rates
        await self.increment_counter(
            f"operation_{operation}_total",
            {"operation": operation, "result": "success" if success else "failure"},
        )

    async def increment_counter(
        self, counter_name: str, tags: Dict[str, str] = None
    ) -> None:
        """Increment a counter metric"""

        metric_data = {
            "metric_name": counter_name,
            "metric_type": "counter",
            "value": {"count": 1},
            "labels": tags or {},
            "timestamp": datetime.utcnow(),
        }

        await self._add_metric(metric_data)

    async def record_gauge(
        self, gauge_name: str, value: float, tags: Dict[str, str] = None
    ) -> None:
        """Record gauge metric (current state value)"""

        metric_data = {
            "metric_name": gauge_name,
            "metric_type": "gauge",
            "value": {"gauge_value": value},
            "labels": tags or {},
            "timestamp": datetime.utcnow(),
        }

        await self._add_metric(metric_data)

    async def record_business_metric(
        self,
        workflow_id: str,
        metric_type: str,
        value: Any,
        context: Dict[str, Any] = None,
    ) -> None:
        """Record business-specific metrics"""

        metric_data = {
            "metric_name": f"business_{metric_type}",
            "metric_type": "business",
            "value": {"business_value": value},
            "labels": {
                "workflow_id": workflow_id,
                "metric_type": metric_type,
                **(context or {}),
            },
            "timestamp": datetime.utcnow(),
        }

        await self._add_metric(metric_data)

    async def _add_metric(self, metric_data: Dict[str, Any]) -> None:
        """Add metric to batch and flush if needed"""
        try:
            if self.batch.add(metric_data):
                await self._flush_batch()
        except Exception as e:
            logger.error(f"Failed to add metric: {e}")

    async def _flush_batch(self) -> None:
        """Flush current batch to database"""
        if not self.batch.metrics:
            return

        try:
            entities = [
                MetricsEntity(
                    metric_name=metric["metric_name"],
                    metric_type=metric["metric_type"],
                    value=metric["value"],
                    labels=metric["labels"],
                    timestamp=metric["timestamp"],
                )
                for metric in self.batch.metrics
            ]

            self.session.add_all(entities)
            await self.session.commit()

            logger.debug(f"Flushed {len(entities)} metrics to database")

        except Exception as e:
            logger.error(f"Failed to flush metrics batch: {e}")
            await self.session.rollback()
        finally:
            self.batch.clear()

    def _start_background_flush(self) -> None:
        """Start background task for periodic batch flushing"""
        if self._flush_task is None or self._flush_task.done():
            self._flush_task = asyncio.create_task(self._background_flush())

    async def _background_flush(self) -> None:
        """Background task to flush metrics every 10 seconds"""
        while True:
            try:
                await asyncio.sleep(10)  # Flush every 10 seconds
                if self.batch.metrics:
                    await self._flush_batch()
            except asyncio.CancelledError:
                # Flush remaining metrics before shutting down
                await self._flush_batch()
                break
            except Exception as e:
                logger.error(f"Error in background flush: {e}")

    async def shutdown(self) -> None:
        """Graceful shutdown with final flush"""
        if self._flush_task and not self._flush_task.done():
            self._flush_task.cancel()
            try:
                await self._flush_task
            except asyncio.CancelledError:
                pass

        # Final flush
        await self._flush_batch()


class HealthCheckMetrics:
    """Health check metrics for SLI/SLO monitoring"""

    def __init__(self, metrics_adapter: MetricsAdapter):
        self.metrics = metrics_adapter

    async def record_health_check(
        self,
        service_name: str,
        check_name: str,
        success: bool,
        response_time_ms: float,
        details: Dict[str, Any] = None,
    ) -> None:
        """Record health check results"""

        await self.metrics.record_operation(
            f"health_check_{service_name}_{check_name}",
            response_time_ms,
            success,
            {"service": service_name, "check": check_name, **(details or {})},
        )

    async def record_slo_breach(
        self,
        slo_name: str,
        actual_value: float,
        threshold: float,
        severity: str = "warning",
    ) -> None:
        """Record SLO breach for alerting"""

        await self.metrics.increment_counter(
            f"slo_breach_{slo_name}",
            {
                "slo": slo_name,
                "severity": severity,
                "actual_value": str(actual_value),
                "threshold": str(threshold),
            },
        )
