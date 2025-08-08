"""
Service Level Objective (SLO) Monitoring System
Implements comprehensive SRE practices following Google's SRE principles and Martin Fowler's monitoring patterns.
"""

import asyncio
import logging
import statistics
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Callable, Dict, List, Optional

logger = logging.getLogger(__name__)


class SLOType(Enum):
    AVAILABILITY = "availability"
    LATENCY = "latency"
    ERROR_RATE = "error_rate"
    THROUGHPUT = "throughput"
    CUSTOM = "custom"


class AlertSeverity(Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"
    EMERGENCY = "emergency"


@dataclass
class SLOTarget:
    """SLO target definition"""

    name: str
    slo_type: SLOType
    target_value: float  # e.g., 99.9 for 99.9% availability
    measurement_window: timedelta  # e.g., 30 days
    alert_threshold: float = 0.1  # Burn rate threshold
    error_budget_policy: str = "strict"  # strict, moderate, permissive

    def __post_init__(self):
        if not 0 <= self.target_value <= 100:
            raise ValueError("SLO target must be between 0 and 100")


@dataclass
class Measurement:
    """Individual SLO measurement"""

    timestamp: datetime
    value: float
    success: bool
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.utcnow()


@dataclass
class SLOStatus:
    """Current SLO status"""

    target: SLOTarget
    current_value: float
    error_budget_remaining: float
    error_budget_consumed: float
    burn_rate: float
    status: str  # "healthy", "warning", "critical"
    time_to_exhaustion: Optional[timedelta]
    last_updated: datetime = field(default_factory=datetime.utcnow)


@dataclass
class Alert:
    """SLO alert"""

    id: str
    slo_name: str
    severity: AlertSeverity
    message: str
    details: Dict[str, Any]
    created_at: datetime = field(default_factory=datetime.utcnow)
    resolved_at: Optional[datetime] = None

    @property
    def is_active(self) -> bool:
        return self.resolved_at is None


class SlidingWindow:
    """Sliding window for time-series data"""

    def __init__(self, window_size: timedelta, max_points: int = 10000):
        self.window_size = window_size
        self.max_points = max_points
        self.measurements: deque = deque(maxlen=max_points)

    def add_measurement(self, measurement: Measurement):
        """Add measurement and clean old data"""
        self.measurements.append(measurement)
        self._cleanup_old_measurements()

    def get_measurements(
        self, start_time: Optional[datetime] = None, end_time: Optional[datetime] = None
    ) -> List[Measurement]:
        """Get measurements within time range"""
        if start_time is None:
            start_time = datetime.utcnow() - self.window_size
        if end_time is None:
            end_time = datetime.utcnow()

        return [m for m in self.measurements if start_time <= m.timestamp <= end_time]

    def _cleanup_old_measurements(self):
        """Remove measurements outside the window"""
        cutoff_time = datetime.utcnow() - self.window_size
        while self.measurements and self.measurements[0].timestamp < cutoff_time:
            self.measurements.popleft()


class ErrorBudgetCalculator:
    """Calculates error budget and burn rate"""

    @staticmethod
    def calculate_error_budget(
        target: SLOTarget, measurements: List[Measurement]
    ) -> Dict[str, float]:
        """Calculate error budget metrics"""
        if not measurements:
            return {
                "error_budget_remaining": 100.0,
                "error_budget_consumed": 0.0,
                "burn_rate": 0.0,
                "current_slo": target.target_value,
            }

        total_requests = len(measurements)
        failed_requests = sum(1 for m in measurements if not m.success)

        if total_requests == 0:
            current_slo = target.target_value
        else:
            success_rate = (total_requests - failed_requests) / total_requests * 100
            current_slo = success_rate

        # Calculate error budget
        allowed_error_rate = 100 - target.target_value  # e.g., 0.1% for 99.9% SLO
        actual_error_rate = 100 - current_slo

        if allowed_error_rate <= 0:
            error_budget_consumed = 100.0 if actual_error_rate > 0 else 0.0
        else:
            error_budget_consumed = min(
                100.0, (actual_error_rate / allowed_error_rate) * 100
            )

        error_budget_remaining = 100.0 - error_budget_consumed

        # Calculate burn rate (how fast we're consuming error budget)
        burn_rate = ErrorBudgetCalculator._calculate_burn_rate(
            measurements, target.measurement_window
        )

        return {
            "error_budget_remaining": max(0.0, error_budget_remaining),
            "error_budget_consumed": error_budget_consumed,
            "burn_rate": burn_rate,
            "current_slo": current_slo,
        }

    @staticmethod
    def _calculate_burn_rate(
        measurements: List[Measurement], window: timedelta
    ) -> float:
        """Calculate current burn rate"""
        if len(measurements) < 2:
            return 0.0

        # Look at recent measurements for burn rate
        recent_window = timedelta(minutes=5)
        recent_time = datetime.utcnow() - recent_window

        recent_measurements = [m for m in measurements if m.timestamp >= recent_time]

        if not recent_measurements:
            return 0.0

        failed_recent = sum(1 for m in recent_measurements if not m.success)
        total_recent = len(recent_measurements)

        if total_recent == 0:
            return 0.0

        recent_error_rate = failed_recent / total_recent

        # Normalize to window size
        window_hours = window.total_seconds() / 3600
        recent_hours = recent_window.total_seconds() / 3600

        return (recent_error_rate * recent_hours / window_hours) * 100


class AlertManager:
    """Manages SLO alerts and notifications"""

    def __init__(self):
        self.active_alerts: Dict[str, Alert] = {}
        self.alert_handlers: List[Callable[[Alert], None]] = []
        self.alert_history: List[Alert] = []

    def add_alert_handler(self, handler: Callable[[Alert], None]):
        """Add alert notification handler"""
        self.alert_handlers.append(handler)

    def create_alert(
        self,
        slo_name: str,
        severity: AlertSeverity,
        message: str,
        details: Dict[str, Any],
    ) -> Alert:
        """Create and fire new alert"""
        alert_id = f"{slo_name}_{severity.value}_{int(datetime.utcnow().timestamp())}"

        alert = Alert(
            id=alert_id,
            slo_name=slo_name,
            severity=severity,
            message=message,
            details=details,
        )

        self.active_alerts[alert_id] = alert
        self.alert_history.append(alert)

        # Notify handlers
        for handler in self.alert_handlers:
            try:
                handler(alert)
            except Exception as e:
                logger.error(f"Alert handler failed: {e}")

        return alert

    def resolve_alert(self, alert_id: str):
        """Resolve an active alert"""
        if alert_id in self.active_alerts:
            alert = self.active_alerts[alert_id]
            alert.resolved_at = datetime.utcnow()
            del self.active_alerts[alert_id]
            logger.info(f"Resolved alert {alert_id}")

    def get_active_alerts(self, slo_name: Optional[str] = None) -> List[Alert]:
        """Get currently active alerts"""
        alerts = list(self.active_alerts.values())
        if slo_name:
            alerts = [a for a in alerts if a.slo_name == slo_name]
        return alerts


class SLOMonitor:
    """Main SLO monitoring system"""

    def __init__(self, alert_manager: AlertManager):
        self.targets: Dict[str, SLOTarget] = {}
        self.windows: Dict[str, SlidingWindow] = {}
        self.alert_manager = alert_manager
        self.status_cache: Dict[str, SLOStatus] = {}
        self._monitoring_task: Optional[asyncio.Task] = None
        self._running = False

    def add_slo_target(self, target: SLOTarget):
        """Add SLO target for monitoring"""
        self.targets[target.name] = target
        self.windows[target.name] = SlidingWindow(target.measurement_window)
        logger.info(f"Added SLO target: {target.name}")

    def record_measurement(self, slo_name: str, measurement: Measurement):
        """Record a measurement for an SLO"""
        if slo_name not in self.windows:
            logger.warning(f"No SLO target found for: {slo_name}")
            return

        self.windows[slo_name].add_measurement(measurement)

        # Trigger immediate evaluation for critical measurements
        if not measurement.success:
            asyncio.create_task(self._evaluate_slo(slo_name))

    async def record_request(
        self,
        slo_name: str,
        success: bool,
        response_time_ms: Optional[float] = None,
        metadata: Dict[str, Any] = None,
    ):
        """Convenience method for recording request metrics"""
        measurement = Measurement(
            timestamp=datetime.utcnow(),
            value=response_time_ms or 0.0,
            success=success,
            metadata=metadata or {},
        )

        self.record_measurement(slo_name, measurement)

    async def get_slo_status(self, slo_name: str) -> Optional[SLOStatus]:
        """Get current SLO status"""
        if slo_name not in self.targets:
            return None

        # Return cached status if recent
        cached = self.status_cache.get(slo_name)
        if cached and (datetime.utcnow() - cached.last_updated) < timedelta(seconds=30):
            return cached

        # Calculate fresh status
        status = await self._calculate_slo_status(slo_name)
        self.status_cache[slo_name] = status
        return status

    async def get_all_slo_statuses(self) -> Dict[str, SLOStatus]:
        """Get status for all SLOs"""
        statuses = {}
        for slo_name in self.targets:
            status = await self.get_slo_status(slo_name)
            if status:
                statuses[slo_name] = status
        return statuses

    async def start_monitoring(self, check_interval: timedelta = timedelta(minutes=1)):
        """Start continuous SLO monitoring"""
        if self._running:
            return

        self._running = True
        self._monitoring_task = asyncio.create_task(
            self._monitoring_loop(check_interval)
        )
        logger.info("Started SLO monitoring")

    async def stop_monitoring(self):
        """Stop SLO monitoring"""
        self._running = False
        if self._monitoring_task:
            self._monitoring_task.cancel()
            try:
                await self._monitoring_task
            except asyncio.CancelledError:
                pass
        logger.info("Stopped SLO monitoring")

    async def _monitoring_loop(self, check_interval: timedelta):
        """Main monitoring loop"""
        while self._running:
            try:
                # Evaluate all SLOs
                for slo_name in self.targets:
                    await self._evaluate_slo(slo_name)

                # Sleep until next check
                await asyncio.sleep(check_interval.total_seconds())

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in monitoring loop: {e}")
                await asyncio.sleep(60)  # Back off on error

    async def _evaluate_slo(self, slo_name: str):
        """Evaluate SLO and generate alerts if needed"""
        target = self.targets[slo_name]
        window = self.windows[slo_name]

        measurements = window.get_measurements()
        if not measurements:
            return

        # Calculate metrics
        budget_metrics = ErrorBudgetCalculator.calculate_error_budget(
            target, measurements
        )

        # Create status
        status = SLOStatus(
            target=target,
            current_value=budget_metrics["current_slo"],
            error_budget_remaining=budget_metrics["error_budget_remaining"],
            error_budget_consumed=budget_metrics["error_budget_consumed"],
            burn_rate=budget_metrics["burn_rate"],
            status=self._determine_status(budget_metrics, target),
            time_to_exhaustion=self._calculate_time_to_exhaustion(
                budget_metrics["error_budget_remaining"], budget_metrics["burn_rate"]
            ),
        )

        # Update cache
        self.status_cache[slo_name] = status

        # Check for alert conditions
        await self._check_alert_conditions(slo_name, status)

    async def _calculate_slo_status(self, slo_name: str) -> SLOStatus:
        """Calculate current SLO status"""
        await self._evaluate_slo(slo_name)
        return self.status_cache.get(slo_name)

    def _determine_status(self, metrics: Dict[str, float], target: SLOTarget) -> str:
        """Determine SLO health status"""
        error_budget_remaining = metrics["error_budget_remaining"]
        burn_rate = metrics["burn_rate"]

        if error_budget_remaining <= 5:  # Less than 5% budget remaining
            return "critical"
        elif error_budget_remaining <= 25 or burn_rate > target.alert_threshold:
            return "warning"
        else:
            return "healthy"

    def _calculate_time_to_exhaustion(
        self, budget_remaining: float, burn_rate: float
    ) -> Optional[timedelta]:
        """Calculate time until error budget exhaustion"""
        if burn_rate <= 0:
            return None

        hours_remaining = budget_remaining / burn_rate
        return timedelta(hours=hours_remaining)

    async def _check_alert_conditions(self, slo_name: str, status: SLOStatus):
        """Check if alerts should be fired"""
        target = status.target

        # Critical: Error budget nearly exhausted
        if status.error_budget_remaining <= 5:
            self.alert_manager.create_alert(
                slo_name=slo_name,
                severity=AlertSeverity.CRITICAL,
                message=f"SLO {slo_name} error budget critically low: {status.error_budget_remaining:.1f}% remaining",
                details={
                    "current_slo": status.current_value,
                    "target_slo": target.target_value,
                    "error_budget_remaining": status.error_budget_remaining,
                    "burn_rate": status.burn_rate,
                },
            )

        # Warning: High burn rate
        elif status.burn_rate > target.alert_threshold:
            self.alert_manager.create_alert(
                slo_name=slo_name,
                severity=AlertSeverity.WARNING,
                message=f"SLO {slo_name} high burn rate: {status.burn_rate:.3f}",
                details={
                    "burn_rate": status.burn_rate,
                    "threshold": target.alert_threshold,
                    "time_to_exhaustion": (
                        status.time_to_exhaustion.total_seconds()
                        if status.time_to_exhaustion
                        else None
                    ),
                },
            )

        # Info: SLO breached but not critical
        elif status.current_value < target.target_value:
            self.alert_manager.create_alert(
                slo_name=slo_name,
                severity=AlertSeverity.INFO,
                message=f"SLO {slo_name} target missed: {status.current_value:.3f}% (target: {target.target_value}%)",
                details={
                    "current_slo": status.current_value,
                    "target_slo": target.target_value,
                    "error_budget_remaining": status.error_budget_remaining,
                },
            )


# SLO Dashboard Data Provider
class SLODashboard:
    """Provides data for SLO dashboards"""

    def __init__(self, monitor: SLOMonitor):
        self.monitor = monitor

    async def get_dashboard_data(self) -> Dict[str, Any]:
        """Get comprehensive dashboard data"""
        statuses = await self.monitor.get_all_slo_statuses()
        active_alerts = self.monitor.alert_manager.get_active_alerts()

        return {
            "slo_statuses": {
                name: {
                    "name": status.target.name,
                    "type": status.target.slo_type.value,
                    "current_value": status.current_value,
                    "target_value": status.target.target_value,
                    "error_budget_remaining": status.error_budget_remaining,
                    "burn_rate": status.burn_rate,
                    "status": status.status,
                    "time_to_exhaustion": (
                        status.time_to_exhaustion.total_seconds()
                        if status.time_to_exhaustion
                        else None
                    ),
                }
                for name, status in statuses.items()
            },
            "active_alerts": [
                {
                    "id": alert.id,
                    "slo_name": alert.slo_name,
                    "severity": alert.severity.value,
                    "message": alert.message,
                    "created_at": alert.created_at.isoformat(),
                    "details": alert.details,
                }
                for alert in active_alerts
            ],
            "summary": {
                "total_slos": len(statuses),
                "healthy_slos": sum(
                    1 for s in statuses.values() if s.status == "healthy"
                ),
                "warning_slos": sum(
                    1 for s in statuses.values() if s.status == "warning"
                ),
                "critical_slos": sum(
                    1 for s in statuses.values() if s.status == "critical"
                ),
                "active_alerts": len(active_alerts),
            },
        }
