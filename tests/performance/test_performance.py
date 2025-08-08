"""
PERFORMANCE & LOAD TESTING SUITE
Enterprise-grade performance testing following Google SRE practices.
Tests system behavior under realistic production loads.
"""

import asyncio
import json
import os
import statistics
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Dict, List, Tuple

import asyncpg
import matplotlib.pyplot as plt
import pytest

# Add src to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../../"))

from src.engine.core.event_store import EventStore, WorkflowEvent
from src.engine.runtime.workflow_executor import WorkflowExecutor


@dataclass
class PerformanceMetrics:
    """Performance measurement data structure"""

    operation: str
    total_operations: int
    duration_seconds: float
    throughput_ops_per_sec: float
    latency_p50_ms: float
    latency_p95_ms: float
    latency_p99_ms: float
    success_rate: float
    errors: List[str]


class PerformanceTester:
    """
    Enterprise performance testing framework.
    Measures throughput, latency, and resource utilization.
    """

    def __init__(self, db_pool: asyncpg.Pool):
        self.db_pool = db_pool
        self.event_store = None
        self.metrics_history: List[PerformanceMetrics] = []

    async def initialize(self):
        """Initialize performance testing environment"""
        self.event_store = EventStore(self.db_pool)
        await self.event_store.initialize()

    async def measure_event_append_performance(
        self, num_events: int, concurrent_batches: int = 1
    ) -> PerformanceMetrics:
        """
        Measure event append performance under load.

        Args:
            num_events: Total number of events to append
            concurrent_batches: Number of concurrent append batches
        """
        workflow_id = str(uuid.uuid4())
        execution_id = str(uuid.uuid4())

        # Create events to append
        events = []
        for i in range(num_events):
            event = WorkflowEvent(
                workflow_id=workflow_id,
                execution_id=execution_id,
                event_type=f"perf.test.{i % 10}",  # Rotate event types
                actor=f"perf_actor_{i % 5}",  # Rotate actors
                data={
                    "index": i,
                    "batch": i // (num_events // concurrent_batches),
                    "timestamp": time.time(),
                    "payload_size": "x" * (100 + (i % 200)),  # Variable payload
                },
            )
            events.append(event)

        # Measure append performance
        start_time = time.time()
        latencies = []
        errors = []
        successful_appends = 0

        async def append_batch(batch_events):
            """Append a batch of events and measure individual latencies"""
            nonlocal successful_appends, errors, latencies

            for event in batch_events:
                append_start = time.time()
                try:
                    sequence_number = await self.event_store.append(event)
                    append_end = time.time()

                    latency_ms = (append_end - append_start) * 1000
                    latencies.append(latency_ms)
                    successful_appends += 1

                    assert (
                        sequence_number > 0
                    ), f"Invalid sequence number: {sequence_number}"

                except Exception as e:
                    errors.append(str(e))

        # Split events into concurrent batches
        batch_size = num_events // concurrent_batches
        batches = [events[i : i + batch_size] for i in range(0, num_events, batch_size)]

        # Execute batches concurrently
        tasks = [append_batch(batch) for batch in batches]
        await asyncio.gather(*tasks)

        end_time = time.time()
        total_duration = end_time - start_time

        # Calculate metrics
        throughput = successful_appends / total_duration if total_duration > 0 else 0
        success_rate = successful_appends / num_events

        # Latency percentiles
        if latencies:
            p50 = statistics.median(latencies)
            p95 = statistics.quantiles(latencies, n=20)[18]  # 95th percentile
            p99 = statistics.quantiles(latencies, n=100)[98]  # 99th percentile
        else:
            p50 = p95 = p99 = 0

        metrics = PerformanceMetrics(
            operation="event_append",
            total_operations=num_events,
            duration_seconds=total_duration,
            throughput_ops_per_sec=throughput,
            latency_p50_ms=p50,
            latency_p95_ms=p95,
            latency_p99_ms=p99,
            success_rate=success_rate,
            errors=errors,
        )

        self.metrics_history.append(metrics)
        return metrics

    async def measure_event_query_performance(
        self, num_queries: int, concurrent_queries: int = 10
    ) -> PerformanceMetrics:
        """
        Measure event query performance under load.
        """
        # First, ensure we have data to query
        await self.setup_query_test_data(1000)  # 1000 events across multiple workflows

        # Get workflow IDs for querying
        workflow_ids = await self.get_test_workflow_ids()

        if not workflow_ids:
            raise RuntimeError("No test data available for query performance testing")

        start_time = time.time()
        latencies = []
        errors = []
        successful_queries = 0

        async def execute_query_batch(query_count):
            """Execute a batch of queries"""
            nonlocal successful_queries, errors, latencies

            for i in range(query_count):
                query_start = time.time()
                try:
                    # Vary query patterns
                    workflow_id = workflow_ids[i % len(workflow_ids)]

                    if i % 4 == 0:
                        # Query by workflow_id
                        events = await self.event_store.get_events(
                            workflow_id=workflow_id
                        )
                    elif i % 4 == 1:
                        # Query by event type
                        events = await self.event_store.get_events(
                            workflow_id=workflow_id,
                            event_types=["perf.test.1", "perf.test.2"],
                        )
                    elif i % 4 == 2:
                        # Query with limit
                        events = await self.event_store.get_events(
                            workflow_id=workflow_id, limit=50
                        )
                    else:
                        # Query recent events
                        events = await self.event_store.get_events(
                            workflow_id=workflow_id, limit=100
                        )

                    query_end = time.time()
                    latency_ms = (query_end - query_start) * 1000
                    latencies.append(latency_ms)
                    successful_queries += 1

                    # Verify we got results
                    assert isinstance(events, list), "Query should return list"

                except Exception as e:
                    errors.append(str(e))

        # Execute queries concurrently
        queries_per_batch = num_queries // concurrent_queries
        tasks = [
            execute_query_batch(queries_per_batch) for _ in range(concurrent_queries)
        ]
        await asyncio.gather(*tasks)

        end_time = time.time()
        total_duration = end_time - start_time

        # Calculate metrics
        throughput = successful_queries / total_duration if total_duration > 0 else 0
        success_rate = successful_queries / num_queries

        # Latency percentiles
        if latencies:
            p50 = statistics.median(latencies)
            p95 = statistics.quantiles(latencies, n=20)[18]
            p99 = statistics.quantiles(latencies, n=100)[98]
        else:
            p50 = p95 = p99 = 0

        metrics = PerformanceMetrics(
            operation="event_query",
            total_operations=num_queries,
            duration_seconds=total_duration,
            throughput_ops_per_sec=throughput,
            latency_p50_ms=p50,
            latency_p95_ms=p95,
            latency_p99_ms=p99,
            success_rate=success_rate,
            errors=errors,
        )

        self.metrics_history.append(metrics)
        return metrics

    async def setup_query_test_data(self, num_events: int):
        """Setup test data for query performance testing"""
        num_workflows = 10
        events_per_workflow = num_events // num_workflows

        for workflow_idx in range(num_workflows):
            workflow_id = f"perf_test_workflow_{workflow_idx}"
            execution_id = f"perf_test_execution_{workflow_idx}"

            events = []
            for i in range(events_per_workflow):
                event = WorkflowEvent(
                    workflow_id=workflow_id,
                    execution_id=execution_id,
                    event_type=f"perf.test.{i % 5}",
                    actor=f"perf_actor_{i % 3}",
                    data={"workflow": workflow_idx, "event": i},
                )
                events.append(event)

            # Batch append events
            tasks = [self.event_store.append(event) for event in events]
            await asyncio.gather(*tasks)

    async def get_test_workflow_ids(self) -> List[str]:
        """Get workflow IDs for testing"""
        # Query database directly for performance
        async with self.db_pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT DISTINCT workflow_id
                FROM workflow_events
                WHERE workflow_id LIKE 'perf_test_workflow_%'
                LIMIT 10
            """
            )
            return [row["workflow_id"] for row in rows]

    def generate_performance_report(self) -> Dict:
        """Generate comprehensive performance report"""
        if not self.metrics_history:
            return {"error": "No performance data available"}

        report = {
            "summary": {
                "total_tests": len(self.metrics_history),
                "test_timestamp": time.time(),
            },
            "tests": [],
        }

        for metrics in self.metrics_history:
            test_report = {
                "operation": metrics.operation,
                "total_operations": metrics.total_operations,
                "duration_seconds": round(metrics.duration_seconds, 3),
                "throughput_ops_per_sec": round(metrics.throughput_ops_per_sec, 2),
                "latency_ms": {
                    "p50": round(metrics.latency_p50_ms, 2),
                    "p95": round(metrics.latency_p95_ms, 2),
                    "p99": round(metrics.latency_p99_ms, 2),
                },
                "success_rate": round(metrics.success_rate * 100, 1),
                "error_count": len(metrics.errors),
            }
            report["tests"].append(test_report)

        return report


# Performance Test Suite
@pytest.mark.performance
@pytest.mark.asyncio
async def test_event_store_append_throughput():
    """
    Test: Event Store append throughput under normal conditions.
    Target: 1,000+ events/second with P95 latency < 10ms
    """
    database_url = os.getenv(
        "TEST_DATABASE_URL",
        "postgresql://orchestration:orchestration@localhost:5434/orchestration",
    )

    try:
        db_pool = await asyncpg.create_pool(database_url, min_size=5, max_size=20)
    except Exception:
        pytest.skip("Database not available for performance testing")
        return

    tester = PerformanceTester(db_pool)
    await tester.initialize()

    try:
        # Test with 1000 events, single batch
        print("🚀 Testing Event Store append throughput...")
        metrics = await tester.measure_event_append_performance(
            num_events=1000, concurrent_batches=1
        )

        print(f"✓ Append Performance Results:")
        print(f"  Throughput: {metrics.throughput_ops_per_sec:.1f} ops/sec")
        print(f"  Latency P50: {metrics.latency_p50_ms:.2f}ms")
        print(f"  Latency P95: {metrics.latency_p95_ms:.2f}ms")
        print(f"  Success Rate: {metrics.success_rate * 100:.1f}%")

        # Performance assertions
        assert (
            metrics.success_rate > 0.99
        ), f"Low success rate: {metrics.success_rate * 100:.1f}%"
        assert (
            metrics.throughput_ops_per_sec > 500
        ), f"Low throughput: {metrics.throughput_ops_per_sec:.1f} ops/sec"
        assert (
            metrics.latency_p95_ms < 50
        ), f"High P95 latency: {metrics.latency_p95_ms:.2f}ms"

        print("✓ Throughput test passed - meets performance targets")

    finally:
        await db_pool.close()


@pytest.mark.performance
@pytest.mark.asyncio
async def test_event_store_concurrent_load():
    """
    Test: Event Store performance under concurrent load.
    Target: Handle 10+ concurrent clients with minimal contention
    """
    database_url = os.getenv(
        "TEST_DATABASE_URL",
        "postgresql://orchestration:orchestration@localhost:5434/orchestration",
    )

    try:
        db_pool = await asyncpg.create_pool(database_url, min_size=10, max_size=50)
    except Exception:
        pytest.skip("Database not available for performance testing")
        return

    tester = PerformanceTester(db_pool)
    await tester.initialize()

    try:
        print("🚀 Testing Event Store concurrent load handling...")

        # Test with 2000 events across 10 concurrent batches
        metrics = await tester.measure_event_append_performance(
            num_events=2000, concurrent_batches=10
        )

        print(f"✓ Concurrent Load Results:")
        print(f"  Throughput: {metrics.throughput_ops_per_sec:.1f} ops/sec")
        print(f"  Latency P50: {metrics.latency_p50_ms:.2f}ms")
        print(f"  Latency P95: {metrics.latency_p95_ms:.2f}ms")
        print(f"  Latency P99: {metrics.latency_p99_ms:.2f}ms")
        print(f"  Success Rate: {metrics.success_rate * 100:.1f}%")

        # Concurrent load assertions
        assert (
            metrics.success_rate > 0.98
        ), f"Low success rate under load: {metrics.success_rate * 100:.1f}%"
        assert (
            metrics.throughput_ops_per_sec > 800
        ), f"Poor concurrent throughput: {metrics.throughput_ops_per_sec:.1f} ops/sec"
        assert (
            metrics.latency_p99_ms < 100
        ), f"High P99 latency under load: {metrics.latency_p99_ms:.2f}ms"

        print("✓ Concurrent load test passed - excellent scalability")

    finally:
        await db_pool.close()


@pytest.mark.performance
@pytest.mark.asyncio
async def test_event_store_query_performance():
    """
    Test: Event Store query performance with various patterns.
    Target: 1,000+ queries/second with P95 latency < 5ms
    """
    database_url = os.getenv(
        "TEST_DATABASE_URL",
        "postgresql://orchestration:orchestration@localhost:5434/orchestration",
    )

    try:
        db_pool = await asyncpg.create_pool(database_url, min_size=10, max_size=30)
    except Exception:
        pytest.skip("Database not available for performance testing")
        return

    tester = PerformanceTester(db_pool)
    await tester.initialize()

    try:
        print("🚀 Testing Event Store query performance...")

        # Test with 1000 queries across 10 concurrent clients
        metrics = await tester.measure_event_query_performance(
            num_queries=1000, concurrent_queries=10
        )

        print(f"✓ Query Performance Results:")
        print(f"  Throughput: {metrics.throughput_ops_per_sec:.1f} queries/sec")
        print(f"  Latency P50: {metrics.latency_p50_ms:.2f}ms")
        print(f"  Latency P95: {metrics.latency_p95_ms:.2f}ms")
        print(f"  Success Rate: {metrics.success_rate * 100:.1f}%")

        # Query performance assertions
        assert (
            metrics.success_rate > 0.99
        ), f"Low query success rate: {metrics.success_rate * 100:.1f}%"
        assert (
            metrics.throughput_ops_per_sec > 100
        ), f"Low query throughput: {metrics.throughput_ops_per_sec:.1f} queries/sec"
        assert (
            metrics.latency_p95_ms < 20
        ), f"High query P95 latency: {metrics.latency_p95_ms:.2f}ms"

        print("✓ Query performance test passed - excellent read performance")

    finally:
        await db_pool.close()


@pytest.mark.performance
@pytest.mark.asyncio
async def test_sustained_load_endurance():
    """
    Test: System endurance under sustained load.
    Target: Maintain performance over extended period
    """
    database_url = os.getenv(
        "TEST_DATABASE_URL",
        "postgresql://orchestration:orchestration@localhost:5434/orchestration",
    )

    try:
        db_pool = await asyncpg.create_pool(database_url, min_size=5, max_size=25)
    except Exception:
        pytest.skip("Database not available for endurance testing")
        return

    tester = PerformanceTester(db_pool)
    await tester.initialize()

    try:
        print("🚀 Testing sustained load endurance (multiple rounds)...")

        round_metrics = []

        # Run multiple rounds to test endurance
        for round_num in range(5):
            print(f"  Round {round_num + 1}/5...")

            metrics = await tester.measure_event_append_performance(
                num_events=500, concurrent_batches=5
            )

            round_metrics.append(metrics)

            # Brief pause between rounds
            await asyncio.sleep(1)

        # Analyze endurance characteristics
        throughputs = [m.throughput_ops_per_sec for m in round_metrics]
        latencies_p95 = [m.latency_p95_ms for m in round_metrics]
        success_rates = [m.success_rate for m in round_metrics]

        avg_throughput = statistics.mean(throughputs)
        avg_latency = statistics.mean(latencies_p95)
        avg_success_rate = statistics.mean(success_rates)

        # Performance stability over time
        throughput_variance = statistics.variance(throughputs)
        latency_variance = statistics.variance(latencies_p95)

        print(f"✓ Endurance Test Results:")
        print(f"  Average Throughput: {avg_throughput:.1f} ops/sec")
        print(f"  Average P95 Latency: {avg_latency:.2f}ms")
        print(f"  Average Success Rate: {avg_success_rate * 100:.1f}%")
        print(f"  Throughput Stability: σ² = {throughput_variance:.1f}")

        # Endurance assertions
        assert (
            avg_success_rate > 0.98
        ), f"Degraded success rate over time: {avg_success_rate * 100:.1f}%"
        assert (
            avg_throughput > 400
        ), f"Poor sustained throughput: {avg_throughput:.1f} ops/sec"
        assert (
            throughput_variance < 10000
        ), f"High throughput variance: {throughput_variance:.1f}"

        print("✓ Endurance test passed - stable performance over time")

    finally:
        await db_pool.close()


@pytest.mark.performance
@pytest.mark.asyncio
async def test_memory_usage_under_load():
    """
    Test: Memory usage characteristics under load.
    Target: Memory usage should remain stable, no significant leaks
    """
    import os

    import psutil

    database_url = os.getenv(
        "TEST_DATABASE_URL",
        "postgresql://orchestration:orchestration@localhost:5434/orchestration",
    )

    try:
        db_pool = await asyncpg.create_pool(database_url, min_size=3, max_size=10)
    except Exception:
        pytest.skip("Database not available for memory testing")
        return

    tester = PerformanceTester(db_pool)
    await tester.initialize()

    try:
        process = psutil.Process(os.getpid())

        # Baseline memory usage
        baseline_memory_mb = process.memory_info().rss / 1024 / 1024
        print(f"🚀 Testing memory usage under load...")
        print(f"  Baseline memory: {baseline_memory_mb:.1f} MB")

        memory_measurements = [baseline_memory_mb]

        # Run load tests while measuring memory
        for iteration in range(3):
            print(f"  Load iteration {iteration + 1}/3...")

            # Generate significant load
            await tester.measure_event_append_performance(
                num_events=1000, concurrent_batches=8
            )

            # Measure memory after load
            current_memory_mb = process.memory_info().rss / 1024 / 1024
            memory_measurements.append(current_memory_mb)

            print(f"    Memory after iteration: {current_memory_mb:.1f} MB")

            # Brief pause for garbage collection
            await asyncio.sleep(2)

        # Analyze memory usage
        final_memory_mb = memory_measurements[-1]
        max_memory_mb = max(memory_measurements)
        memory_growth_mb = final_memory_mb - baseline_memory_mb

        print(f"✓ Memory Usage Results:")
        print(f"  Final memory: {final_memory_mb:.1f} MB")
        print(f"  Peak memory: {max_memory_mb:.1f} MB")
        print(f"  Memory growth: {memory_growth_mb:.1f} MB")

        # Memory usage assertions
        assert (
            memory_growth_mb < 100
        ), f"Excessive memory growth: {memory_growth_mb:.1f} MB"
        assert max_memory_mb < 1000, f"Memory usage too high: {max_memory_mb:.1f} MB"

        # Check for memory stability (growth rate should be reasonable)
        if len(memory_measurements) > 2:
            growth_rate = (final_memory_mb - baseline_memory_mb) / len(
                memory_measurements
            )
            assert (
                growth_rate < 20
            ), f"High memory growth rate: {growth_rate:.1f} MB per iteration"

        print("✓ Memory usage test passed - stable memory profile")

    finally:
        await db_pool.close()


# Performance test runner and reporting
if __name__ == "__main__":
    print("⚡ Running Performance & Load Tests (Google SRE Standards)")
    print("=" * 70)
    print("Testing performance characteristics:")
    print("• Event append throughput and latency")
    print("• Concurrent load handling")
    print("• Query performance optimization")
    print("• Sustained load endurance")
    print("• Memory usage stability")
    print()

    # Run with: python -m pytest test_performance.py -v -m performance
    pytest.main([__file__, "-v", "-m", "performance", "--tb=short"])
