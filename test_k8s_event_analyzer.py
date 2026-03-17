#!/usr/bin/env python3
"""
Test suite for k8s_event_analyzer.py

Run with: python3 -m pytest test_k8s_event_analyzer.py -v
Or directly: python3 test_k8s_event_analyzer.py
"""

import json
import sys
import unittest
from datetime import datetime, timedelta, timezone
from io import StringIO
from unittest.mock import MagicMock, patch

# Import the module under test
import k8s_event_analyzer as analyzer


class TestParseK8sTimestamp(unittest.TestCase):
    """Tests for parse_k8s_timestamp function."""
    
    def test_standard_format(self):
        """Test standard ISO format without microseconds."""
        result = analyzer.parse_k8s_timestamp("2024-01-15T10:30:00Z")
        self.assertIsNotNone(result)
        self.assertEqual(result.year, 2024)
        self.assertEqual(result.month, 1)
        self.assertEqual(result.day, 15)
        self.assertEqual(result.hour, 10)
        self.assertEqual(result.minute, 30)
        self.assertEqual(result.tzinfo, timezone.utc)
    
    def test_with_microseconds(self):
        """Test format with microseconds."""
        result = analyzer.parse_k8s_timestamp("2024-01-15T10:30:00.123456Z")
        self.assertIsNotNone(result)
        self.assertEqual(result.microsecond, 123456)
    
    def test_none_input(self):
        """Test with None input."""
        result = analyzer.parse_k8s_timestamp(None)
        self.assertIsNone(result)
    
    def test_empty_string(self):
        """Test with empty string."""
        result = analyzer.parse_k8s_timestamp("")
        self.assertIsNone(result)
    
    def test_invalid_format(self):
        """Test with invalid format."""
        result = analyzer.parse_k8s_timestamp("not-a-timestamp")
        self.assertIsNone(result)


class TestParseDuration(unittest.TestCase):
    """Tests for parse_duration function."""
    
    def test_hours(self):
        """Test parsing hours."""
        result = analyzer.parse_duration("1h")
        self.assertEqual(result, timedelta(hours=1))
        
        result = analyzer.parse_duration("24h")
        self.assertEqual(result, timedelta(hours=24))
    
    def test_minutes(self):
        """Test parsing minutes."""
        result = analyzer.parse_duration("30m")
        self.assertEqual(result, timedelta(minutes=30))
    
    def test_seconds(self):
        """Test parsing seconds."""
        result = analyzer.parse_duration("60s")
        self.assertEqual(result, timedelta(seconds=60))
    
    def test_days(self):
        """Test parsing days."""
        result = analyzer.parse_duration("7d")
        self.assertEqual(result, timedelta(days=7))
    
    def test_case_insensitive(self):
        """Test case insensitivity."""
        result = analyzer.parse_duration("1H")
        self.assertEqual(result, timedelta(hours=1))
    
    def test_invalid_format(self):
        """Test with invalid format."""
        with self.assertRaises(ValueError):
            analyzer.parse_duration("invalid")
    
    def test_invalid_unit(self):
        """Test with invalid unit."""
        with self.assertRaises(ValueError):
            analyzer.parse_duration("10x")


class TestKubeEvent(unittest.TestCase):
    """Tests for KubeEvent dataclass."""
    
    def create_event(self, **kwargs) -> analyzer.KubeEvent:
        """Create a test event with default values."""
        defaults = {
            "namespace": "default",
            "name": "test-event-abc",
            "kind": "Event",
            "reason": "TestReason",
            "message": "Test message",
            "event_type": "Warning",
            "count": 1,
            "first_timestamp": datetime.now(timezone.utc),
            "last_timestamp": datetime.now(timezone.utc),
            "involved_object_name": "test-pod",
            "involved_object_kind": "Pod",
            "source_component": "kubelet",
            "source_host": "node1",
        }
        defaults.update(kwargs)
        return analyzer.KubeEvent(**defaults)
    
    def test_full_name(self):
        """Test full_name property."""
        event = self.create_event(namespace="kube-system", involved_object_name="my-pod")
        self.assertEqual(event.full_name, "kube-system/my-pod")
    
    def test_age_calculation(self):
        """Test age property."""
        event = self.create_event(
            last_timestamp=datetime.now(timezone.utc) - timedelta(hours=2)
        )
        age = event.age
        self.assertIsNotNone(age)
        # Should be approximately 2 hours
        self.assertGreater(age.total_seconds(), 7100)  # ~2h in seconds
        self.assertLess(age.total_seconds(), 7300)
    
    def test_age_none_timestamp(self):
        """Test age when timestamp is None."""
        event = self.create_event(last_timestamp=None)
        self.assertIsNone(event.age)
    
    def test_matches_pattern(self):
        """Test pattern matching."""
        event = self.create_event(reason="CrashLoopBackOff")
        self.assertTrue(event.matches_pattern(["CrashLoopBackOff"]))
        self.assertFalse(event.matches_pattern(["ImagePullBackOff"]))
    
    def test_matches_pattern_case_insensitive(self):
        """Test pattern matching is case insensitive."""
        event = self.create_event(reason="crashloopbackoff")
        self.assertTrue(event.matches_pattern(["CrashLoopBackOff"]))


class TestFormatAge(unittest.TestCase):
    """Tests for format_age function."""
    
    def test_seconds(self):
        """Test formatting seconds."""
        result = analyzer.format_age(timedelta(seconds=30))
        self.assertEqual(result, "30s")
    
    def test_minutes(self):
        """Test formatting minutes."""
        result = analyzer.format_age(timedelta(minutes=5))
        self.assertEqual(result, "5m")
    
    def test_hours(self):
        """Test formatting hours."""
        result = analyzer.format_age(timedelta(hours=3))
        self.assertEqual(result, "3h")
    
    def test_hours_and_minutes(self):
        """Test formatting hours with minutes."""
        result = analyzer.format_age(timedelta(hours=2, minutes=30))
        self.assertEqual(result, "2h30m")
    
    def test_days(self):
        """Test formatting days."""
        result = analyzer.format_age(timedelta(days=3))
        self.assertEqual(result, "3d")
    
    def test_days_and_hours(self):
        """Test formatting days with hours."""
        result = analyzer.format_age(timedelta(days=2, hours=5))
        self.assertEqual(result, "2d5h")
    
    def test_none(self):
        """Test with None input."""
        result = analyzer.format_age(None)
        self.assertEqual(result, "unknown")


class TestTruncateMessage(unittest.TestCase):
    """Tests for truncate_message function."""
    
    def test_short_message(self):
        """Test message that doesn't need truncation."""
        result = analyzer.truncate_message("Short message", 80)
        self.assertEqual(result, "Short message")
    
    def test_long_message(self):
        """Test message that needs truncation."""
        long_msg = "A" * 100
        result = analyzer.truncate_message(long_msg, 80)
        self.assertEqual(len(result), 80)
        self.assertTrue(result.endswith("..."))
    
    def test_exact_length(self):
        """Test message at exact max length."""
        msg = "A" * 80
        result = analyzer.truncate_message(msg, 80)
        self.assertEqual(result, msg)


class TestEventAnalysis(unittest.TestCase):
    """Tests for analyze_events function."""
    
    def create_event(self, **kwargs) -> analyzer.KubeEvent:
        """Create a test event with default values."""
        defaults = {
            "namespace": "default",
            "name": "test-event",
            "kind": "Event",
            "reason": "TestReason",
            "message": "Test message",
            "event_type": "Normal",
            "count": 1,
            "first_timestamp": datetime.now(timezone.utc),
            "last_timestamp": datetime.now(timezone.utc),
            "involved_object_name": "test-pod",
            "involved_object_kind": "Pod",
            "source_component": "kubelet",
            "source_host": "node1",
        }
        defaults.update(kwargs)
        return analyzer.KubeEvent(**defaults)
    
    def test_empty_events(self):
        """Test analysis with no events."""
        analysis = analyzer.analyze_events([])
        self.assertEqual(analysis.total_events, 0)
        self.assertEqual(analysis.warning_count, 0)
        self.assertFalse(analysis.has_critical)
        self.assertFalse(analysis.has_warnings)
    
    def test_count_warnings(self):
        """Test warning counting."""
        events = [
            self.create_event(event_type="Warning"),
            self.create_event(event_type="Normal"),
            self.create_event(event_type="Warning"),
        ]
        analysis = analyzer.analyze_events(events)
        self.assertEqual(analysis.total_events, 3)
        self.assertEqual(analysis.warning_count, 2)
        self.assertEqual(analysis.normal_count, 1)
        self.assertTrue(analysis.has_warnings)
    
    def test_critical_detection(self):
        """Test critical issue detection."""
        events = [
            self.create_event(reason="CrashLoopBackOff", event_type="Warning"),
        ]
        analysis = analyzer.analyze_events(events)
        self.assertTrue(analysis.has_critical)
        self.assertIn("CrashLoopBackOff", analysis.critical_issues)
    
    def test_namespace_grouping(self):
        """Test grouping by namespace."""
        events = [
            self.create_event(namespace="default"),
            self.create_event(namespace="default"),
            self.create_event(namespace="kube-system"),
        ]
        analysis = analyzer.analyze_events(events)
        self.assertEqual(len(analysis.events_by_namespace["default"]), 2)
        self.assertEqual(len(analysis.events_by_namespace["kube-system"]), 1)
    
    def test_reason_frequency(self):
        """Test reason frequency tracking."""
        events = [
            self.create_event(reason="Scheduled", count=3),
            self.create_event(reason="Pulled", count=2),
            self.create_event(reason="Scheduled", count=1),
        ]
        analysis = analyzer.analyze_events(events)
        self.assertEqual(analysis.reason_frequency["Scheduled"], 4)
        self.assertEqual(analysis.reason_frequency["Pulled"], 2)


class TestFilterEventsByTime(unittest.TestCase):
    """Tests for filter_events_by_time function."""
    
    def create_event(self, hours_ago: int) -> analyzer.KubeEvent:
        """Create an event from N hours ago."""
        timestamp = datetime.now(timezone.utc) - timedelta(hours=hours_ago)
        return analyzer.KubeEvent(
            namespace="default",
            name="test-event",
            kind="Event",
            reason="Test",
            message="Test",
            event_type="Normal",
            count=1,
            first_timestamp=timestamp,
            last_timestamp=timestamp,
            involved_object_name="test-pod",
            involved_object_kind="Pod",
            source_component="kubelet",
            source_host="node1",
        )
    
    def test_filter_by_time(self):
        """Test filtering events by time window."""
        events = [
            self.create_event(hours_ago=0),  # Now
            self.create_event(hours_ago=2),  # 2 hours ago
            self.create_event(hours_ago=5),  # 5 hours ago
        ]
        
        # Filter to last 3 hours
        filtered = analyzer.filter_events_by_time(events, timedelta(hours=3))
        self.assertEqual(len(filtered), 2)
    
    def test_filter_empty_list(self):
        """Test filtering empty event list."""
        filtered = analyzer.filter_events_by_time([], timedelta(hours=1))
        self.assertEqual(len(filtered), 0)


class TestDetectEventStorms(unittest.TestCase):
    """Tests for detect_event_storms function."""
    
    def create_event_at(self, minutes_ago: int) -> analyzer.KubeEvent:
        """Create an event from N minutes ago."""
        timestamp = datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)
        return analyzer.KubeEvent(
            namespace="default",
            name="test-event",
            kind="Event",
            reason="Test",
            message="Test",
            event_type="Normal",
            count=1,
            first_timestamp=timestamp,
            last_timestamp=timestamp,
            involved_object_name="test-pod",
            involved_object_kind="Pod",
            source_component="kubelet",
            source_host="node1",
        )
    
    def test_detect_storm(self):
        """Test detection of event storm."""
        # Create 60 events in 5 minutes (threshold is 50)
        events = [self.create_event_at(i % 5) for i in range(60)]
        storms = analyzer.detect_event_storms(events, window_minutes=5, threshold=50)
        self.assertEqual(len(storms), 1)
    
    def test_no_storm(self):
        """Test when there's no storm."""
        # Create 30 events spread over time
        events = [self.create_event_at(i * 10) for i in range(30)]
        storms = analyzer.detect_event_storms(events, window_minutes=5, threshold=50)
        self.assertEqual(len(storms), 0)
    
    def test_empty_events(self):
        """Test with empty event list."""
        storms = analyzer.detect_event_storms([])
        self.assertEqual(len(storms), 0)


class TestColors(unittest.TestCase):
    """Tests for Colors class."""
    
    def test_disable_colors(self):
        """Test disabling colors."""
        # Save original values
        original_red = analyzer.Colors.RED
        
        analyzer.Colors.disable()
        
        self.assertEqual(analyzer.Colors.RED, "")
        self.assertEqual(analyzer.Colors.BOLD, "")
        
        # Restore for other tests
        analyzer.Colors.RED = original_red


class TestCheckKubectl(unittest.TestCase):
    """Tests for check_kubectl function."""
    
    @patch('subprocess.run')
    def test_kubectl_not_found(self, mock_run):
        """Test when kubectl is not found."""
        mock_run.side_effect = FileNotFoundError()
        ok, error = analyzer.check_kubectl()
        self.assertFalse(ok)
        self.assertIn("not found", error.lower())
    
    @patch('subprocess.run')
    def test_kubectl_timeout(self, mock_run):
        """Test when kubectl times out."""
        import subprocess
        mock_run.side_effect = subprocess.TimeoutExpired("kubectl", 10)
        ok, error = analyzer.check_kubectl()
        self.assertFalse(ok)
        self.assertIn("timed out", error.lower())


class TestIntegration(unittest.TestCase):
    """Integration tests (require kubectl and cluster access)."""
    
    @unittest.skipUnless(
        analyzer.check_kubectl()[0],
        "Skipping integration tests - kubectl not available"
    )
    def test_fetch_events(self):
        """Test fetching events from cluster."""
        events = analyzer.fetch_all_events_parallel()
        # Just verify it returns a list (may be empty)
        self.assertIsInstance(events, list)
    
    @unittest.skipUnless(
        analyzer.check_kubectl()[0],
        "Skipping integration tests - kubectl not available"
    )
    def test_get_namespaces(self):
        """Test fetching namespaces."""
        namespaces = analyzer.get_namespaces()
        self.assertIsInstance(namespaces, list)
        # Should have at least default and kube-system
        self.assertIn("default", namespaces)


def run_tests():
    """Run all tests."""
    loader = unittest.TestLoader()
    suite = loader.loadTestsFromModule(sys.modules[__name__])
    
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(run_tests())
