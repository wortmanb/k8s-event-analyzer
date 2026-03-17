#!/usr/bin/env python3
"""
Kubernetes Event Analyzer - Surface actionable insights from k8s events.

A zero-dependency CLI tool that analyzes Kubernetes events and identifies
concerning patterns, frequency anomalies, and resource correlations.

Usage:
    k8s-events                    # Summary of recent events (last 1h)
    k8s-events --all              # All events, not just warnings
    k8s-events -n kube-system     # Specific namespace
    k8s-events --since 24h        # Time range
    k8s-events --watch            # Continuous monitoring
    k8s-events warnings           # Only warning events with analysis
    k8s-events pods               # Events grouped by pod
    k8s-events stats              # Event frequency statistics
    k8s-events --json             # JSON output for scripting
    k8s-events --markdown         # Markdown report

Exit codes:
    0 = No warnings
    1 = Warnings found
    2 = Critical issues detected
    3 = Error (kubectl missing, permission denied, etc.)
"""

import argparse
import json
import os
import re
import subprocess
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

# ANSI color codes for terminal output
class Colors:
    """ANSI color codes for terminal output."""
    RESET = "\033[0m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    
    RED = "\033[31m"
    GREEN = "\033[32m"
    YELLOW = "\033[33m"
    BLUE = "\033[34m"
    MAGENTA = "\033[35m"
    CYAN = "\033[36m"
    WHITE = "\033[37m"
    
    BG_RED = "\033[41m"
    BG_YELLOW = "\033[43m"
    
    @classmethod
    def disable(cls) -> None:
        """Disable all colors (for non-TTY or --no-color)."""
        for attr in dir(cls):
            if not attr.startswith('_') and attr.isupper():
                setattr(cls, attr, "")


# Critical patterns that require immediate attention
CRITICAL_PATTERNS: Dict[str, List[str]] = {
    "CrashLoopBackOff": ["CrashLoopBackOff"],
    "OOMKilled": ["OOMKilled", "OOMKilling"],
    "ImagePullBackOff": ["ImagePullBackOff", "ErrImagePull", "ErrImageNeverPull"],
    "FailedMount": ["FailedMount", "FailedAttachVolume", "FailedMapVolume"],
    "FailedScheduling": ["FailedScheduling"],
    "NodeNotReady": ["NodeNotReady", "NodeUnreachable"],
    "Evicted": ["Evicted"],
    "FailedCreate": ["FailedCreate"],
    "FailedKillPod": ["FailedKillPod"],
    "NetworkNotReady": ["NetworkNotReady"],
}

# Warning patterns that should be monitored
WARNING_PATTERNS: Dict[str, List[str]] = {
    "Unhealthy": ["Unhealthy", "ProbeWarning"],
    "BackOff": ["BackOff"],
    "FailedSync": ["FailedSync"],
    "FailedValidation": ["FailedValidation"],
    "InsufficientResources": ["Insufficient"],
}


@dataclass
class KubeEvent:
    """Represents a Kubernetes event."""
    namespace: str
    name: str
    kind: str
    reason: str
    message: str
    event_type: str  # Normal or Warning
    count: int
    first_timestamp: Optional[datetime]
    last_timestamp: Optional[datetime]
    involved_object_name: str
    involved_object_kind: str
    source_component: str
    source_host: str
    
    @property
    def age(self) -> Optional[timedelta]:
        """Calculate age of the event."""
        if self.last_timestamp:
            return datetime.now(timezone.utc) - self.last_timestamp
        return None
    
    @property
    def full_name(self) -> str:
        """Return namespace/name format."""
        return f"{self.namespace}/{self.involved_object_name}"
    
    def matches_pattern(self, patterns: List[str]) -> bool:
        """Check if event reason matches any of the given patterns."""
        return any(p.lower() in self.reason.lower() for p in patterns)


@dataclass
class EventAnalysis:
    """Results of event analysis."""
    total_events: int = 0
    warning_count: int = 0
    normal_count: int = 0
    critical_issues: Dict[str, List[KubeEvent]] = field(default_factory=dict)
    warnings_by_reason: Dict[str, List[KubeEvent]] = field(default_factory=dict)
    events_by_namespace: Dict[str, List[KubeEvent]] = field(default_factory=dict)
    events_by_pod: Dict[str, List[KubeEvent]] = field(default_factory=dict)
    reason_frequency: Dict[str, int] = field(default_factory=lambda: defaultdict(int))
    event_storms: List[Tuple[datetime, int]] = field(default_factory=list)
    has_critical: bool = False
    has_warnings: bool = False


def check_kubectl() -> Tuple[bool, str]:
    """
    Check if kubectl is available and configured.
    
    Returns:
        Tuple of (success, error_message)
    """
    try:
        result = subprocess.run(
            ["kubectl", "version", "--client", "-o", "json"],
            capture_output=True,
            text=True,
            timeout=10
        )
        if result.returncode != 0:
            return False, "kubectl not properly configured"
        
        # Check cluster connectivity
        result = subprocess.run(
            ["kubectl", "cluster-info"],
            capture_output=True,
            text=True,
            timeout=15
        )
        if result.returncode != 0:
            return False, f"Cannot connect to cluster: {result.stderr.strip()}"
        
        return True, ""
    except FileNotFoundError:
        return False, "kubectl not found in PATH"
    except subprocess.TimeoutExpired:
        return False, "kubectl command timed out"
    except Exception as e:
        return False, f"Error checking kubectl: {str(e)}"


def get_namespaces() -> List[str]:
    """Get list of all namespaces in the cluster."""
    try:
        result = subprocess.run(
            ["kubectl", "get", "namespaces", "-o", "jsonpath={.items[*].metadata.name}"],
            capture_output=True,
            text=True,
            timeout=30
        )
        if result.returncode == 0:
            return result.stdout.strip().split()
        return []
    except Exception:
        return []


def parse_k8s_timestamp(timestamp_str: Optional[str]) -> Optional[datetime]:
    """
    Parse Kubernetes timestamp string to datetime.
    
    Handles formats like:
    - 2024-01-15T10:30:00Z
    - 2024-01-15T10:30:00.123456Z
    """
    if not timestamp_str:
        return None
    
    # Try different formats
    formats = [
        "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%dT%H:%M:%S.%fZ",
        "%Y-%m-%dT%H:%M:%S%z",
    ]
    
    for fmt in formats:
        try:
            dt = datetime.strptime(timestamp_str, fmt)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt
        except ValueError:
            continue
    
    # Try ISO format as fallback
    try:
        return datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
    except ValueError:
        return None


def parse_duration(duration_str: str) -> timedelta:
    """
    Parse duration string like '1h', '30m', '24h', '7d' to timedelta.
    
    Args:
        duration_str: Duration string (e.g., '1h', '30m', '2d')
    
    Returns:
        timedelta object
    """
    match = re.match(r'^(\d+)([smhd])$', duration_str.lower())
    if not match:
        raise ValueError(f"Invalid duration format: {duration_str}")
    
    value = int(match.group(1))
    unit = match.group(2)
    
    if unit == 's':
        return timedelta(seconds=value)
    elif unit == 'm':
        return timedelta(minutes=value)
    elif unit == 'h':
        return timedelta(hours=value)
    elif unit == 'd':
        return timedelta(days=value)
    else:
        raise ValueError(f"Unknown time unit: {unit}")


def fetch_events_for_namespace(namespace: str, all_namespaces: bool = False) -> List[KubeEvent]:
    """
    Fetch events for a specific namespace.
    
    Args:
        namespace: Namespace to query (ignored if all_namespaces=True)
        all_namespaces: If True, fetch from all namespaces
    
    Returns:
        List of KubeEvent objects
    """
    cmd = ["kubectl", "get", "events", "-o", "json"]
    if all_namespaces:
        cmd.append("--all-namespaces")
    else:
        cmd.extend(["-n", namespace])
    
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        if result.returncode != 0:
            return []
        
        data = json.loads(result.stdout)
        events = []
        
        for item in data.get("items", []):
            metadata = item.get("metadata", {})
            involved_obj = item.get("involvedObject", {})
            source = item.get("source", {})
            
            event = KubeEvent(
                namespace=metadata.get("namespace", ""),
                name=metadata.get("name", ""),
                kind=item.get("kind", "Event"),
                reason=item.get("reason", ""),
                message=item.get("message", ""),
                event_type=item.get("type", "Normal"),
                count=item.get("count", 1),
                first_timestamp=parse_k8s_timestamp(item.get("firstTimestamp")),
                last_timestamp=parse_k8s_timestamp(item.get("lastTimestamp")),
                involved_object_name=involved_obj.get("name", ""),
                involved_object_kind=involved_obj.get("kind", ""),
                source_component=source.get("component", ""),
                source_host=source.get("host", ""),
            )
            events.append(event)
        
        return events
    except json.JSONDecodeError:
        return []
    except subprocess.TimeoutExpired:
        return []
    except Exception:
        return []


def fetch_all_events_parallel(namespaces: Optional[List[str]] = None, max_workers: int = 10) -> List[KubeEvent]:
    """
    Fetch events from multiple namespaces in parallel.
    
    Args:
        namespaces: List of namespaces to query. If None, queries all.
        max_workers: Maximum number of parallel workers.
    
    Returns:
        Combined list of all events.
    """
    # If no specific namespaces provided, use --all-namespaces for efficiency
    if namespaces is None:
        return fetch_events_for_namespace("", all_namespaces=True)
    
    all_events: List[KubeEvent] = []
    
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {executor.submit(fetch_events_for_namespace, ns): ns for ns in namespaces}
        
        for future in as_completed(futures):
            try:
                events = future.result()
                all_events.extend(events)
            except Exception:
                continue
    
    return all_events


def filter_events_by_time(events: List[KubeEvent], since: timedelta) -> List[KubeEvent]:
    """
    Filter events to only those within the time window.
    
    Args:
        events: List of events to filter
        since: Time window (events older than this are excluded)
    
    Returns:
        Filtered list of events
    """
    cutoff = datetime.now(timezone.utc) - since
    
    filtered = []
    for event in events:
        # Use last_timestamp if available, otherwise first_timestamp
        timestamp = event.last_timestamp or event.first_timestamp
        if timestamp and timestamp >= cutoff:
            filtered.append(event)
        elif timestamp is None:
            # Include events without timestamps (shouldn't happen often)
            filtered.append(event)
    
    return filtered


def analyze_events(events: List[KubeEvent]) -> EventAnalysis:
    """
    Analyze events and categorize them.
    
    Args:
        events: List of events to analyze
    
    Returns:
        EventAnalysis with categorized results
    """
    analysis = EventAnalysis()
    analysis.total_events = len(events)
    
    # Initialize defaultdicts
    analysis.critical_issues = defaultdict(list)
    analysis.warnings_by_reason = defaultdict(list)
    analysis.events_by_namespace = defaultdict(list)
    analysis.events_by_pod = defaultdict(list)
    analysis.reason_frequency = defaultdict(int)
    
    for event in events:
        # Count by type
        if event.event_type == "Warning":
            analysis.warning_count += 1
            analysis.has_warnings = True
        else:
            analysis.normal_count += 1
        
        # Track frequency by reason
        analysis.reason_frequency[event.reason] += event.count
        
        # Group by namespace
        analysis.events_by_namespace[event.namespace].append(event)
        
        # Group by pod (for Pod-related events)
        if event.involved_object_kind == "Pod":
            analysis.events_by_pod[event.full_name].append(event)
        
        # Check for critical patterns
        for pattern_name, patterns in CRITICAL_PATTERNS.items():
            if event.matches_pattern(patterns):
                analysis.critical_issues[pattern_name].append(event)
                analysis.has_critical = True
                break
        
        # Group warnings by reason
        if event.event_type == "Warning":
            analysis.warnings_by_reason[event.reason].append(event)
    
    # Detect event storms (more than 50 events in 5 minutes)
    analysis.event_storms = detect_event_storms(events)
    
    return analysis


def detect_event_storms(events: List[KubeEvent], 
                        window_minutes: int = 5, 
                        threshold: int = 50) -> List[Tuple[datetime, int]]:
    """
    Detect periods of unusually high event activity.
    
    Args:
        events: List of events to analyze
        window_minutes: Time window size in minutes
        threshold: Minimum events to consider a "storm"
    
    Returns:
        List of (timestamp, count) tuples for detected storms
    """
    if not events:
        return []
    
    # Get timestamps
    timestamps = []
    for event in events:
        ts = event.last_timestamp or event.first_timestamp
        if ts:
            timestamps.append(ts)
    
    if not timestamps:
        return []
    
    timestamps.sort()
    
    storms = []
    window = timedelta(minutes=window_minutes)
    
    i = 0
    while i < len(timestamps):
        window_end = timestamps[i] + window
        count = sum(1 for ts in timestamps[i:] if ts <= window_end)
        
        if count >= threshold:
            storms.append((timestamps[i], count))
            # Skip past this storm
            while i < len(timestamps) and timestamps[i] <= window_end:
                i += 1
        else:
            i += 1
    
    return storms


def format_age(td: Optional[timedelta]) -> str:
    """Format a timedelta as a human-readable age string."""
    if td is None:
        return "unknown"
    
    total_seconds = int(td.total_seconds())
    
    if total_seconds < 60:
        return f"{total_seconds}s"
    elif total_seconds < 3600:
        minutes = total_seconds // 60
        return f"{minutes}m"
    elif total_seconds < 86400:
        hours = total_seconds // 3600
        minutes = (total_seconds % 3600) // 60
        if minutes > 0:
            return f"{hours}h{minutes}m"
        return f"{hours}h"
    else:
        days = total_seconds // 86400
        hours = (total_seconds % 86400) // 3600
        if hours > 0:
            return f"{days}d{hours}h"
        return f"{days}d"


def truncate_message(message: str, max_length: int = 80) -> str:
    """Truncate message to max length with ellipsis."""
    if len(message) <= max_length:
        return message
    return message[:max_length - 3] + "..."


def print_header(title: str, char: str = "=") -> None:
    """Print a section header."""
    width = 60
    print(f"\n{Colors.BOLD}{title}{Colors.RESET}")
    print(char * width)


def print_critical_issues(analysis: EventAnalysis) -> None:
    """Print critical issues section."""
    if not analysis.critical_issues:
        return
    
    print(f"\n{Colors.RED}{Colors.BOLD}⚠️  Critical Issues (Action Required){Colors.RESET}")
    print("-" * 40)
    
    for pattern, events in sorted(analysis.critical_issues.items()):
        # Deduplicate by involved object
        unique_objects: Dict[str, KubeEvent] = {}
        for event in events:
            key = event.full_name
            if key not in unique_objects or event.count > unique_objects[key].count:
                unique_objects[key] = event
        
        print(f"  {Colors.RED}{pattern}{Colors.RESET} ({len(unique_objects)} pods)")
        
        for obj_name, event in sorted(unique_objects.items(), key=lambda x: -x[1].count):
            # Extract relevant info from message
            detail = ""
            if "restarted" in event.message.lower():
                match = re.search(r'(\d+)\s*times?', event.message)
                if match:
                    detail = f"restarted {match.group(1)} times"
            elif "image" in event.message.lower():
                match = re.search(r'image\s+"([^"]+)"', event.message)
                if match:
                    detail = f'image "{match.group(1)}" not found'
            else:
                detail = truncate_message(event.message, 50)
            
            if event.count > 1:
                detail = f"({event.count}x) {detail}"
            
            print(f"    {Colors.DIM}•{Colors.RESET} {obj_name} — {detail}")
    print()


def print_warnings(analysis: EventAnalysis, limit: int = 10) -> None:
    """Print warnings section."""
    if not analysis.warnings_by_reason:
        return
    
    print(f"\n{Colors.YELLOW}{Colors.BOLD}⚠️  Warnings{Colors.RESET}")
    print("-" * 40)
    
    # Sort by frequency
    sorted_reasons = sorted(
        analysis.warnings_by_reason.items(),
        key=lambda x: sum(e.count for e in x[1]),
        reverse=True
    )
    
    for reason, events in sorted_reasons[:limit]:
        total_count = sum(e.count for e in events)
        print(f"  {Colors.YELLOW}{reason}{Colors.RESET} ({total_count} events)")
        
        # Group similar messages
        message_groups: Dict[str, int] = defaultdict(int)
        for event in events:
            # Simplify message for grouping
            simplified = truncate_message(event.message, 60)
            message_groups[simplified] += event.count
        
        # Show top 3 messages
        for msg, count in sorted(message_groups.items(), key=lambda x: -x[1])[:3]:
            if count > 1:
                print(f"    {Colors.DIM}•{Colors.RESET} {msg} ({count})")
            else:
                print(f"    {Colors.DIM}•{Colors.RESET} {msg}")
    
    if len(sorted_reasons) > limit:
        print(f"  {Colors.DIM}... and {len(sorted_reasons) - limit} more reason types{Colors.RESET}")
    print()


def print_statistics(analysis: EventAnalysis) -> None:
    """Print event statistics section."""
    print(f"\n{Colors.CYAN}{Colors.BOLD}📊 Event Statistics{Colors.RESET}")
    print("-" * 40)
    
    # Summary line
    print(f"  Total: {Colors.BOLD}{analysis.total_events}{Colors.RESET} events | "
          f"Warnings: {Colors.YELLOW}{analysis.warning_count}{Colors.RESET} | "
          f"Normal: {Colors.GREEN}{analysis.normal_count}{Colors.RESET}")
    
    # Most active namespaces
    ns_counts = [(ns, len(events)) for ns, events in analysis.events_by_namespace.items()]
    ns_counts.sort(key=lambda x: -x[1])
    top_ns = ", ".join(f"{ns} ({count})" for ns, count in ns_counts[:3])
    if top_ns:
        print(f"  Most active namespaces: {top_ns}")
    
    # Top reasons
    top_reasons = sorted(analysis.reason_frequency.items(), key=lambda x: -x[1])[:3]
    reasons_str = ", ".join(f"{r} ({c})" for r, c in top_reasons)
    if reasons_str:
        print(f"  Top reasons: {reasons_str}")
    
    # Event storms
    if analysis.event_storms:
        print(f"\n  {Colors.RED}⚡ Event storms detected:{Colors.RESET}")
        for timestamp, count in analysis.event_storms:
            print(f"    • {timestamp.strftime('%Y-%m-%d %H:%M')} - {count} events in 5 minutes")
    
    print()


def print_pods_view(analysis: EventAnalysis) -> None:
    """Print events grouped by pod."""
    if not analysis.events_by_pod:
        print(f"\n{Colors.DIM}No pod-related events found.{Colors.RESET}")
        return
    
    print(f"\n{Colors.CYAN}{Colors.BOLD}🔍 Events by Pod{Colors.RESET}")
    print("-" * 40)
    
    # Sort by warning count
    def pod_priority(item: Tuple[str, List[KubeEvent]]) -> int:
        _, events = item
        return -sum(1 for e in events if e.event_type == "Warning")
    
    sorted_pods = sorted(analysis.events_by_pod.items(), key=pod_priority)
    
    for pod_name, events in sorted_pods[:20]:  # Limit to 20 pods
        warning_count = sum(1 for e in events if e.event_type == "Warning")
        
        if warning_count > 0:
            print(f"\n  {Colors.YELLOW}{pod_name}{Colors.RESET} ({len(events)} events, {warning_count} warnings)")
        else:
            print(f"\n  {Colors.GREEN}{pod_name}{Colors.RESET} ({len(events)} events)")
        
        # Show recent events
        sorted_events = sorted(events, key=lambda e: e.last_timestamp or datetime.min.replace(tzinfo=timezone.utc), reverse=True)
        for event in sorted_events[:5]:
            color = Colors.YELLOW if event.event_type == "Warning" else Colors.DIM
            age = format_age(event.age)
            print(f"    {color}[{age}] {event.reason}: {truncate_message(event.message, 50)}{Colors.RESET}")
    
    if len(analysis.events_by_pod) > 20:
        print(f"\n  {Colors.DIM}... and {len(analysis.events_by_pod) - 20} more pods{Colors.RESET}")
    print()


def output_json(events: List[KubeEvent], analysis: EventAnalysis) -> None:
    """Output results as JSON."""
    output = {
        "summary": {
            "total_events": analysis.total_events,
            "warning_count": analysis.warning_count,
            "normal_count": analysis.normal_count,
            "has_critical": analysis.has_critical,
            "has_warnings": analysis.has_warnings,
        },
        "critical_issues": {
            pattern: [
                {
                    "namespace": e.namespace,
                    "name": e.involved_object_name,
                    "reason": e.reason,
                    "message": e.message,
                    "count": e.count,
                    "last_seen": e.last_timestamp.isoformat() if e.last_timestamp else None,
                }
                for e in events_list
            ]
            for pattern, events_list in analysis.critical_issues.items()
        },
        "warnings_by_reason": {
            reason: len(events_list)
            for reason, events_list in analysis.warnings_by_reason.items()
        },
        "events_by_namespace": {
            ns: len(events_list)
            for ns, events_list in analysis.events_by_namespace.items()
        },
        "top_reasons": dict(sorted(analysis.reason_frequency.items(), key=lambda x: -x[1])[:10]),
        "event_storms": [
            {"timestamp": ts.isoformat(), "count": count}
            for ts, count in analysis.event_storms
        ],
    }
    
    print(json.dumps(output, indent=2))


def output_markdown(events: List[KubeEvent], analysis: EventAnalysis) -> None:
    """Output results as Markdown."""
    print("# Kubernetes Event Analysis Report")
    print(f"\n*Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}*")
    
    print("\n## Summary")
    print(f"- **Total Events:** {analysis.total_events}")
    print(f"- **Warnings:** {analysis.warning_count}")
    print(f"- **Normal:** {analysis.normal_count}")
    print(f"- **Critical Issues:** {'Yes' if analysis.has_critical else 'No'}")
    
    if analysis.critical_issues:
        print("\n## ⚠️ Critical Issues")
        for pattern, events_list in sorted(analysis.critical_issues.items()):
            print(f"\n### {pattern}")
            unique_objects: Dict[str, KubeEvent] = {}
            for event in events_list:
                key = event.full_name
                if key not in unique_objects or event.count > unique_objects[key].count:
                    unique_objects[key] = event
            
            for obj_name, event in sorted(unique_objects.items(), key=lambda x: -x[1].count):
                print(f"- `{obj_name}`: {truncate_message(event.message, 80)}")
    
    if analysis.warnings_by_reason:
        print("\n## Warnings by Reason")
        print("\n| Reason | Count |")
        print("|--------|-------|")
        for reason, events_list in sorted(analysis.warnings_by_reason.items(), 
                                          key=lambda x: -sum(e.count for e in x[1]))[:15]:
            count = sum(e.count for e in events_list)
            print(f"| {reason} | {count} |")
    
    print("\n## Event Distribution by Namespace")
    print("\n| Namespace | Events |")
    print("|-----------|--------|")
    for ns, events_list in sorted(analysis.events_by_namespace.items(), key=lambda x: -len(x[1])):
        print(f"| {ns} | {len(events_list)} |")
    
    print("\n## Top Event Reasons")
    print("\n| Reason | Count |")
    print("|--------|-------|")
    for reason, count in sorted(analysis.reason_frequency.items(), key=lambda x: -x[1])[:10]:
        print(f"| {reason} | {count} |")


def watch_events(namespace: Optional[str] = None, all_events: bool = False) -> None:
    """
    Watch events in real-time using kubectl get events -w.
    
    Args:
        namespace: Specific namespace to watch, or None for all
        all_events: If True, show all events, otherwise just warnings
    """
    cmd = ["kubectl", "get", "events", "-w", "--no-headers"]
    
    if namespace:
        cmd.extend(["-n", namespace])
    else:
        cmd.append("--all-namespaces")
    
    # Add field selector for warnings only
    if not all_events:
        cmd.extend(["--field-selector", "type=Warning"])
    
    print(f"{Colors.CYAN}Watching events (Ctrl+C to stop)...{Colors.RESET}\n")
    
    try:
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1
        )
        
        for line in process.stdout:
            line = line.strip()
            if not line:
                continue
            
            # Colorize based on content
            if "Warning" in line or any(p in line for patterns in CRITICAL_PATTERNS.values() for p in patterns):
                print(f"{Colors.YELLOW}{line}{Colors.RESET}")
            else:
                print(line)
        
        process.wait()
    except KeyboardInterrupt:
        print(f"\n{Colors.DIM}Stopped watching.{Colors.RESET}")
        process.terminate()
    except Exception as e:
        print(f"{Colors.RED}Error watching events: {e}{Colors.RESET}", file=sys.stderr)


def main() -> int:
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Analyze Kubernetes events and surface actionable insights.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  k8s-events                    Summary of recent events (last 1h)
  k8s-events --all              Include normal events, not just warnings
  k8s-events -n kube-system     Events from specific namespace
  k8s-events --since 24h        Events from last 24 hours
  k8s-events --watch            Continuous event monitoring
  k8s-events warnings           Only warning events with analysis
  k8s-events pods               Events grouped by pod
  k8s-events stats              Event frequency statistics
  k8s-events --json             JSON output for scripting
  k8s-events --markdown         Markdown report
        """
    )
    
    parser.add_argument(
        "command",
        nargs="?",
        choices=["warnings", "pods", "stats"],
        help="Subcommand: warnings, pods, or stats"
    )
    
    parser.add_argument(
        "-n", "--namespace",
        help="Specific namespace to query"
    )
    
    parser.add_argument(
        "--all", "-a",
        action="store_true",
        help="Show all events, not just warnings"
    )
    
    parser.add_argument(
        "--since",
        default="1h",
        help="Time window (e.g., 1h, 30m, 24h, 7d). Default: 1h"
    )
    
    parser.add_argument(
        "--watch", "-w",
        action="store_true",
        help="Watch events in real-time"
    )
    
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output as JSON"
    )
    
    parser.add_argument(
        "--markdown", "--md",
        action="store_true",
        help="Output as Markdown"
    )
    
    parser.add_argument(
        "--no-color",
        action="store_true",
        help="Disable colored output"
    )
    
    args = parser.parse_args()
    
    # Disable colors if requested or not a TTY
    if args.no_color or not sys.stdout.isatty() or args.json or args.markdown:
        Colors.disable()
    
    # Check kubectl availability
    ok, error = check_kubectl()
    if not ok:
        print(f"{Colors.RED}Error: {error}{Colors.RESET}", file=sys.stderr)
        return 3
    
    # Handle watch mode
    if args.watch:
        watch_events(args.namespace, args.all)
        return 0
    
    # Parse time window
    try:
        since = parse_duration(args.since)
    except ValueError as e:
        print(f"{Colors.RED}Error: {e}{Colors.RESET}", file=sys.stderr)
        return 3
    
    # Fetch events
    namespaces = [args.namespace] if args.namespace else None
    events = fetch_all_events_parallel(namespaces)
    
    if not events:
        if not args.json and not args.markdown:
            print(f"{Colors.GREEN}No events found.{Colors.RESET}")
        elif args.json:
            print(json.dumps({"events": [], "summary": {"total": 0}}))
        return 0
    
    # Filter by time
    events = filter_events_by_time(events, since)
    
    # Filter to warnings only unless --all
    if not args.all and args.command != "stats":
        original_count = len(events)
        events = [e for e in events if e.event_type == "Warning"]
        if not events and not args.json and not args.markdown:
            print(f"{Colors.GREEN}✓ No warning events in the last {args.since} "
                  f"({original_count} normal events){Colors.RESET}")
            return 0
    
    # Analyze
    analysis = analyze_events(events)
    
    # Output based on format
    if args.json:
        output_json(events, analysis)
        return 2 if analysis.has_critical else (1 if analysis.has_warnings else 0)
    
    if args.markdown:
        output_markdown(events, analysis)
        return 2 if analysis.has_critical else (1 if analysis.has_warnings else 0)
    
    # Print header
    time_desc = f"Last {args.since}" if args.since != "1h" else "Last 1h"
    print(f"\n{Colors.BOLD}Kubernetes Event Analysis ({time_desc}){Colors.RESET}")
    print("=" * 60)
    
    # Handle specific commands
    if args.command == "warnings":
        print_critical_issues(analysis)
        print_warnings(analysis)
    elif args.command == "pods":
        print_pods_view(analysis)
    elif args.command == "stats":
        print_statistics(analysis)
    else:
        # Default: show everything
        print_critical_issues(analysis)
        print_warnings(analysis, limit=5)
        print_statistics(analysis)
    
    print("=" * 60)
    
    # Return appropriate exit code
    if analysis.has_critical:
        return 2
    elif analysis.has_warnings:
        return 1
    else:
        return 0


if __name__ == "__main__":
    sys.exit(main())
