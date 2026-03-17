# k8s-event-analyzer

A zero-dependency CLI tool that analyzes Kubernetes events and surfaces actionable insights.

## Features

- **Smart Event Collection**: Fetch events from all namespaces or specific ones
- **Pattern Detection**: Automatically identify concerning patterns:
  - CrashLoopBackOff / OOMKilled / FailedMount
  - ImagePullBackOff / ErrImagePull
  - FailedScheduling / NodeNotReady
  - Repeated warnings for same pod/deployment
- **Frequency Analysis**: Track which events occur most often
- **Time Analysis**: Show when events happened, detect event storms
- **Resource Correlation**: Group events by pod → deployment → namespace hierarchy
- **Multiple Output Formats**: Terminal (colored), JSON, Markdown
- **Real-time Monitoring**: Watch events as they happen

## Requirements

- Python 3.7+
- `kubectl` configured with cluster access

**No external Python dependencies required** - uses only stdlib!

## Installation

```bash
git clone https://github.com/wortmanb/k8s-event-analyzer.git
cd k8s-event-analyzer
./install.sh
```

This creates a symlink `k8s-events` in `~/bin`. Make sure `~/bin` is in your PATH.

## Usage

### Basic Usage

```bash
# Summary of recent events (last 1h, warnings only)
k8s-events

# Show all events (including Normal)
k8s-events --all

# Events from specific namespace
k8s-events -n kube-system

# Events from last 24 hours
k8s-events --since 24h

# Watch events in real-time
k8s-events --watch
```

### Subcommands

```bash
# Only warning events with detailed analysis
k8s-events warnings

# Events grouped by pod
k8s-events pods

# Event frequency statistics
k8s-events stats
```

### Output Formats

```bash
# JSON output for scripting
k8s-events --json

# Markdown report
k8s-events --markdown

# Disable colors (auto-disabled for non-TTY)
k8s-events --no-color
```

## Sample Output

```
Kubernetes Event Analysis (Last 1h)
============================================================

⚠️  Critical Issues (Action Required)
----------------------------------------
  CrashLoopBackOff (3 pods)
    • metallb/speaker-abc12 — restarted 47 times
    • default/broken-app-xyz — restarted 12 times
    • monitoring/prometheus-0 — restarted 5 times

  ImagePullBackOff (2 pods)
    • default/myapp-123 — image "ghcr.io/org/missing:v1" not found

⚠️  Warnings
----------------------------------------
  FailedScheduling (5 events)
    • Insufficient cpu (2)
    • Insufficient memory (3)

  Unhealthy (12 events)
    • Readiness probe failed: connection refused (8)
    • Liveness probe failed: timeout (4)

📊 Event Statistics
----------------------------------------
  Total: 156 events | Warnings: 23 | Normal: 133
  Most active namespaces: default (45), kube-system (38), monitoring (28)
  Top reasons: Scheduled (89), Pulled (34), Unhealthy (12)

============================================================
```

## Exit Codes

| Code | Meaning |
|------|---------|
| 0 | No warnings found |
| 1 | Warnings found |
| 2 | Critical issues detected |
| 3 | Error (kubectl missing, permission denied, etc.) |

Use in scripts:

```bash
k8s-events --json > /dev/null
case $? in
  0) echo "All clear" ;;
  1) echo "Warnings present" ;;
  2) echo "Critical issues!" ;;
  3) echo "Error running check" ;;
esac
```

## Time Formats

The `--since` flag accepts:
- `30s` - 30 seconds
- `5m` - 5 minutes
- `1h` - 1 hour (default)
- `24h` - 24 hours
- `7d` - 7 days

## Pattern Detection

The tool automatically detects these concerning patterns:

### Critical (Exit Code 2)
- `CrashLoopBackOff` - Pod crashing repeatedly
- `OOMKilled` - Out of memory
- `ImagePullBackOff` / `ErrImagePull` - Can't pull container image
- `FailedMount` / `FailedAttachVolume` - Volume issues
- `FailedScheduling` - Can't schedule pod
- `NodeNotReady` / `NodeUnreachable` - Node issues
- `Evicted` - Pod evicted
- `FailedCreate` - Can't create resource
- `NetworkNotReady` - Network issues

### Warning (Exit Code 1)
- `Unhealthy` - Health check failures
- `BackOff` - General backoff events
- `FailedSync` - Sync failures
- `InsufficientResources` - Resource constraints

## Development

### Running Tests

```bash
# Run all tests
python3 test_k8s_event_analyzer.py

# Or with pytest
python3 -m pytest test_k8s_event_analyzer.py -v
```

### Project Structure

```
k8s-event-analyzer/
├── k8s_event_analyzer.py    # Main CLI tool
├── test_k8s_event_analyzer.py  # Test suite
├── install.sh               # Installation script
└── README.md               # This file
```

## License

MIT License - feel free to use and modify.

## Contributing

Pull requests welcome! Please ensure:
- All tests pass
- Code follows existing style
- New features include tests
