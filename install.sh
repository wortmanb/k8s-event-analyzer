#!/bin/bash
# Install script for k8s-event-analyzer
# Creates a symlink in ~/bin for easy access

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT_PATH="$SCRIPT_DIR/k8s_event_analyzer.py"
BIN_DIR="$HOME/bin"
LINK_NAME="k8s-events"

echo "Installing k8s-event-analyzer..."

# Make the script executable
chmod +x "$SCRIPT_PATH"

# Create ~/bin if it doesn't exist
if [ ! -d "$BIN_DIR" ]; then
    echo "Creating $BIN_DIR..."
    mkdir -p "$BIN_DIR"
fi

# Remove existing symlink if present
if [ -L "$BIN_DIR/$LINK_NAME" ]; then
    echo "Removing existing symlink..."
    rm "$BIN_DIR/$LINK_NAME"
elif [ -f "$BIN_DIR/$LINK_NAME" ]; then
    echo "Warning: $BIN_DIR/$LINK_NAME exists and is not a symlink. Backing up..."
    mv "$BIN_DIR/$LINK_NAME" "$BIN_DIR/$LINK_NAME.bak"
fi

# Create symlink
echo "Creating symlink: $BIN_DIR/$LINK_NAME -> $SCRIPT_PATH"
ln -s "$SCRIPT_PATH" "$BIN_DIR/$LINK_NAME"

# Check if ~/bin is in PATH
if [[ ":$PATH:" != *":$BIN_DIR:"* ]]; then
    echo ""
    echo "⚠️  Note: $BIN_DIR is not in your PATH."
    echo "   Add this to your ~/.bashrc or ~/.zshrc:"
    echo ""
    echo "   export PATH=\"\$HOME/bin:\$PATH\""
    echo ""
fi

echo ""
echo "✅ Installation complete!"
echo ""
echo "Usage:"
echo "  k8s-events                    # Summary of recent events"
echo "  k8s-events --help             # Show all options"
echo "  k8s-events warnings           # Show only warnings"
echo "  k8s-events pods               # Group events by pod"
echo "  k8s-events stats              # Event statistics"
echo "  k8s-events --watch            # Watch events in real-time"
echo ""
