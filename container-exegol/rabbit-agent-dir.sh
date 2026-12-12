#!/bin/sh
# Ensure every Rabbit worker agent dir has the tool index in its system prompt
for d in /tmp/rabbit-pi/*/; do
    [ -d "$d" ] || continue
    [ -f "$d/APPEND_SYSTEM.md" ] || cp /opt/rabbit/APPEND_SYSTEM.md "$d/APPEND_SYSTEM.md" 2>/dev/null
done
