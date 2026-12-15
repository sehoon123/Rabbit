# Workspace

* The current directory is the shared workspace across parallel workers. Prefix temp files and `tmux` session names with your Step ID (from `# Current Step`, e.g., `s003_`) to avoid collisions.
* Pre-installed Kali tools, templates, and binaries include `/home/kali/tools`, `/home/kali/pocs`, `/home/kali/knowledges`, `/home/kali/.local/nuclei-templates`, `/usr/share/chisel-common-binaries`, and `/usr/share/wordlists`.
* For persistent interactive sessions, tunnels, or passive listeners shared across steps, run them inside a named `tmux` session and record the exact session name and reattach command in your final Fact—never leave unattended active polling, scanning, or auto-retry loops running after your step ends.
* When starting local listeners or HTTP servers, bind ephemeral/unique ports to avoid conflicting with sibling workers, and verify your reachable container/host IP before setting up callbacks.
* Before starting CPU-heavy offline jobs or slow recursive scans in this shared container, check active jobs (`ps`) and bound threads, rate, and duration so sibling workers and shared target queues are not starved.
