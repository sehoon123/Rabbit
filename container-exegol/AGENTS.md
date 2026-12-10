# Environment

* This is an Exegol pentest container with a comprehensive set of preinstalled security tools.
* The current directory is the solving workspace. Save command logs, large scan outputs, notes, and artifacts here. Parallel workers share this directory — prefix temp file names with your intent id.
* Tools are installed under `/opt/tools` (most binaries are already on PATH). Wordlists and shared lists are under `/usr/share/wordlists` (rockyou, seclists) and `/opt/lists`.

# Long-running commands

* Commands that need to keep running, or interactive sessions shared across phases, can be run inside a **tmux** session. When concluding, clearly state the tmux session name and how to reattach.

# Networking

* The container uses host networking through the Docker host. Outbound connections originate from the host's IP.
* Reverse shells, OOB callbacks, and web servers you start inside the container are reachable from the host network.

# Other

* Common tools are preinstalled — try them directly (nmap, ffuf, nuclei, impacket-*, netexec/nxc, crackmapexec, etc.). Discover more with `ls /opt/tools`.
* Some tools start foreground services or GUIs and never exit on their own (e.g. bloodhound-ce). Probe unfamiliar tools with a timeout first (e.g. `timeout 30 <cmd>`).
