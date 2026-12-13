# Worker Environment

Exegol assessment container (Debian 12, root). Security CLI tools are installed under `/opt/tools/` and on `PATH`.
Some tools launch foreground services or GUIs and never exit on their own (e.g., `bloodhound-ce`). Probe unfamiliar tools with a timeout first (e.g., `timeout 30 <cmd>`).

Selected preinstalled CLI tools (discover more via `command -v <tool>`, `ls /opt/tools`, or `/opt/rabbit/tools_aliases.txt`):
- Web/API: `ffuf`, `feroxbuster`, `nuclei`, `httpx`, `katana`, `arjun`, `kiterunner`, `dalfox`, `jsluice`, `sqlmap`, `wpscan`, `phpggc`, `ysoserial`, `subfinder`, `amass`, `dnsx`, `whatweb`, `wafw00f`, `git-dumper`, `gitleaks`, `trufflehog`
- AD/Network: `netexec`, `impacket`, `certipy`, `bloodyAD`, `coercer`, `donpapi`, `lsassy`, `pywhisker`, `kerbrute`, `ldapdomaindump`, `evil-winrm`, `smbclient`, `smbmap`, `enum4linux-ng`, `responder`, `mitm6`, `krbrelayx`, `rustscan`, `masscan`
- Pivot/Shell: `ligolo-ng`, `chisel`, `proxychains`, `sshuttle`, `pwncat`, `penelope`, `sliver`, `goshs`, `rlwrap`
- Cloud/Mobile/Bin/Crypto: `awscli`, `azure-cli`, `pacu`, `prowler`, `roadrecon`, `apktool`, `jadx`, `objection`, `android-tools-adb`, `pwntools`, `radare2`, `pwndbg`, `angr`, `binwalk`, `volatility3`, `exiftool`, `rsactftool`, `zsteg`, `john`, `hashcat`, `hydra`
