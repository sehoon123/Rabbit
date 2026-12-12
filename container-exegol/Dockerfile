FROM nwodtuhs/exegol:free

# Reset exegol's wrapper entrypoint: the Rabbit dispatcher runs ["sleep", "infinity"]
ENTRYPOINT []

# Side-by-side Node 22 for the pi coding agent
# (exegol image ships node 18; pi requires Node 20+ for the regex /v flag;
#  a side-by-side install keeps exegol's own node untouched for its tools)
RUN cd /opt && \
    curl -fsSL https://nodejs.org/dist/v22.14.0/node-v22.14.0-linux-x64.tar.xz -o node22.tar.xz && \
    tar -xJf node22.tar.xz && \
    mv node-v22.14.0-linux-x64 node22 && \
    rm node22.tar.xz && \
    PATH=/opt/node22/bin:$PATH /opt/node22/bin/npm install -g --prefix /opt/node22 @earendil-works/pi-coding-agent && \
    rm -f /usr/bin/pi /usr/local/bin/pi && \
    printf 'export PATH=/opt/node22/bin:/opt/tools/bin:/opt/tools/john/run:/opt/tools/fzf/bin:/root/.dotnet/tools:$PATH\n' > /etc/profile.d/00-rabbit-worker.sh

ENV PATH=/opt/node22/bin:/opt/tools/bin:/opt/tools/john/run:/opt/tools/fzf/bin:/root/.dotnet/tools:$PATH

# Task workspace: pi's cwd; notes/artifacts are shared between parallel workers here
RUN mkdir -p /root/workspace && \
    cd /root/workspace && git init

COPY ./AGENTS.md /root/workspace/AGENTS.md
COPY ./.agents /root/workspace/.agents

# Tool index injected into every worker session's system prompt
# (pi reads APPEND_SYSTEM.md from the agent dir even with --no-context-files)
COPY ./APPEND_SYSTEM.md /opt/rabbit/APPEND_SYSTEM.md
COPY ./tools_aliases.txt /opt/rabbit/tools_aliases.txt

# Ensure every Rabbit worker agent dir has the tool index
COPY ./rabbit-agent-dir.sh /opt/rabbit/rabbit-agent-dir.sh
RUN chmod +x /opt/rabbit/rabbit-agent-dir.sh

WORKDIR /root/workspace
