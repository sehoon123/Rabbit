import { runAdapter } from "../adapter.mjs";

let subscriber;

const sdk = {
  ModelRuntime: { async create() { return {
    async setRuntimeApiKey() {},
    getModel(provider, id) { return { provider, id }; },
  }; } },
  createExtensionRuntime: () => ({}),
  SessionManager: { inMemory: () => ({}) },
  SettingsManager: { inMemory: () => ({}) },
  async createAgentSession() { return { session: {
    agent: { finishTurn: undefined },
    subscribe(callback) { subscriber = callback; return () => {}; },
    async prompt() {
      subscriber({ type: "message_end", message: {
        role: "assistant", stopReason: "stop", usage: { input: 4, output: 2, totalTokens: 6 },
      } });
      subscriber({ type: "agent_end", willRetry: false });
      subscriber({ type: "agent_settled", aborted: false });
      await new Promise((resolve) => setTimeout(resolve, 50));
    },
    async abort() {},
    dispose() {},
  } }; },
};

runAdapter({ sdkLoader: async () => sdk }).then(() => process.exit(0), () => process.exit(1));
