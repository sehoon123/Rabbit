import { runAdapter } from "../adapter.mjs";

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
    subscribe() { return () => {}; },
    async prompt() {},
    async abort() {},
    dispose() {},
  } }; },
};

runAdapter({ sdkLoader: async () => sdk }).then(() => process.exit(0), () => process.exit(1));
