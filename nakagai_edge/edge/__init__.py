"""The data plane: a user-run shim that is the ONLY holder of broker
credentials. It serves MCP on localhost to the agent, reads from brokers with
the existing gateway runtime under its own root, and treats the platform as
the policy authority, never as a credential store."""
