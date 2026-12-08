"""The gateway's ONE dynamic env lookup.

Connector specs name env vars at runtime (auth.token_env, ${VAR} interpolation
in config/connectors.yaml), so these reads cannot be static fields on
nakagai.settings.Settings. Route them through here so `grep read_env_ref`
finds every dynamic lookup.
"""

import os

# The one variable the edge supplies to itself. The synced registry's platform
# connector names it (edge/sync.py), and the runtime exports it from agent.json
# at start (edge/runtime.py), so it is never something the owner's shell, or a
# login service's environment, has to carry.
AGENT_TOKEN_ENV = "NAKAGAI_AGENT_TOKEN"


def read_env_ref(name: str) -> str:
    return os.environ.get(name, "")
