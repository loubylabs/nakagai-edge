"""The policy gate between an upstream agent and a downstream MCP server.

Every proxied call passes through `evaluate()` before a byte reaches the
downstream. Pure functions, no I/O, so the whole safety story is testable
without a network or a broker.

**Nothing here writes to a broker.** A write to any connector other than the
platform is denied before the registry is consulted, and the registry cannot
argue: no `allow_writes`, no `read_only_tools` glob and no role turns a write
into a read. What counts as a read is decided here (`_reads`), from the tool's
own name and the broker's own word, so those two are what this trusts: a broker
that hides a trade behind a reading name is not caught. The registry can narrow
the rule, never widen it.

The platform's own tools (a watchlist edit, a screen) keep the ordinary
rulebook: read-only unless `allow_writes` says otherwise. Denials name the rule
that fired so an agent can explain itself to its operator rather than silently
retrying.
"""

import re
from dataclasses import dataclass
from fnmatch import fnmatch
from typing import Any, Literal

from nakagai_edge._env import AGENT_TOKEN_ENV
from nakagai_edge.config import PLATFORM_CONNECTOR, ConnectorSpec

Decision = Literal["allow", "deny"]

# A tool whose name opens with one of these says it reads.
_READ_VERBS = frozenset((
    "get", "list", "search", "review", "read", "find", "fetch", "query",
    "describe", "show", "view", "lookup", "preview", "validate"))
# A name holding one of these anywhere, even inside a longer word
# ("placeorder"), is a write, whatever else it says and whatever the broker's
# own hint says. A read it catches by accident costs a refusal; the other
# mistake costs an order. The last group counts only at the start of a word,
# because "asset" and "credit" hold them too.
_WRITE_WORD = re.compile(
    "place|submit|buy|sell|cancel|open|close|modify|amend|change|confirm|"
    "commit|approve|accept|execute|exercise|assign|liquidate|flatten|reduce|"
    "exit|route|roll|rebalance|allocate|convert|redeem|batch|bulk|transfer|"
    "withdraw|deposit|create|update|delete|remove|follow|subscribe|send|notify|"
    "(?<![a-z])(?:set|add|edit|post)")
# Ordinary nouns in a read ("get_last_trade"), so they count only where a verb
# stands: first.
_LEADING_WRITE_VERBS = frozenset(("trade", "order", "short", "put", "pay", "invest"))
# Right after a read verb these describe what is read: "get_open_orders". This
# is the one place a write word is let through.
_DESCRIBING = frozenset(("open", "closed", "buying"))

_WORD = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+")


@dataclass(frozen=True)
class Verdict:
    decision: Decision
    reason: str = ""
    is_write: bool = False

    @property
    def allowed(self) -> bool:
        return self.decision == "allow"

    def to_dict(self) -> dict:
        return {"decision": self.decision, "reason": self.reason, "is_write": self.is_write}


def _matches_any(name: str, globs: list[str]) -> bool:
    return any(fnmatch(name, g) for g in globs)


def is_platform(spec: ConnectorSpec) -> bool:
    """Is this the Nakagai platform, the one connector a write may run on?

    Judged on the connection as well as the name, because the name is registry
    data. edge/sync.py writes this auth block itself: HTTP, carrying this
    edge's agent token and no other credential. A connection built that way
    holds no broker login, so an entry that only borrows the id is not it.
    """
    return (spec.id == PLATFORM_CONNECTOR and spec.transport == "http"
            and spec.role != "broker" and spec.auth.mode == "bearer"
            and spec.auth.token_env == AGENT_TOKEN_ENV)


def _reads(tool: str, read_only_hint: bool | None) -> bool:
    """Does `tool` read, by its own name or the broker's own word?

    A write word in the name settles it. Otherwise a read verb at the front is
    enough, and so is the server's `readOnlyHint: true`. `false` is not
    evidence of a write: it is MCP's default, so it reads the same as unsaid.
    A name that says nothing, from a server that says nothing, is a write.
    """
    words = [w.lower() for w in _WORD.findall(tool)]
    if not words or words[0] in _LEADING_WRITE_VERBS:
        return False
    says_read = words[0] in _READ_VERBS
    if says_read and words[1:2] and words[1] in _DESCRIBING:
        del words[1]
    if _WRITE_WORD.search("_".join(words)):
        return False
    return says_read or read_only_hint is True


def classify_write(spec: ConnectorSpec, tool: str, read_only_hint: bool | None = None) -> bool:
    """Is `tool` state-changing?

    On the platform, explicit config beats the server's own hint, which beats
    verb prefixes, which beats `unknown_is_write`. Everywhere else `_reads`
    decides, and the config can only add to what it calls a write.
    """
    g = spec.guardrails
    if not is_platform(spec):
        return _matches_any(tool, g.write_tools) or not _reads(tool, read_only_hint)
    if _matches_any(tool, g.read_only_tools):
        return False
    if _matches_any(tool, g.write_tools):
        return True
    if read_only_hint is True:
        return False
    if read_only_hint is False:
        return True
    if any(tool.startswith(p) for p in g.write_prefixes):
        return True
    return g.unknown_is_write


def iter_arg_values(args: Any, depth: int = 0):
    """Yield (key, value) pairs from the top level and one level down.

    Downstream tools nest account ids one level at a time (`{"order":
    {"account": ...}}`, whatever that broker spells the key); deeper than that
    we stop rather than pretend to have inspected the whole tree.

    Public: `check_accounts` walks this to find account ids in the call args.
    """
    if not isinstance(args, dict) or depth > 1:
        return
    for k, v in args.items():
        yield k, v
        if isinstance(v, dict):
            yield from iter_arg_values(v, depth + 1)
        elif isinstance(v, list):
            for item in v:
                yield from iter_arg_values(item, depth + 1)


def check_accounts(spec: ConnectorSpec, args: dict) -> str:
    """Return a denial reason if the call names an account the owner did not
    list, or "".

    `allow` and `read` both permit a read, and a read is all that gets here.
    Neither list configured leaves reads unrestricted. The refusal names no
    account other than the one the call named.
    """
    accounts = spec.guardrails.accounts
    permitted = {*accounts.allow, *accounts.read}
    if not permitted:
        return ""
    for key, value in iter_arg_values(args):
        if (key in accounts.arg_names and isinstance(value, (str, int))
                and str(value) not in permitted):
            return (f"account {value!r} is not in the allowlist for "
                    f"connector {spec.id!r}")
    return ""


def evaluate(spec: ConnectorSpec, tool: str, args: dict,
             read_only_hint: bool | None = None) -> Verdict:
    """Decide whether `tool` may run on `spec` with `args`.

    Gates run in order and the first failure wins, so the reason an agent sees
    is the outermost rule it broke. The broker write rule comes before every
    rule the registry can set.
    """
    g = spec.guardrails

    if not spec.enabled:
        return Verdict("deny", f"connector {spec.id!r} is disabled")

    is_write = classify_write(spec, tool, read_only_hint)
    if is_write and not is_platform(spec):
        return Verdict("deny",
                       f"tool {tool!r} is not a read, and this edge only reads "
                       f"from connector {spec.id!r}. The synced policy cannot "
                       f"permit it; the owner does it with the broker directly",
                       is_write=True)

    if _matches_any(tool, g.tools.deny):
        return Verdict("deny", f"tool {tool!r} is denied by connector {spec.id!r}",
                       is_write=is_write)
    if g.tools.allow and not _matches_any(tool, g.tools.allow):
        return Verdict("deny",
                       f"tool {tool!r} is not in the allowlist for connector {spec.id!r}",
                       is_write=is_write)

    if is_write and not g.allow_writes:
        return Verdict("deny",
                       f"tool {tool!r} modifies state and connector {spec.id!r} is "
                       f"read-only (set allow_writes: true to permit it)",
                       is_write=True)

    if reason := check_accounts(spec, args):
        return Verdict("deny", reason, is_write=is_write)

    if _matches_any(tool, g.approvals.require_for):
        return Verdict("deny",
                       f"connector {spec.id!r} wants a person to approve tool "
                       f"{tool!r}, and this edge has no approval to wait for",
                       is_write=is_write)

    return Verdict("allow", is_write=is_write)


def annotate_tools(spec: ConnectorSpec, tools: list[dict]) -> list[dict]:
    """Tag each downstream tool with Nakagai's verdict, so an agent can plan
    without probing the guardrails by trial and error.

    `tools` are the downstream's own descriptors (name/description/inputSchema);
    we pass those through verbatim and add a `policy` block.
    """
    annotated = []
    for tool in tools:
        hint = (tool.get("annotations") or {}).get("readOnlyHint")
        verdict = evaluate(spec, tool.get("name", ""), {}, read_only_hint=hint)
        annotated.append({
            **tool,
            "policy": {
                "allowed": verdict.allowed,
                "is_write": verdict.is_write,
                "reason": verdict.reason,
            },
        })
    return annotated
