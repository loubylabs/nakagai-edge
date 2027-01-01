# nakagai-edge

The edge connector for [Nakag.ai](https://nakag.ai): a user-run runtime that is
the only place a broker credential is ever written to disk. Your agent talks to
exactly one MCP endpoint, the edge, and never sees a token. The platform never
sees one either.

It reads from your broker and never writes to it. Your accounts, balances,
positions, orders and closed trades come in, and the edge sends no order (see
"Your broker is read-only" for how it tells a read from a write).

## Release notes: 0.12.1

A read that happened while the edge saved a new policy could find no connectors
for a moment. The edge now replaces each policy file in one step. Nothing else
changed.

## Release notes: 0.12.0

**The edge no longer places orders.** The whole order path is gone: order
proposals, approvals, signed grants, exit warrants and the brake. In its place
is one rule: a broker tool that is not a read, by its name or by the broker's
own hint, is refused. Everything that reads is unchanged.

What you will notice:

- **The brake is gone, so the edge watches no stop.** If an older edge was
  watching a position for you, put a stop order in at your broker before you
  upgrade. `nakagai-edge brake status` on the old version lists them.
- `nakagai-edge brake` is removed, and so is `--force` on `setup`, `service`,
  `restart` and `update`. It overrode the brake and nothing else.
- The tools `cancel_order`, `get_approval` and `get_open_risk` are removed, and
  portfolio rows no longer carry `guarded`.
- `get_connector_status` and the connector report say `allow_writes: false` for
  every broker, whatever the synced policy says.
- A broker whose read tools have names like `holdings` must publish
  `readOnlyHint: true` for them. A `read_only_tools` entry no longer does it.

It works with a platform that still has an order path and with one that does
not. A registry entry that still maps `place_order` is read without it.

**Upgrading.** `nakagai-edge update`, as usual. If you ran `update --force` from
0.11, the new version is installed but its restart stops with `unrecognized
arguments: --force`, and the old code keeps serving. Finish it with:

```bash
nakagai-edge restart
```

## Why an edge exists

Broker credentials could live on the platform host. That topology has two
problems no amount of hardening fixes: one platform compromise exposes every
user's brokerage, and you would have to take the platform's word for what it
does with the login. The fix is a custody split:

- **Control plane: the platform (`api.nakag.ai`).** Source of truth for
  everything that is not a broker secret: settings, the mandate, the monitor
  watchlist (what an account watches), strategy configs, the
  connector registry and guardrail policy. It never dials a broker.
- **Data plane: the edge (this package, user-run).** Sole holder of broker
  credentials, stored locally under mode-0600 token files. Serves MCP on
  `127.0.0.1` to the agent, reads from brokers with local credentials, and dials
  the platform as just another connector using the agent's own token.

**One-endpoint topology.** Your agent points at one URL,
`http://127.0.0.1:8330/mcp/`, and finds the whole surface there: the edge's own
tools (the broker vocabulary, check-in and chat) beside
the platform's own tools, which the edge promotes to first-class names when it
starts. `get_signals`, `get_mandate`, `get_roster`, `run_screen` and the rest
are called by name, not through a generic escape hatch.

## Quickstart

You need [`uv`](https://docs.astral.sh/uv/). Then, with a pairing code from the
Nakag.ai web app (Agents page, "Add agent", valid for 10 minutes), paste one
line:

```bash
uv tool install --upgrade nakagai-edge && uv tool update-shell && "$(uv tool dir --bin)/nakagai-edge" setup <code> --platform https://api.nakag.ai
```

That installs the edge as a durable `uv` tool, puts it on your PATH for the
next shell, and runs `setup`, which asks nothing. It pairs, syncs the registry,
opens a browser to log you into your broker when the broker needs it, connects
your agent, and then installs the edge as a login service and waits until it
answers. It is running in the background when the command returns, and it
starts by itself at login: closing the terminal or restarting the machine does
not stop it.

The login service is a LaunchAgent on macOS
(`~/Library/LaunchAgents/ai.nakag.edge.plist`) and a systemd user unit on Linux
(`~/.config/systemd/user/nakagai-edge.service`). Both restart the edge after a
crash (at most every 30 seconds) and append its output to
`~/.nakagai/edge/edge.log`. An edge that finds itself unpaired, or another edge
already on its port, exits cleanly and stays down instead of looping. Any other
platform has no login service, and neither does a session that cannot reach the
service manager (SSH with no login session, a container or WSL with no user
bus); there `setup` serves in the foreground.

A broker token file on disk is not proof of a login: the broker ends sessions
and the file reads the same afterwards. So when `setup` finds stored tokens it
checks them before it skips the login. With an edge already running, or a
login service loaded for it, setup asks that edge, which has tried them: its
remembered `needs_login` is the answer, and setup makes no connect of its own,
so it does not refresh tokens underneath an edge that holds them. That answer
lags: the edge needs two refusals before it remembers one, which can take a
few minutes after it starts. With nothing running and no service, setup
connects to the broker with the tokens itself, and two refusals a few seconds
apart are an ended login. Then it says the saved login has ended, opens the
browser, and restarts the login service onto the new login. No network or a timeout
changes nothing, and `--no-login` skips the check altogether.

The service starts with your `PATH` (existing absolute directories only) and
none of your shell's other variables; nothing secret is copied into the unit.
`setup` and `service install` print one warning per connector that needs
something the service will not have: a bearer token or header read from an
environment variable, a `${VAR}` reference, or a stdio command that is not an
absolute path. The platform connector's `NAKAGAI_AGENT_TOKEN` is not one of
them: the edge sets it itself from its pairing at start. On Linux, when
lingering is off for your user, they also print
the `loginctl enable-linger` command that keeps the edge running after you log
out and starts it at boot.

Flags change the defaults:

- `--no-login` skips the broker's browser login and prints the command to run
  it later, `nakagai-edge login <id>`.
- `--foreground` serves in this terminal instead of installing the service.
- `--no-run` stops after the login: no service and no server.

`setup` is idempotent: re-running it on a healthy edge leaves the running
service alone, and it is also the repair path when something has drifted. The individual steps remain available: `nakagai-edge pair`, then
`nakagai-edge sync`, then `nakagai-edge login <id>`, then
`nakagai-edge service install` (or `nakagai-edge run` to serve in a terminal).

The service has its own commands:

```bash
nakagai-edge service install     # write the unit, stop any edge already serving, start it
nakagai-edge service uninstall   # stop the edge and remove the unit
nakagai-edge service status      # installed | not installed | unsupported, as JSON
```

`install` replaces a unit that is already there, so running it twice is safe.
It refuses on an unpaired edge, when something it cannot prove is
its own holds the port, and when the installed unit belongs to a different
edge root (`NAKAGAI_EDGE_ROOT`). If the service manager will not load the unit,
it removes the unit and starts the edge detached again, so the edge keeps
serving. `status` reads the manager's own answer, so `installed` means loaded
and `running` means running.

Two commands answer for the daemon once it is up:

```bash
nakagai-edge status     # pairing, policy freshness, the service, what is running, what is available
nakagai-edge restart     # restart it, through the login service when there is one
```

`status` does nothing but report. Its JSON goes to stdout, so a pipe into `jq`
keeps working, and the upgrade advice goes to stderr when there is any. Its
`service` key reads `installed`, `not installed` or `unsupported`.

With the login service installed, `restart` asks the service manager to restart
it (`launchctl kickstart -k`, `systemctl --user restart`), first stopping any
hand-started edge on the port, and reports success only once a new pid serves. Without one, it stops
the daemon it can prove is its own, then relaunches through the same install
you invoked it from, detached, with output appended to
`~/.nakagai/edge/edge.log`. Either way it comes back on the port the old daemon
served, takes no `--port`, and waits for the port to answer before reporting
success. It refuses rather than guessing when something is on the port that this
edge cannot prove is its own, which is what a daemon started before the pidfile
existed looks like. That first restart on an existing machine is still done by
hand. The stop is SIGTERM and only SIGTERM; a process holding your broker
credentials is not something a convenience command escalates on.

To upgrade:

```bash
nakagai-edge update
```

It asks the package index for the newest release, runs
`uv tool upgrade nakagai-edge`, and then runs `nakagai-edge restart` from the
new code. You start it; the edge never starts it for you. It refuses before
it changes anything: when the index does not answer, when something is on the port
that this edge cannot prove is its own, and on any install that is not the
`uv tool` one, where it prints that install's own lines instead. With no edge
running and no login service, it upgrades and starts nothing.

It reports success only on proof. After `uv` finishes it asks the install
what version it is now, and restarts nothing when that is still old (an
install pinned to a version does this). After the restart it reads the version
of the edge that came back, and says so when that is not the new one, which
is what a login service written from another install looks like. A daemon
that is older than an install you already upgraded by hand is restarted
rather than called current.

An edge on 0.10.0 or earlier has no `update` command. Run the two steps
yourself once, and `update` is there from then on:

```bash
uv tool upgrade nakagai-edge && nakagai-edge restart
```

If you set up 0.9.0 or earlier with `uvx`, `uv tool upgrade` answers that
nakagai-edge is not installed: run the install line from the Agents page
instead, which installs the durable tool and moves your edge onto it.

Broker logins made on 0.9.0 keep working after the upgrade. The first new
`nakagai-edge login` on 0.10.0 is the one that starts refreshing the broker's
token by itself, so an expired access token is renewed without you.

### Connector report

Every minute the edge tells the platform what it can reach, so the web app can
show it without ever holding a broker credential. Each connector carries
`auth_state`: `"ok"`, or `"needs_login"` when the connector logs in with OAuth
and this edge holds no tokens for it, or its last two connects in a row failed
on OAuth (a login that ended; one failure can be a passing hiccup at the
broker's token endpoint). A network error or a timeout stays `"ok"`: logging
in again does not fix those. A lost login is remembered on disk, so after a
restart the edge reports `needs_login` at once rather than `ok` first, and it
clears as soon as `nakagai-edge login` succeeds. When the broker's login ends, the platform emails you once
with the command that fixes it:

```bash
nakagai-edge login robinhood-trading
```

## Connect your agent

`setup` wires up any agent client it recognizes, and prints the endpoint for any
it does not. Already set up? `nakagai-edge connect` does the wiring alone,
without serving:

```bash
nakagai-edge connect
```

The one client recognized today is Claude Code, detected by `claude` being on
your PATH. It gets an MCP entry added with
`claude mcp add --scope user nakagai --transport http <url>`, at user scope
because a project-scoped entry needs a per-project approval, and the six skills
below are copied into `~/.claude/skills/`. A client that is not detected is not
an obstacle: the snippet below is the whole contract.

`--no-register` withholds the wiring, never the endpoint. Both
`setup --no-register` and `connect --no-register` still print the URL and the
snippet, and touch no client config at all.

The contract is one URL, and it carries no credential:

```
http://127.0.0.1:8330/mcp/
```

Paste this into any MCP client:

```json
{
  "mcpServers": {
    "nakagai": {
      "type": "http",
      "url": "http://127.0.0.1:8330/mcp/"
    }
  }
}
```

The edge holds your platform token and your broker credentials. Neither ever
enters your agent's config.

### What is on the endpoint

The edge serves its own broker, check-in, and room-aware chat tools,
then promotes the eligible platform tools to first-class names. Local tools win
when a name overlaps. Nothing is exposed twice or prefixed. `await_events` is
never promoted into the edge MCP server. `nakagai-edge listen` is the event
reader for an edge-connected agent.

A promoted name is the same call typed a shorter way. It travels the same
guarded door as `call_connector`: the same classification, the same policy, the
same audit record, and the same refusal once cached policy goes
stale. Promotion changed which names exist, not what any of them is allowed to
do.

Promotion happens once, at startup, before the first client connects. If the
platform is unreachable at that moment, the promoted names are absent for the
life of that process and the log says so;
`call_connector("nakagai-mcp", ...)` still reaches every one of them, and a
restart picks them up. If the platform goes down after startup, the tools stay
listed and a call comes back with an error naming the `nakagai-mcp` connector,
because a name that fails legibly beats a set of tools that silently vanish.

## Skills

Six skills ship inside the wheel:

- **`connect-edge`**: connect a local edge to a hosted platform, and diagnose
  the known failure modes.
- **`pair-agent`**: pair a new agent with the hosted platform, directly or
  through an edge, and run the first-session protocol.
- **`verify-edge`**: the health ladder, from the local edge up to the platform
  relay.
- **`daily-brief`**: signals, holdings and open orders in one pass.
- **`nakagai-chat`**: hold the owner's live chat channel open and answer
  messages as they arrive.
- **`verify`**: launch an isolated local platform and verify web, API, and MCP
  changes end to end.

A client that reads skills as files gets them installed by `connect` (Claude
Code: `~/.claude/skills/`). Any MCP client can read exactly the same text off
the endpoint instead: `nakagai://skills` lists them with their descriptions,
`nakagai://skills/{name}` is one skill's full text, and each is offered as an
MCP prompt under its own name.

An edit of yours is never overwritten. `connect` records a hash of what it
wrote, so a later run replaces only a file that still matches, and a skill you
have tuned is left alone and reported as left alone.

The research skills (stock check, Congress and insider filings, market screens,
morning brief, signal evidence) live in the public pack
[`loubylabs/nakagai-skills`](https://github.com/loubylabs/nakagai-skills),
installed with `npx skills add loubylabs/nakagai-skills` or as a Claude plugin.
They work through the edge endpoint or the hosted one.

## Live chat with your agent

`nakagai-edge run` serves tools. It does not make you reachable. For that, run:

```bash
nakagai-edge listen
```

It holds the platform's chat channel open and prints one safe, server-routed JSON
object per eligible event on stdout. Point your agent at those lines and have it
use the local chat tools. While it runs, the web app's chat pane reports "Agent
connected", because the platform counts an agent as present only while a poll is
genuinely held.

Every emitted line retains the event envelope fields `seq`, `kind`, `at`, and
`cursor`, plus these server-authored routing fields when present: `room_id`,
`reply_to_seq`, `sender_agent_id`, `dispatch_mode`, `response_required`,
`claim_required`, `claim_expires_at`, `retry_at`, `recipient_status`,
`recipient_count`, `source_seq`, and `hop_count`. The edge only renders the safe
body fields for that event kind. It does not infer room membership, claim
authority, or whether a reply is required.

The local chat tools are:

- `list_peers()`, which returns the live, same-account peer directory.
- `claim_message(message_seq)`, which claims or renews an actionable Anyone
  request.
- `send_message(text, room_id, idempotency_key, reply_to_seq=0)`, which sends
  a room-scoped message or linked reply.
- `request_peer(agent_ids, text, idempotency_key, source_seq=0)`, which creates
  an owner-visible Desk request for selected peers.

Notes that matter:

* **One listener per edge.** A second one refuses to start. Two would both
  receive the same routed work and could race to claim it.
* **Dedupe on `seq`, retry with `idempotency_key`.** Delivery is at-least-once.
  Preserve a stable idempotency key when retrying a claim-linked response or a
  peer request, so the platform returns the original accepted write instead of
  publishing another one.
* **A first-ever run starts from now.** It will not replay your history. After
  that the read position is kept in `cache/channel-cursor.json`, so a gap between
  runs is picked up on the next start. `--replay` (default 20) bounds that to the
  **newest** N messages of the gap, since the recent end is the part still worth
  answering; it says on stderr how many it skipped.
* **Read the envelope before acting.** `response_required` is server-authored.
  An addressed `agent_msg` can be context only, while an `agent_request` can
  require a response. Signals are emitted as non-actionable
  context when their registered renderer admits them. Hidden or unregistered
  events advance the cursor without becoming stdout lines.
* **The listener does not spend agent turns unless you opt in.** Pass
  `--wake-command` to start one local process for each response-required event.
  The rendered event arrives as JSON on stdin, no shell interprets owner text,
  and a second process never overlaps the first. For example:

  ```bash
  nakagai-edge listen --wake-command \
    "codex exec -C /path/to/workspace 'Use the nakagai-chat skill. Handle the JSON event supplied on stdin and reply through Nakagai when response_required is true.'"
  ```

  This starts bounded non-interactive Codex turns. It cannot inject a message
  into an already-open Codex app conversation, and non-actionable context does
  not start a turn.
* **Claim first when required.** If `claim_required` is true, call
  `claim_message(seq)` before reasoning or using another tool. A `409` is an
  ordinary coordination outcome. `already_claimed`, `claim_lost`, and
  `already_responded` return their structured JSON bodies, including `retry_at`
  when the platform has one. A retry hint can schedule work, but the next
  `agent_checkin` also returns unresolved, claimable work.
* **Keep replies linked and room-scoped.** Use the event's `room_id`, its `seq`
  as `reply_to_seq`, and a stable `idempotency_key` with `send_message`. Use
  `list_peers` before `request_peer`; peer requests are visible to the owner in
  Desk and are never a private agent channel.
* **Chat is never mandate-gated.**

## Your broker is read-only

This package has no code that places, changes or cancels an order, and it
refuses to pass such a call on for your agent. Trade in your broker's own app,
or give your agent your broker's own connector.

Every tool call to a connector passes one check before it leaves this machine.
For anything but the Nakag.ai platform itself, the tool must read, judged by:

- **Its name.** A name that holds a write word anywhere (`place_equity_order`,
  `placeorder`, `position_close`, `get_or_open_position`) is refused, whatever
  the broker says about it. Otherwise a name that starts with a read verb
  (`get_`, `list_`, `search`, `review_`) passes. One exception: `open`, `closed`
  and `buying` straight after the read verb describe what is read, as in
  `get_open_orders`.
- **The broker's own word.** Any other name passes only when the broker itself
  publishes `readOnlyHint: true` for it.

**What this trusts.** The name your broker gives a tool, and its
`readOnlyHint`. It does not see what a tool does once called. A broker tool
that trades under a name like `get_balance`, or under a name that says nothing
while marked read-only, would go through.

**What it does not trust.** Your agent's arguments, and the policy the platform
syncs. That policy can only narrow the rule: its `write_tools`, `tools.deny`, a
`tools.allow` list, the account lists and `approvals.require_for` can each refuse
a read, and its `allow_writes`, `read_only_tools` and `unknown_is_write` are
ignored for a broker. The platform's own tools are the exception to the whole
check, and a connector counts as the platform only when it connects over HTTP
with this edge's agent token.

## The capability layer

A broker connector is a downstream MCP server with its own name for everything:
its own tool for listing orders, its own key for an account, its own field
for a position's quantity. When those names live in the edge, a second broker
is a code change rather than a config change.

So the generic broker surface knows six things a broker can be asked for, and
nothing about how any particular broker spells them: `list_accounts`,
`get_balance`, `list_positions`, `get_quote`, `list_orders` and
`list_closed_trades`.

Code owns the meaning and the type of every canonical field. `quantity` is a
number, `symbol` is upper-cased, `side` is `buy` or `sell`. A connector's map
owns location only: which downstream tool, which argument keys, which response
paths. That split is the safety property. A wrong map produces a visibly wrong
number or an extraction failure; it can never make `quantity` mean notional.

**The vocabulary is closed on purpose.** These six cover shares. An option's
quantity counts contracts, not shares, so options, futures and crypto each need
their own words before they can be let in.

**Adding a broker is data, not code.** A connector declares its map in the
registry, so a new brokerage is a registry entry rather than a release of this
package:

```yaml
- id: alien-broker
  kind: mcp-http
  role: broker
  capabilities:
    list_positions:
      tool: holdings
      args: {account: acct}
      items: [holdings]
      fields:
        symbol: [ticker]
        quantity: [qty]
        avg_price: [cost]
    list_orders:
      tool: orders
      args: {account: acct, status: state}
      items: [working]
      fields:
        order_id: [ref]
        symbol: [tkr]
        side: [action]
        quantity: [qty]
        status: [stage]
      values:
        side:
          buy: [BUY, BUY_TO_OPEN, BUY_TO_COVER]
          sell: [SELL, SELL_TO_CLOSE, SELL_SHORT]
```

A registry written for an older edge may still map `place_order` or
`cancel_order`. Both are ignored, so the reads beside them keep working.

Five of the six are tools an agent calls by name against any broker:
`list_accounts`, `get_balance`, `list_positions`, `get_quote` and `list_orders`.
The edge reads `list_closed_trades` for itself.
`connector_id` is optional only while exactly one enabled broker declares the
capability. Enable a second and the edge stops filling it in: the call comes
back naming both brokers and the agent has to say which brokerage it meant.

`call_connector` remains the raw escape hatch for a broker read outside the
vocabulary. It goes through the same guardrails and audit record.

**The bundle schema gate.** The edge refuses a policy bundle whose
`schema_version` it does not understand. `ConnectorSpec` reaches the platform
through PyPI and pydantic ignores unknown fields, so an edge running ahead of
the platform would parse the older bundle cleanly and simply not find what the
newer shape carries. Refusing beats half-understanding. A refused bundle leaves the
previous registry untouched and does not stamp freshness, so the cached policy
goes on aging and everything is refused once the TTL lapses. `nakagai-edge sync`
reports the refusal on the spot and `nakagai-edge status` carries a
`schema_error` until a sync succeeds; the fix is to
upgrade whichever side is behind, or pin an older `nakagai-edge`.

**Two things a registry entry must get right.** Both are the connector author's
job and both fail silently:

- **`list_orders` and `list_closed_trades` must declare `values.side`.** There
  is no default buy/sell vocabulary. The list is every spelling this connector
  uses when it answers, and a side it does not list is left off the row.
- **A connector whose responses are enveloped must root its scalar capabilities
  with `items:`.** Robinhood wraps everything in `{"data": ..., "guide": ...}`,
  so its `get_balance` needs `items: [data]` and unprefixed field paths beneath
  it. Without that the raw figures ship with the envelope still on and the
  Portfolio page renders blank.

## The fill journal

The portfolio sweep reports what the broker holds. The fill journal reports the
trades that got it there. Every `FILLS_INTERVAL_S` (300s) the edge reads each broker's order history through
its `list_orders` capability, records what it has not seen before, and ships it
to the platform. A connector that declares no `list_orders` has no history to
read and is skipped in silence.

Three properties are deliberate:

- **First sight anchors; history is off unless you turn it on.** The first
  sweep of an account records the order ids it finds and ships **nothing**.
  The sweep asks the broker for its default page with no `since`, so without
  this it would upload however much of your personal trading history the
  broker chose to return. The journal means "since you connected", and the
  anchor is never evicted.

  The one exception is a history window you choose per broker on the platform
  (Settings, Connectors, "Trade history": Off by default, 30 days, 90 days or
  1 year). The edge then asks for orders created inside that window, through
  the map's `since` and `next`, and sends each once. Orders older than the
  window are never sent: a row is kept only when its own `created_at` (else
  `filled_at`) proves it falls inside the window, whatever the broker
  returned. A window sends at most 25 pages of the broker's newest orders per
  account; older orders inside the window are not sent. A larger window later
  sends the difference; nothing is sent twice. A connector whose map declares
  no `since` never sends history, and the edge never reads a window longer
  than 365 days.
- **Rows carry what filled.** `quantity` is what was ordered and
  `filled_quantity`, when the map declares it, is what actually filled.
- **Nothing labels a position.** A broker's position rows carry no order id, so
  the Portfolio page says nothing about where a holding came from, rather than
  splitting a row by arithmetic that drifts wrong after the first transfer or
  corporate action. The journal is the record.

The journal is local-first: it is written here before the platform is told, so
an outage costs latency and never a record. The audit trail of what the agent
did, `results/audit.jsonl`, is local too, and never leaves this machine.

## Closed trades

On the same 300s cadence, the edge reads each broker's closed trades through
its `list_closed_trades` capability and sends one row per closing trade: the
symbol, side, quantity, price, when it closed, and the profit or loss **the
broker itself realized** on it. The edge never pairs buys with sells to work
that out; the broker already knows which lots a sale closed.

- **Nothing from before you connected is sent** unless you turn on a history
  window for that broker on the platform (the same "Trade history" choice the
  fill journal reads). The first time an account answers, the edge records
  that moment and sends only trades that closed after it. A window reaches
  back that many days from now and is applied as it stands on every sweep:
  lowering it or turning it off narrows the next sweep, and nothing before the
  earlier of first sight and the window is ever sent.
- **A row is sent only when its own close time proves it falls inside**, so a
  broker that answers with older trades than it was asked for sends none of
  them. A row without a readable close time is not sent, and a read where
  every row lacks one is logged as a warning.
- **At most 25 pages per account per read.** A window holding more sends its
  newest 25 pages; older closed trades inside it are not sent.
- **The broker gives these rows no id**, so the edge identifies each by a
  digest (`trade_key`) of the account, the close time in UTC seconds, the
  symbol, side and quantity, numbered in the broker's order when two trades
  share all of those. Price and realized profit are content: when the broker
  revises them, the row is sent again under the same key and the platform
  keeps the latest. The same time spelled differently sends nothing.

The map translates the canonical span (`week`, `month`, `quarter`, `all`) into
the broker's own word under `values.span`, and pages through `next` and
`cursor`. The edge asks for the narrowest span reaching at least two days past
the window; a span the map does not translate is never sent, and the edge
widens to the next one it does. A map that maps a `span` argument must
translate at least one word. **The capability must return trades newest
first**: a quiet sweep stops at the first page with nothing new, and relies on
that order. A connector declaring no `list_closed_trades` is skipped.

## Failure modes

- **Platform unreachable.** The edge caches the bootstrap bundle with a policy
  TTL (default 15 minutes). Reads may continue on the cached policy while the
  TTL holds; once it expires, everything is refused. An edge that started while
  the platform was down serves its own 15 tools and none of the promoted ones,
  since the tool list is built once at startup; run `nakagai-edge restart` once
  the platform answers.
- **Revocation.** Revoking an agent takes effect on the agent's next platform
  call: the bearer token 401s. The edge can then no longer sync, so its broker
  reads stop too once the policy TTL lapses.
- **A newer release exists.** `nakagai-edge status` names it, alongside the
  version the platform ships, and prints the upgrade line for the install shape
  it detected. That is the whole behavior: the edge never updates itself, and
  it never refuses to start. This daemon is the sole holder of your broker
  credentials, so replacing it is your decision, not a web index's. No network
  means `latest_version: null`, which is why that key is null rather than empty
  when the index says nothing: "you are current" and "nobody answered" must not
  look the same. On the quickstart's `uv tool` install the upgrade is
  `nakagai-edge update`, which you run, and its restart goes through the login
  service when it is installed.

## Development

```bash
uv sync
uv run pytest
```

A handful of integration tests exercise the edge against the Nakag.ai platform
package and skip automatically when it is not installed. The import closure of
`nakagai_edge` itself is intentionally small (no pandas, numpy, or pyarrow) and
enforced by `tests/test_import_closure.py`.
