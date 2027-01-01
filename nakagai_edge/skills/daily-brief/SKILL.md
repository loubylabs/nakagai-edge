---
name: daily-brief
description: Answer "what's going on?" in one pass across signals, holdings and open orders. Use when the owner asks for a status update, a morning brief, or what happened today.
---

# Daily brief

One question from the owner, one answer. Do not narrate the tools you are calling.

## Gather, in this order

1. `get_signals(since="today")`: one entry per stock per session, from the
   owner's own rules on their watched stocks. Follow `next_page` until there is
   none. `mixed` means the rules disagree: give both counts, never one side.
   Report anything in `withheld` and why; those signals exist.
2. `refresh_portfolio` for the broker's own figures, positions and open orders.
   These are display values relayed exactly as the broker worded them. Do no
   arithmetic on them and do not assume a unit the broker did not state.

## Report

Lead with whatever needs a decision, because that is the only part that is
time-sensitive. Then holdings, then signals. Keep it to what changed since the
owner last looked; a list of everything is not a brief.

State plainly when a section is empty. When `get_signals` has `total` 0, quote
the `say` line of its `reason` instead of guessing a cause. An omitted section
reads as an oversight.

If a call fails, say which one and report the rest. A partial brief that names
its gap is useful; a brief that silently drops a section is not.

## Do not

- Do not recommend a trade here. If the owner asks whether to take something,
  the answer starts with the signal's record, the `record` block that
  `analyze_signal` returns for that rule's `id`, quoted with its baseline.
- Do not present a signal's target as a forecast. It is the level the rule
  names, nothing more.
- Do not say a position is protected. Nakagai watches no stop: a stop exists
  only if the broker's open orders show one.
