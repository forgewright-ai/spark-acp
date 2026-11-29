# Changelog

## Unreleased

- Work is the default for a spark with `steps`. Zed and other ACP clients
  see the task checklist, command output and edits. Work applies
  ordinary text diffs from the sandbox, asks about other changes and
  stops on a failed or discarded task. Ask and Sandbox remain available.
- Attached text includes the editor's supplied buffer. Work retains a
  bounded excerpt of the previous request and reply within its session.
- Work no longer asks about an ordinary text diff solely because the
  sandboxed command was a marked rewrite, such as sed -i or redirection.
  Deletions and other changes still need review.
- Each planned task keeps the original request's constraints, even when
  the planner shortens its goal.
- Zed command cards show output and exit status through its advertised
  terminal display support. spark still runs the commands in its sandbox;
  clients without that support keep the text output.

## 1.1.0

- A step of several lines (spark 1.70: a here-document that writes a
  file) is titled by its first line and its line count, and the whole
  step rides in the tool call's content as a code block, every line,
  before the question. A client draws a title on one line, so the
  lines after the first were not shown before.

## 1.0.0

- spark do in an ACP client (the Agent Client Protocol, version 1):
  Toad, Zed or any other client drives `spark do --porcelain`. Each
  proposed command is a tool call and one question, Run or Skip; its
  output streams into the call, its exit code completes or fails it.
  The goal goes after `--`: whatever its words, spark reads them as the
  goal.
- Two session modes: `ask` (the default, every command asked) and
  `sandbox` (`spark do --sandbox`: the commands run in a sandboxed
  copy; the review shows the diffs and a delete list, each file marked
  with what spark knows -- `+x`, its reason, control characters -- and,
  apart and before the question, every held-back or refused path, each
  git item by name, with its reason; then one question, Accept or
  Discard). The same choice is a session config option, for clients
  that read those.
- Outside the sandbox, a command that can destroy data (or whose
  effect cannot be read from its line) is refused by spark, and the
  client is told; there is no way to confirm one over a pipe. Inside
  the sandbox it runs in the copy and the diff is the gate: Accept
  applies it (a client that approves on its own accepts without you).
- spark's end is the turn's: done, refused, stopped and error end the
  turn with spark's hint, cap is max_turn_requests, quit is cancelled.
- Cancel stops the run: spark hears `quit`, and a spark that is still
  thinking is stopped after five seconds. A cancel before spark starts
  means it never starts.
- A malformed message is answered with a JSON-RPC error, never the end
  of the agent; spark-acp ending (stdin closed, SIGTERM, a bug) stops
  its running spark. Every read is bounded: a line from spark over 8 MB
  stops the run, a review carries at most 2 MB of diff text (the rest
  is a line, too large to show), at most 64 sessions are kept (the
  oldest idle one goes).
- An MCP server the client offers is never started. stdout carries
  nothing but ACP messages. One prompt at a time per session.
- Needs spark 1.47 or newer; an older spark, or none, is one clear
  error at initialize.
- `tests/acp_pty.py` drives it over pipes, as a client does, against a
  stub spark; CI runs it on Ubuntu, Arch and macOS, with the actions
  pinned to a commit, a read-only token, and privacy gates that name a
  file, never a line. A commit-msg hook reads the message with the same
  patterns.
