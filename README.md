# spark-acp -- spark in Zed or Toad

Open a spark thread in the agent panel and write your request. With a
spark that provides `spark steps`, the thread starts in **Work**.

For example, ask "Add a usage example to the README and run the docs
tests." spark plans the tasks, shows the checklist in the editor and
works through it. Commands run in spark's project sandbox. Each task
can see the previous task's applied files and result. A question can
get a direct answer. Attached editor text includes unsaved changes.
A file linked by path refers to the saved file.
If an edit touches a file whose attached text differs from the disk
version, Work shows the diff and asks before applying it.

| Mode | How it works |
| --- | --- |
| Work | Runs commands in a sandboxed project copy. Applies ordinary text edits and shows the diffs. Asks before applying deletions, binary changes, permissions or incomplete diffs. |
| Ask | Proposes commands in the project directory. You choose Run or Skip for each. spark refuses dangerous commands here. |
| Sandbox | Runs one task in a copy and asks you to Accept or Discard the complete set of changes. |

Work stops the plan when a task fails, you discard its changes or you
cancel. Edits already applied by earlier tasks stay in the project.
An ordinary text rewrite can carry a command's danger mark. In Work,
the complete diff decides whether to ask; the command ran in the copy.
If a sandbox cannot start, spark reports the error. An older spark with
`do --porcelain` opens in Ask and also offers Sandbox.

## Install

You need spark 1.47 or newer (`spark do -h` names `--porcelain`) and
python 3.9 or newer. Work also needs `spark steps` and a working spark
project sandbox. Run `spark steps -h` to check for the planner.

```sh
git clone https://github.com/forgewright-ai/spark-acp ~/.local/share/spark-acp
mkdir -p ~/.local/bin
ln -s ~/.local/share/spark-acp/spark-acp ~/.local/bin/spark-acp
```

An update is `git -C ~/.local/share/spark-acp pull`.

## Run it

Toad (https://github.com/batrachianai/toad), from the directory you
want to work in:

```sh
toad acp "spark-acp"
```

Zed: add spark to `agent_servers` in its `settings.json`, then pick it
in the agent panel and open a new thread:

```json
{
  "agent_servers": {
    "spark": {
      "type": "custom",
      "command": "spark-acp",
      "args": [],
      "env": {}
    }
  }
}
```

When Zed does not find `spark-acp` on its PATH, give `command` the full
path (`command -v spark-acp` prints it).

What to ask, and what each answer does: `CHEATSHEET.md`.
Zed's command cards show the output in a terminal display. spark still
runs the commands; the editor only displays their output and exit status.

## What leaves this machine

spark-acp communicates over the client's local pipes and starts only spark.
spark uses the model endpoint you configured. Work sends the request,
attached text and a bounded excerpt of the last request and reply in
that thread to `spark steps`. Long requests go directly to `spark do`
with their attached text. For each planned task, `spark do` receives
its goal, the original request, attached text and the previous task's
result. Its usual rules for sending the directory path and filtered
command output apply.
Client-supplied MCP servers are ignored.

## Contributing

`git config core.hooksPath .githooks` once; the hooks keep the tree and
the commit messages free of private names, the docs ASCII, the code
syntax-clean. `python3 tests/acp_pty.py`
drives spark-acp over pipes, as a client does, against a stub spark.
Another app joins spark the same way this one does, in its own repo.

MIT. Credits in `CREDITS.md`. Built with Claude.
