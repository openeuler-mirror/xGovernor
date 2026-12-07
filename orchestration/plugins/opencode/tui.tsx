import { execFile } from "node:child_process"
import { promisify } from "node:util"
import { createEffect, createMemo, createSignal, For, onCleanup, Show } from "solid-js"
import Replay from "./replay.mjs"

const cli = ["xg-go"]
const exec = promisify(execFile)
const statuses = { prepared: "就绪", running: "进行中", completed: "完成", cancelled: "已取消", failed: "失败" }
const extensions = new Set(["author_round", "expansion", "oracle", "node_stage", "evaluation", "turn_failed"])

async function query(args, signal) {
  const { stdout } = await exec(cli[0], [...cli.slice(1), ...args, "--json"], {
    signal, maxBuffer: 16 * 1024 * 1024,
  })
  return JSON.parse(stdout)
}

function treeRows(state) {
  const nodes = state.order.filter(id => state.nodes.get(id).role !== "author")
  const known = new Set(nodes)
  const children = new Map()
  for (const id of nodes) {
    const parent = state.nodes.get(id).parents.find(p => p !== id && known.has(p))
    if (!children.has(parent)) children.set(parent, [])
    children.get(parent).push(id)
  }
  const rows = []
  const seen = new Set()
  const path = Replay.selectedPath(state)
  const selected = new Set(state.selection?.candidates)
  function visit(id, prefix, branch, indent) {
    if (seen.has(id)) return
    seen.add(id)
    const node = state.nodes.get(id)
    const score = Replay.nodeScore(node)
    const version = score?.version?.split(":").pop()?.replace(/^oracle-/, "") ??
      (node.oracleRevision == null ? null : "v" + node.oracleRevision)
    const label = [prefix + branch + id, statuses[node.status] || Replay.STAGE_TEXT[node.status] || node.status,
      score && "分数 " + Replay.formatNumber(score.value), version, selected.has(id) && "◆ 选中"].filter(Boolean)
    rows.push({ label: label.join("  "), selected: path.has(id) })
    const kids = children.get(id) || []
    kids.forEach((kid, i) => {
      const last = i === kids.length - 1
      visit(kid, prefix + indent, last ? "└─ " : "├─ ", last ? "   " : "│  ")
    })
  }
  for (const id of children.get(undefined) || []) visit(id, "", "", "")
  for (const id of nodes) if (!seen.has(id)) visit(id, "", "", "")
  return rows
}

function Tree(props) {
  const [rows, setRows] = createSignal([])
  const [header, setHeader] = createSignal("读取中")
  const [author, setAuthor] = createSignal("")
  const [error, setError] = createSignal("")
  createEffect(() => {
    const id = props.id
    const live = props.live
    const state = Replay.project({ events: [] })
    const controller = new AbortController()
    let timer
    let cursor = 0
    async function refresh() {
      try {
        const page = await query(["status", id, "--after-sequence", String(cursor), "--limit", "128"], controller.signal)
        if (controller.signal.aborted) return
        const events = page.events.filter(e => e.sequence > cursor &&
          (["node", "score", "selection"].includes(e.type) ||
            (e.type === "extension" && e.payload.namespace === "mcts" && extensions.has(e.payload.name))))
        Replay.projectEvents(state, events)
        cursor = page.next_sequence
        setError("")
        const terminal = Replay.TERMINAL.has(page.run.status)
        const phase = Replay.STATUS_TEXT[page.run.status] || page.run.status
        setHeader(page.has_more ? "载入历史…" : !terminal && !live ? "已脱离 · " + phase : phase)
        if (events.length) {
          setRows(treeRows(state))
          const round = state.authorRounds.at(-1)
          if (round) setAuthor("出题者 · 第 " + state.authorRounds.length + " 轮 · " +
            (round.failed ? "失败" : round.end ? "完成" : "进行中") +
            (round.version == null ? "" : " · v" + round.version))
        }
        if (page.has_more || (live && !terminal))
          timer = setTimeout(refresh, page.has_more ? 0 : 2000)
      } catch (err) {
        if (controller.signal.aborted) return
        setError(String(err.stderr || err.message).trim().split("\n")[0])
        if (live) timer = setTimeout(refresh, 5000)
      }
    }
    refresh()
    onCleanup(() => { controller.abort(); clearTimeout(timer) })
  })
  return <box flexDirection="column" flexShrink={0}>
    <text fg={props.fg}>MCTS 树 · {header()} · {props.id}</text>
    <Show when={error()}><text fg={props.fg}>{error()}</text></Show>
    <Show when={author()}><text fg={props.fg}>{author()}</text></Show>
    <scrollbox height={Math.min(props.height, Math.max(1, rows().length))} scrollX>
      <Show when={rows().length} fallback={<text fg={props.fg}>等待节点事件…</text>}>
        <For each={rows()}>{row => <text wrapMode="none" fg={row.selected ? "#329665" : props.fg}>{row.label}</text>}</For>
      </Show>
    </scrollbox>
  </box>
}

function FollowPanel(props) {
  const [history, setHistory] = createSignal("")
  let cursor
  createEffect(() => {
    const page = props.page
    if (!page || page.next_sequence === cursor) return
    cursor = page.next_sequence
    if (page.rows?.length) setHistory(previous => (previous ? previous + "\n" : "") + page.rows.join("\n"))
  })
  return <box flexDirection="column" flexShrink={0}>
    <text fg={props.fg}>{props.page?.title}</text>
    <scrollbox scrollX height={Math.min(props.page?.height ?? 3, props.maxHeight)} stickyScroll stickyStart="bottom">
      <text fg={props.fg} width={props.page?.width} wrapMode="none">{history()}</text>
    </scrollbox>
  </box>
}

// OpenCode stores a submitted Markdown command as the expanded user message.
function isNewMctsCommand(text) {
  if (!text?.includes('Pass "mcts" as the algorithm by prepending "--algorithm mcts"')) return false
  const args = text.match(/^Command: (.*)$/m)?.[1]?.trim()
  return args && !/^(?:status|result|list|cancel|follow)(?:\s|$)/.test(args)
}

function startReceipt(state) {
  for (const item of state.content ?? []) {
    if (item.type !== "text") continue
    try {
      const receipt = JSON.parse(item.text)
      if (receipt?.status) return receipt
    } catch { /* Some command responses contain display text only. */ }
  }
}

// Work backwards within this session. A new /mcts submission supersedes its
// predecessor immediately, including the interval before the host assigns an ID.
function sessionTree(messages) {
  for (let i = messages.length - 1; i >= 0; i--) {
    const message = messages[i]
    if (message.type === "user" && isNewMctsCommand(message.text))
      return { pending: "等待任务受理…" }
    if (message.type !== "assistant") continue
    for (let j = message.content.length - 1; j >= 0; j--) {
      const part = message.content[j]
      if (part.type !== "tool") continue
      const state = part.state
      const args = state.input ?? part.input ?? {}
      if (part.name === "xg_go_live_follow" || part.name === "xg-go_run_follow") {
        const id = args.run_id ?? state.metadata?.run_id
        if (id) return { id, tool: part, live: part.name === "xg-go_run_follow" || state.status === "running" }
      }
      if (part.name !== "xg-go_xg_go_command" ||
          !/(?:^|\s)--algorithm(?:=|\s+)mcts(?:\s|$)/.test(args.command ?? "")) continue
      const receipt = startReceipt(state)
      if (receipt?.status === "accepted" && typeof receipt.run_id === "string")
        return { id: receipt.run_id, live: !/(?:^|\s)--detach(?:\s|$)/.test(args.command) }
      if (receipt?.status?.endsWith("confirmation_required")) return { pending: "等待确认" }
      if (state.status === "error") return { pending: "请求失败，请查看工具回执" }
    }
  }
}

export default {
  id: "xg-go-view",
  setup(context) {
    const local = process.env.XG_GO_MCP_URL === undefined
    if (local) context.keymap.layer(() => ({
      mode: "global",
      commands: [{
        id: "xg-go.tree", title: "查看 MCTS 树", group: "xGovernor", palette: true,
        slash: { name: "mcts-tree", arguments: true },
        run: async (input) => {
          let id = input?.trim()
          if (!id) {
            try {
              const page = await query(["list"])
              id = await context.ui.dialog.select({ title: "选择运行", options: page.runs.map(run => ({
                value: run.run_id, title: run.run_id, description: Replay.STATUS_TEXT[run.status] || run.status,
              })) })
            } catch (err) {
              context.ui.toast.show({ message: String(err.message), variant: "error" })
              return
            }
          }
          if (!id) return
          if (!/^[a-zA-Z0-9][a-zA-Z0-9_-]*$/.test(id)) {
            context.ui.toast.show({ message: "请输入有效的运行 ID", variant: "error" })
            return
          }
          context.ui.dialog.show(() => <Tree fg={context.theme.text.base} id={id} live height={Math.max(3, Math.floor(process.stdout.rows / 2) || 12)} />)
          context.ui.dialog.set({ size: "large", centered: true })
        },
      }],
    }))
    context.ui.slot({
      append: "session.composer.top",
      render(input) {
        const view = createMemo(() => sessionTree(context.data.session.message.list(input.sessionID)))
        const id = () => local && view()?.id
        const active = () => {
          const part = view()?.tool
          return part?.name === "xg_go_live_follow" && part.state.status === "running" && part.state.metadata?.output && part
        }
        return <box flexDirection="column" flexShrink={0}>
          <Show when={local && view()?.pending}>{label => <text fg={context.theme.text.base}>MCTS 树 · {label()}</text>}</Show>
          <Show when={id()} keyed>{run => <Tree fg={context.theme.text.base} id={run} live={view()?.live} height={7} />}</Show>
          <Show when={active()?.id} keyed>{() => <FollowPanel fg={context.theme.text.base} page={active()?.state.metadata} maxHeight={id() ? 3 : Infinity} />}</Show>
        </box>
      },
    })
  },
}
