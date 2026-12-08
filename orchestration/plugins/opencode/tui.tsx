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

const dashed = {
  topLeft: "╭", topRight: "╮", bottomLeft: "╰", bottomRight: "╯",
  horizontal: "┄", vertical: "┆", topT: "┬", bottomT: "┴", leftT: "├", rightT: "┤", cross: "┼",
}
const spinning = new Set(["running", "forking", "solving", "scoring", "retrying"])
const frames = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"

function Frame(props) {
  return <box flexDirection="column" flexShrink={0} border customBorderChars={dashed}
    borderColor={props.fg} paddingX={1}>{props.children}</box>
}

function diagram(state) {
  const authors = new Set(state.order.filter(id => state.nodes.get(id).role === "author"))
  const { positions, edges, width: leaves } = Replay.layout(state, authors)
  const path = Replay.selectedPath(state)
  const selected = new Set(state.selection?.candidates)
  const firstChild = new Map()
  for (const edge of edges) {
    if (edge.primary && !firstChild.has(edge.from)) firstChild.set(edge.from, edge.to)
  }
  const widths = []
  const cards = new Map()
  for (const [id, pos] of positions) {
    const node = state.nodes.get(id)
    const score = Replay.nodeScore(node)
    const version = score?.version?.split(":").pop()?.replace(/^oracle-/, "") ??
      (node.oracleRevision == null ? null : "v" + node.oracleRevision)
    const active = spinning.has(node.status)
    const status = statuses[node.status] || Replay.STAGE_TEXT[node.status] || node.status
    const label = [status, score && "分数 " + Replay.formatNumber(score.value), version,
      selected.has(id) && "◆ 选中"].filter(Boolean).join(" · ")
    const width = Math.max(Bun.stringWidth(id) + 8, Bun.stringWidth(label) + (active ? 2 : 0) + 4)
    widths[pos.depth] = Math.max(widths[pos.depth] || 0, width)
    // Replay visits children first. Keep the parent on its first branch so
    // even the top of a tall, scrollable tree shows its root.
    const y = cards.get(firstChild.get(id))?.y ?? Math.round(pos.x * 4)
    cards.set(id, { id, depth: pos.depth, y, label, active, selected: path.has(id) })
  }
  let width = 0
  const offsets = widths.map(w => {
    const offset = width
    width += w + 5
    return offset
  })
  const children = new Map()
  for (const { from, to, primary } of edges) {
    if (!primary) continue
    if (!children.has(from)) children.set(from, [])
    children.get(from).push(cards.get(to).y + 1)
  }
  const lines = []
  for (const [id, ends] of children) {
    const parent = cards.get(id)
    const mid = parent.y + 1
    const x = offsets[parent.depth] + widths[parent.depth]
    const top = Math.min(mid, ...ends), bottom = Math.max(mid, ...ends)
    const destinations = new Set(ends)
    for (let y = top; y <= bottom; y++) {
      const right = destinations.has(y)
      let joint = "│"
      if (top === bottom) joint = "─"
      else if (y === mid) joint = right ? "┬" : "┐"
      else if (right) joint = y === top ? "┌" : y === bottom ? "└" : "├"
      lines.push({ x, y, text: (y === mid ? "─" : " ") + joint + (right ? "-->" : "") })
    }
  }
  return { cards: [...cards.values()], offsets, widths, lines, width: Math.max(1, width - 5),
    height: Math.max(1, leaves * 4 - 1) }
}

function Tree(props) {
  const [graph, setGraph] = createSignal()
  const [running, setRunning] = createSignal(false)
  const [frame, setFrame] = createSignal(0)
  createEffect(() => {
    if (!props.live || !running() || (!authorActive() && !graph()?.cards.some(card => card.active))) return
    const timer = setInterval(() => setFrame(n => (n + 1) % frames.length), 120)
    onCleanup(() => clearInterval(timer))
  })
  const [header, setHeader] = createSignal("读取中")
  const [author, setAuthor] = createSignal("")
  const [authorActive, setAuthorActive] = createSignal(false)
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
        setRunning(!terminal)
        const phase = Replay.STATUS_TEXT[page.run.status] || page.run.status
        setHeader(page.has_more ? "载入历史…" : !terminal && !live ? "已脱离 · " + phase : phase)
        if (events.length) {
          setGraph(diagram(state))
          const round = state.authorRounds.at(-1)
          setAuthorActive(Boolean(round && !round.failed && !round.end))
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
    <Show when={author()}><text fg={props.fg}>{author()}{authorActive() && running() && props.live ? " " + frames[frame()] : ""}</text></Show>
    <scrollbox height={Math.min(props.height, graph()?.height || 1)} scrollX>
      <Show when={graph()?.cards.length} fallback={<text fg={props.fg}>等待节点事件…</text>}>
        <box width={graph().width} height={graph().height} flexShrink={0}>
          <For each={graph().lines}>{line =>
            <text position="absolute" left={line.x} top={line.y} fg={props.fg}>{line.text}</text>}
          </For>
          <For each={graph().cards}>{card =>
            <box position="absolute" left={graph().offsets[card.depth]} top={card.y}
              width={graph().widths[card.depth]} height={3} border borderStyle="rounded"
              borderColor={card.selected ? "#329665" : props.fg} paddingX={1} title={" " + card.id + " "}>
              <text fg={props.fg} wrapMode="none">{card.active && props.live && running() ? frames[frame()] + " " : ""}{card.label}</text>
            </box>}
          </For>
        </box>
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
  let turnEnded = false
  let calledXgGo = false
  for (let i = messages.length - 1; i >= 0; i--) {
    const message = messages[i]
    if (message.type === "idle") {
      turnEnded = true
      calledXgGo = false
    }
    if (message.type === "user" && isNewMctsCommand(message.text)) {
      if (turnEnded && !calledXgGo) return
      return { pending: "等待任务受理…" }
    }
    if (message.type !== "assistant") continue
    for (let j = message.content.length - 1; j >= 0; j--) {
      const part = message.content[j]
      if (part.type !== "tool") continue
      if (part.name.startsWith("xg-go_") || part.name === "xg_go_live_follow") calledXgGo = true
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
          context.ui.dialog.show(() => <Frame fg={context.theme.text.base}><Tree fg={context.theme.text.base} id={id} live height={Math.max(3, Math.floor(process.stdout.rows / 2) || 12)} /></Frame>)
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
        return <Show when={id() || (local && view()?.pending) || active()}>
          <Frame fg={context.theme.text.base}>
          <Show when={local && view()?.pending}>{label => <text fg={context.theme.text.base}>MCTS 树 · {label()}</text>}</Show>
          <Show when={id()} keyed>{run => <Tree fg={context.theme.text.base} id={run} live={view()?.live} height={Math.min(21, Math.max(5, Math.floor((context.renderer?.height || 32) * 0.4)))} />}</Show>
          <Show when={active()?.id} keyed>{() => <FollowPanel fg={context.theme.text.base} page={active()?.state.metadata} maxHeight={id() ? 3 : Infinity} />}</Show>
          </Frame>
        </Show>
      },
    })
  },
}
