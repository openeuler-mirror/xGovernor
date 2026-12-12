import { execFile } from "node:child_process"
import { promisify } from "node:util"
import { createEffect, createMemo, createSignal, For, onCleanup, Show } from "solid-js"
import Replay from "./replay.mjs"

const cli = ["xg-go"]
const exec = promisify(execFile)
const statuses = { prepared: "就绪", running: "进行中", completed: "完成", cancelled: "已取消", failed: "失败" }
const extensions = new Set(["author_round", "expansion", "oracle", "node_stage", "evaluation", "branch_message", "turn_failed"])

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
const bold = 1, underline = 8 // OpenTUI text attributes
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
    const width = Math.max(Bun.stringWidth(id + "  [● 查看中]") + 8, Bun.stringWidth(label) + (active ? 2 : 0) + 4)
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
  return { nodes: state.nodes, cards: [...cards.values()], offsets, widths, lines, width: Math.max(1, width - 5),
    height: Math.max(1, leaves * 4 - 1) }
}

// Job activity can reach the event log before the algorithm binds it to a node.
function recordActivity(current, turns, event) {
  const { namespace, name, data, version } = event.payload
  if (event.type === "execution" && event.payload.status === "terminal") {
    const turn = turns.get(event.payload.job_id)
    if (turn) turn.finished = true
    return Boolean(turn)
  }
  if (event.type !== "extension" || version !== "1" || typeof data?.job_id !== "string") return false
  if (namespace === "mcts" && name === "turn_binding") {
    current.set(data.node_id, data.job_id)
    return true
  }
  if (namespace !== "agent" || !["turn_activity", "turn_trace", "turn_step"].includes(name)) return false
  if (!turns.has(data.job_id)) turns.set(data.job_id, {})
  const turn = turns.get(data.job_id)
  if (name === "turn_activity") turn.activity = data
  else {
    // Step traces are published when the job settles.
    turn.finished = true
    if (name === "turn_step" && data.kind === "reply" && data.text_excerpt && data.seq > (turn.replySeq ?? -1)) {
      turn.reply = data.text_excerpt
      turn.replySeq = data.seq
    }
  }
  return true
}

function nodeDetail(node, turn, runStatus, result, live) {
  const nodeEnded = Replay.TERMINAL.has(node.status) || node.status?.endsWith("_failed")
  if (nodeEnded || Replay.TERMINAL.has(runStatus)) {
    if ((node.id === "root" || result?.result?.selected_candidate_id === node.id) && result) {
      const outcome = result.failure?.message || result.result?.answer || result.result?.summary
      if (outcome) return "最终结果 · " + outcome
    }
    if (node.failure || ["failed", "interrupted", "cancelled"].includes(node.status) || node.status?.endsWith("_failed")) {
      return "最终结果 · " + (node.failure || Replay.STATUS_TEXT[node.status] || "失败")
    }
    if (!nodeEnded && ["failed", "interrupted", "cancelled"].includes(runStatus)) {
      return "最终结果 · " + Replay.STATUS_TEXT[runStatus]
    }
    const answer = node.messages.at(-1)?.summary?.trim() || turn?.reply?.trim()
    const solution = answer?.match(/<solution>([\s\S]*?)(?:<\/solution>|$)/)?.[1]?.trim()
    const score = Replay.nodeScore(node)
    return "最终结果 · " + (solution || answer || (score && "分数 " + Replay.formatNumber(score.value)) ||
      Replay.STATUS_TEXT[node.status] || Replay.STATUS_TEXT[runStatus] || "未记录结果")
  }
  if (!live) return "已脱离 · " + (Replay.STAGE_TEXT[node.status] || statuses[node.status] || node.status)
  if (turn?.activity && !turn.finished) {
    const activity = turn.activity
    return "LLM · " + (activity.model || "当前调用") + "\nTool · " +
      (activity.tools.filter(Boolean).join("、") || "无")
  }
  if (node.status === "solving" || node.status === "running") {
    return turn?.finished ? "等待节点结果…" : "等待调用状态…"
  }
  return Replay.STAGE_TEXT[node.status] || statuses[node.status] || node.status || "等待运行…"
}

function Tree(props) {
  const [graph, setGraph] = createSignal()
  const [inspectedId, setInspectedId] = createSignal()
  const [hoveredId, setHoveredId] = createSignal()
  const [runStatus, setRunStatus] = createSignal()
  const [result, setResult] = createSignal()
  const [trace, setTrace] = createSignal()
  const [expanded, setExpanded] = createSignal(false)
  const detail = createMemo(() => {
    const node = graph()?.nodes.get(inspectedId())
    return node && trace() && nodeDetail(node, trace().turns.get(trace().current.get(node.id)), runStatus(), result(), props.live)
  })
  props.registerInspector?.({ detail })
  const inlineDetail = () => !props.sidebarVisible && detail()
  // The session view folds a finished tree into a one-line summary. The
  // /mcts-tree dialog opts out so an explicitly opened run stays fully visible.
  const ended = () => Boolean(props.collapsible && graph()?.cards.length && Replay.TERMINAL.has(runStatus()))
  const collapsed = () => ended() && !expanded()
  const summary = () => treeSummary(runStatus(), graph()?.cards.length || 0)
  const treeHeight = () => Math.min(graph()?.height || 1,
    inlineDetail() ? Math.max(3, Math.floor(props.height / 2)) : props.height)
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
    const current = new Map(), turns = new Map()
    setTrace({ current, turns })
    const state = Replay.project({ events: [] })
    const controller = new AbortController()
    let timer
    let cursor = 0
    async function refresh() {
      try {
        const page = await query(["status", id, "--after-sequence", String(cursor), "--limit", "128"], controller.signal)
        if (controller.signal.aborted) return
        let traceChanged = false
        for (const event of page.events) {
          if (event.sequence > cursor && recordActivity(current, turns, event)) traceChanged = true
        }
        if (traceChanged) setTrace({ current, turns })
        const events = page.events.filter(e => e.sequence > cursor &&
          (["node", "score", "selection"].includes(e.type) ||
            (e.type === "extension" && e.payload.namespace === "mcts" && extensions.has(e.payload.name))))
        Replay.projectEvents(state, events)
        cursor = page.next_sequence
        setError("")
        const terminal = Replay.TERMINAL.has(page.run.status)
        if (!page.has_more) setRunStatus(page.run.status)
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
        if (terminal && !page.has_more) {
          const final = await query(["result", id], controller.signal)
          if (!controller.signal.aborted) setResult(final)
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
    <Show when={ended()} fallback={
      <text fg={props.fg}>MCTS 树 · {header()} · {props.id}{graph()?.cards.length && !inlineDetail() ? " · 点击节点查看详情" : ""}</text>
    }>
      <box onMouseDown={event => { if (event.button === 0) setExpanded(current => !current) }}>
        <text fg={props.fg}>{summary()}{expanded() ? " · 点击收起" : " · 点击展开回溯"}</text>
      </box>
    </Show>
    <Show when={result()?.patch_message}><text fg={props.fg}>{result().patch_message}</text></Show>
    <Show when={!collapsed()}>
      <Show when={error()}><text fg={props.fg}>{error()}</text></Show>
      <Show when={author()}><text fg={props.fg}>{author()}{authorActive() && running() && props.live ? " " + frames[frame()] : ""}</text></Show>
      <scrollbox height={treeHeight()} scrollX>
        <Show when={graph()?.cards.length} fallback={<text fg={props.fg}>等待节点事件…</text>}>
          <box width={graph().width} height={graph().height} flexShrink={0}>
            <For each={graph().lines}>{line =>
              <text position="absolute" left={line.x} top={line.y} fg={props.fg}>{line.text}</text>}
            </For>
            <For each={graph().cards}>{card =>
              <box position="absolute" left={graph().offsets[card.depth]} top={card.y}
                onMouseOver={() => setHoveredId(card.id)}
                onMouseOut={() => setHoveredId(current => current === card.id ? undefined : current)}
                onMouseDown={event => { if (event.button === 0) setInspectedId(current => current === card.id ? undefined : card.id) }}
                width={graph().widths[card.depth]} height={3} border borderStyle={inspectedId() === card.id ? "double" : "rounded"}
                borderColor={card.selected ? "#329665" : props.fg} paddingX={1} title={" " + card.id + (inspectedId() === card.id ? "  [● 查看中] " : hoveredId() === card.id ? "  [→ 打开] " : "  [详情 ›] ")}>
                <text selectable={false} fg={props.fg} attributes={inspectedId() === card.id ? bold : hoveredId() === card.id ? underline : 0} wrapMode="none">{card.active && props.live && running() ? frames[frame()] + " " : ""}{card.label}</text>
              </box>}
            </For>
          </box>
        </Show>
      </scrollbox>
      <Show when={inlineDetail()}>
        <scrollbox height={Math.max(2, props.height - treeHeight())}>
          <text fg={props.fg}>{detail()}</text>
        </scrollbox>
      </Show>
    </Show>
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

const summaryStatuses = {
  accepted: "已接受", running: "运行中", cancelling: "取消中", completed: "已完成",
  cancelled: "已取消", failed: "失败", interrupted: "中断",
}

// A finished session run folds into this one-line summary (已完成 · N 节点)
// instead of leaving the full search tree in every later conversation turn.
// `nodes` is the number of cards drawn in the tree.
function treeSummary(status, nodes) {
  const text = summaryStatuses[status] || (typeof status === "string" && status ? status : "已完成")
  return text + " · " + (Number.isFinite(nodes) ? nodes : 0) + " 节点"
}

export default {
  id: "xg-go-view",
  setup(context) {
    const local = process.env.XG_GO_MCP_URL === undefined
    const [sidebarSession, setSidebarSession] = createSignal()
    const [inspector, setInspector] = createSignal()
    if (local) context.ui.slot({
      append: "sidebar.content",
      render(input) {
        createEffect(() => {
          const session = input.sessionID
          setSidebarSession(session)
          onCleanup(() => setSidebarSession(current => current === session ? undefined : current))
        })
        const selected = () => inspector()?.session === input.sessionID ? inspector() : undefined
        return <Show when={selected()?.detail()}>
          <text fg={context.theme.text.base}>{selected().detail()}</text>
        </Show>
      },
    })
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
          <Show when={id()} keyed>{run => <Tree fg={context.theme.text.base} id={run} live={view()?.live} collapsible
            sidebarVisible={sidebarSession() === input.sessionID}
            registerInspector={source => {
              const entry = { ...source, session: input.sessionID }
              setInspector(entry)
              onCleanup(() => setInspector(current => current === entry ? undefined : current))
            }}
            height={Math.min(21, Math.max(5, Math.floor((context.renderer?.height || 32) * 0.4)))} />}</Show>
          <Show when={active()?.id} keyed>{() => <FollowPanel fg={context.theme.text.base} page={active()?.state.metadata} maxHeight={id() ? 3 : Infinity} />}</Show>
          </Frame>
        </Show>
      },
    })
  },
}
