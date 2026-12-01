import { createEffect, createMemo, createSignal, Show } from "solid-js"

function FollowPanel(props) {
  const [history, setHistory] = createSignal("")
  let cursor
  createEffect(() => {
    const page = props.page
    if (!page || page.next_sequence === cursor) return
    cursor = page.next_sequence
    if (page.rows?.length) {
      setHistory(previous => (previous ? previous + "\n" : "") + page.rows.join("\n"))
    }
  })
  return <box flexDirection="column" flexShrink={0}>
    <text>{props.page?.title}</text>
    <scrollbox scrollX height={props.page?.height} stickyScroll stickyStart="bottom">
      <text width={props.page?.width} wrapMode="none">{history()}</text>
    </scrollbox>
  </box>
}

export default {
  id: "xg-go-view",
  setup(context) {
    context.ui.slot({
      append: "session.composer.top",
      render(input) {
        const active = createMemo(() => {
          const messages = context.data.session.message.list(input.sessionID)
          for (let i = messages.length - 1; i >= 0; i--) {
            const message = messages[i]
            if (message.type !== "assistant") continue
            for (const part of message.content) {
              if (part.type === "tool" && part.name === "xg_go_live_follow" &&
                  part.state.status === "running" && part.state.metadata?.output) return part
            }
            break
          }
        })
        return <Show when={active()?.id} keyed>{() => <FollowPanel page={active()?.state.metadata} />}</Show>
      },
    })
  },
}
