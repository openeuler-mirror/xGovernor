#!/bin/sh
# Run each suite as a separate job from the workspace root.
set -eu

# OpenCode admission looks for the wrapper next to the xg-go test binary.
build_opencode_wrapper() {
    cargo build --locked -p xg-opencode-acp --bin xg-opencode-acp
}

case "${1:-}" in
    regular)
        build_opencode_wrapper
        cargo test --locked -p platform-sandbox -p orchestration-backend-own \
            -p orchestration-run-manager -p orchestration-cli -p orchestration-mcp \
            -p platform-compat
        ;;
    bwrap)
        if [ "$(uname -s)" != Linux ]; then
            echo "The bwrap suite requires a Linux runner with user namespaces." >&2
            exit 1
        fi
        # Exercise the installed toolchain directly, with no host Cargo cache in the sandbox.
        export RUSTUP_HOME="$(rustup show home)"
        test -d "$RUSTUP_HOME/toolchains"
        # The default admission test invokes the production probe and must succeed.
        cargo test --locked -p orchestration-run-manager --lib \
            -- --include-ignored bwrap_default_admission_and_recovery worktree_policy_is_pinned
        cargo test --locked -p platform-sandbox --lib worktree::tests:: -- --include-ignored
        cargo test --locked -p orchestration-backend-own --test worktree -- --include-ignored
        build_opencode_wrapper
        cargo test --locked -p orchestration-cli --test check --test workspace_confirmation \
            --test follow_terminal
        ;;
    *)
        echo "Usage: $0 regular|bwrap" >&2
        exit 2
        ;;
esac
