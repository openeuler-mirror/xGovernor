# Run OpenCode through ACP

Use `xg-opencode-acp` to let your client handle file access and shell commands
for OpenCode 2.3.0 or later. The client and OpenCode exchange messages over
standard input and output using the Agent Client Protocol (ACP) v1.

## Start a session

1. Build the executable from the repository root.

   ```sh
   cargo build --locked -p xg-opencode-acp
   ```

2. Configure your ACP client to launch the built executable.

   ```sh
   target/debug/xg-opencode-acp
   ```

   The process waits for the client's first message. It uses the `opencode`
   on your `PATH` and your existing OpenCode model settings and login.
   Set `OPENCODE_EXECUTABLE` to choose a different executable.
   Set `OPENCODE_CONFIG` to use a specific configuration file.

3. Enable file reads, file writes and terminals in the client.
   Give it the absolute path to the workspace when opening the session.

The client receives a permission request before each tool runs.
Treat searches as reads and edits as writes. Allowing shell commands also
lets the agent write files through the shell. OpenCode won't prompt you
with interactive questions.

Directory listings, searches and commands need Bash and standard Linux
utilities in the client's terminal. Commands run until they finish unless
the call specifies a timeout in milliseconds.

OpenCode sees the workspace as `.` across worktree and remote sessions.
Writes, edits and searches report workspace files with relative paths.
The client still receives absolute file paths and terminal working directories.
Use `"${TMPDIR:-/tmp}"` for temporary files in shell commands. Shell output
and file contents retain any absolute paths they contain.

## Continue in another worktree

1. Wait for the turn to finish. Export the conversation using the original
   session ID and data directory.

   ```sh
   target/debug/xg-opencode-acp export "$SESSION" > conversation.json
   ```

2. Set `WORKTREE` to the absolute path of the destination worktree.
   Choose a separate data directory for each destination because imports
   can keep the original session ID.

   ```sh
   export XDG_DATA_HOME="$HOME/.local/share/branch-a"
   target/debug/xg-opencode-acp import conversation.json "$WORKTREE"
   ```

   The command prints just the session ID.

3. Launch the endpoint with the same `XDG_DATA_HOME` you used for import.
   Send `session/load` with the printed ID and the destination worktree.
   You can now continue the conversation in that worktree.
