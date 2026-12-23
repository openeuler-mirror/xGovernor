#[derive(Parser)]
#[command(
    name = "xg-go",
    bin_name = "xg-go",
    about = "Run algorithms in durable background workers"
)]
struct Arguments {
    /// Explicit unified configuration; no legacy environment fallback.
    #[arg(long)]
    config: Option<PathBuf>,
    /// Emit structured JSON for scripts.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Start a background run from flags or a JSON request.
    Run {
        #[arg(long, conflicts_with = "direct")]
        request: Option<PathBuf>,
        /// Solver Agent (opencode or xiaoo).
        #[arg(long, value_parser = ["opencode", "xiaoo"])]
        agent: Option<String>,
        /// Print the receipt and leave the run in the background.
        #[arg(long)]
        detach: bool,
        #[arg(
            trailing_var_arg = true,
            allow_hyphen_values = true,
            value_name = "GOAL AND OPTIONS"
        )]
        direct: Vec<String>,
        /// Installed algorithm name. Defaults to the configured algorithm, then mcts.
        #[arg(short, long)]
        algorithm: Option<String>,
        /// Name from prompt_profiles in config.json.
        #[arg(long, conflicts_with = "request")]
        prompt_profile: Option<String>,
        /// MCTS search level. Custom uses algorithm_parameters.mcts in the active config.
        #[arg(long, value_parser = ["Low", "Medium", "High", "Custom"], ignore_case = true, conflicts_with = "request")]
        preset: Option<String>,
        /// Confirm a preview using its confirm_token.
        #[arg(long)]
        confirm: Option<String>,
    },
    /// Follow a run in the terminal, or return one snapshot for scripts.
    Status(Query),
    Cancel(Query),
    Result(Query),
    /// Write a portable JSON run record to a new file.
    Export {
        run_id: String,
        /// Export only this unscored candidate for manual review after the run ends.
        #[arg(long, value_name = "NODE_ID")]
        pending: Option<String>,
        /// Export one retained, scored, non-winning candidate for manual review.
        #[arg(long, value_name = "NODE_ID", conflicts_with = "pending")]
        candidate: Option<String>,
        #[arg(long)]
        output: PathBuf,
    },
    /// Serve the local run viewer in the foreground.
    View {
        /// Read records from this directory instead of the configured runs directory.
        #[arg(long, value_name = "PATH")]
        runs_dir: Option<PathBuf>,
        /// Listen on this port instead of finding a free port from 38765.
        #[arg(long)]
        port: Option<u16>,
        /// Bind to this address (default: 127.0.0.1).
        #[arg(long, value_name = "ADDR")]
        listen: Option<String>,
        /// Use this private access token file for a non-loopback listener.
        #[arg(long, value_name = "PATH")]
        token_file: Option<PathBuf>,
        /// Published host for a non-loopback listener (required for wildcard addresses).
        #[arg(long, value_name = "HOST")]
        public_host: Option<String>,
        /// Print the link containing the access token on a private terminal.
        #[arg(long)]
        show_share_link: bool,
    },
    List {
        /// Print one recent run ID per line.
        #[arg(long)]
        ids: bool,
        #[command(flatten)]
        query: Query,
    },
    Mcp {
        /// Solver Agent for runs started by this MCP server (opencode or xiaoo).
        #[arg(long, value_parser = ["opencode", "xiaoo"])]
        agent: Option<String>,
    },
    /// List the installed algorithms.
    Algorithms,
    /// Settle expired own E2B resources from durable run journals.
    Reap,
    /// Reconcile the recorded model usage of an interrupted run.
    ReconcileUsage {
        run_id: String,
    },
    /// Check local dependencies for the default solver and backend.
    Check,
    /// Register plugins and optionally set the default solver Agent.
    Setup,
    Install {
        #[arg(long)]
        target: String,
        #[arg(long)]
        config_dir: Option<PathBuf>,
        #[arg(long)]
        uninstall: bool,
    },
    #[command(hide = true)]
    Worker {
        #[arg(long, hide = true)]
        supervise: bool,
        run_id: String,
    },
}

#[derive(clap::Args)]
struct Query {
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    words: Vec<String>,
}
