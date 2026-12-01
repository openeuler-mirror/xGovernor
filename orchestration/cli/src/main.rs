mod start;

use clap::{Parser, Subcommand};
use orchestration_contract::run::*;
use orchestration_run_manager::{config::Configuration, service::Service, Result, RunManager};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;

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
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Accept a typed StartRequest JSON file and return immediately.
    Run {
        #[arg(long)]
        request: PathBuf,
        /// Installed algorithm name. Defaults to mcts when the request omits it.
        #[arg(short, long)]
        algorithm: Option<String>,
        /// Non-interactive approval of the displayed local workspace manifest SHA-256.
        #[arg(long)]
        confirm_workspace: Option<String>,
    },
    Status {
        run_id: String,
        #[arg(long, default_value_t = 0)]
        after_sequence: u64,
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    Cancel {
        run_id: String,
        #[arg(long, default_value = "user requested cancellation")]
        reason: String,
    },
    Result {
        run_id: String,
    },
    /// Write a portable JSON run record to a new file.
    Export {
        run_id: String,
        #[arg(long)]
        output: PathBuf,
    },
    /// Serve the local run viewer in the foreground.
    View {
        #[arg(long)]
        port: Option<u16>,
    },
    List {
        #[arg(long)]
        source_session_id: Option<String>,
        #[arg(long)]
        cursor: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    Mcp,
    /// Settle expired own E2B resources from durable run journals.
    Reap,
    /// Reconcile the recorded model usage of an interrupted run.
    ReconcileUsage {
        run_id: String,
    },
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
        run_id: String,
    },
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(error) = run().await {
        eprintln!(
            "{}",
            error
                .downcast_ref::<RunError>()
                .map_or_else(|| error.to_string(), RunError::json)
        );
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let args = Arguments::parse();
    let path = match args.config {
        Some(path) => path,
        None => {
            let home = std::env::var_os("HOME")
                .ok_or("HOME is required to find ~/.config/xg-go/config.json; or pass --config")?;
            PathBuf::from(home).join(".config/xg-go/config.json")
        }
    };
    let config_path = std::fs::canonicalize(path)?;
    let config = Configuration::load(&config_path)?;
    if let Action::Install {
        target,
        config_dir,
        uninstall,
    } = args.action
    {
        if !matches!(target.as_str(), "opencode" | "xiaoo" | "dsh") {
            return Err("unsupported install target".into());
        }
        let root = config
            .package_directory
            .as_ref()
            .ok_or("package_directory is required for install")?;
        let mut command = std::process::Command::new(&config.python_executable);
        command.arg(root.join("plugins").join(&target).join("install.py"));
        if let Some(directory) = config_dir {
            command.arg("--config-dir").arg(directory);
        }
        if uninstall {
            command.arg("--uninstall");
        }
        if !command.status()?.success() {
            return Err(format!("{target} installation failed").into());
        }
        return Ok(());
    }
    if let Action::View { port } = args.action {
        let mut command = std::process::Command::new(&config.python_executable);
        command
            .args(["-I", "-m", "xgovernor_viewer", "serve", "--runs-dir"])
            .arg(&config.runs_dir)
            .current_dir("/")
            .env_clear()
            .env("PATH", "/usr/local/bin:/usr/bin:/bin");
        if let Some(port) = port {
            command.arg("--port").arg(port.to_string());
        }
        return Err(command.exec().into());
    }
    if let Action::Export { run_id, output } = args.action {
        RunManager::open_read_only(&config.runs_dir)?.export_run(
            &run_id,
            &output,
            config.export_max_bytes,
        )?;
        return Ok(());
    }
    if matches!(args.action, Action::Reap) {
        println!(
            "{}",
            serde_json::to_string(&orchestration_run_manager::entry::reap(&config).await?)?
        );
        return Ok(());
    }
    let manager = if matches!(
        args.action,
        Action::Status { .. } | Action::Result { .. } | Action::List { .. }
    ) {
        RunManager::open_read_only(&config.runs_dir)?
    } else {
        RunManager::open(&config.runs_dir, Vec::new())?
    };
    let service = Service {
        manager,
        configuration: config_path,
        executable: std::env::current_exe()?,
    };
    let value = match args.action {
        Action::Run {
            request,
            algorithm,
            confirm_workspace,
        } => {
            let mut value: serde_json::Value = serde_json::from_slice(&std::fs::read(request)?)?;
            if let Some(config) = value["config"].as_object_mut() {
                config
                    .entry("backend")
                    .or_insert_with(|| serde_json::json!({"selection":"auto"}));
            }
            let request = orchestration_mcp::decode_start_request(value, algorithm.as_deref())?;
            start::run(&service, &config, request, confirm_workspace).await?
        }
        Action::Status {
            run_id,
            after_sequence,
            limit,
        } => serde_json::to_value(service.manager.status_run(StatusRequest {
            run_id,
            after_sequence,
            limit,
        })?)?,
        Action::Cancel { run_id, reason } => serde_json::to_value(
            service
                .manager
                .cancel_run(CancelRequest { run_id, reason })?,
        )?,
        Action::Result { run_id } => {
            serde_json::to_value(service.manager.result_run(ResultRequest { run_id })?)?
        }
        Action::List {
            source_session_id,
            cursor,
            limit,
        } => serde_json::to_value(service.manager.list_runs(ListRequest {
            source_session_id,
            cursor,
            limit,
        })?)?,
        Action::Mcp => {
            orchestration_mcp::McpServer::new(start::McpEntry { service, config })
                .serve(
                    tokio::io::BufReader::new(tokio::io::stdin()),
                    tokio::io::stdout(),
                )
                .await?;
            return Ok(());
        }
        Action::Worker { run_id } => {
            orchestration_run_manager::entry::run_worker(&service.manager, &config, &run_id)
                .await?;
            return Ok(());
        }
        Action::ReconcileUsage { run_id } => serde_json::to_value(
            orchestration_run_manager::entry::reconcile_usage(&service.manager, &config, &run_id)
                .await?,
        )?,
        Action::Install { .. } | Action::Reap | Action::Export { .. } | Action::View { .. } => {
            unreachable!()
        }
    };
    println!("{}", serde_json::to_string(&value)?);
    Ok(())
}
