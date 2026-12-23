mod check;
mod follow;
mod output;
mod start;
use std::io::IsTerminal;

use clap::{Parser, Subcommand};
use orchestration_contract::run::RunError;
use orchestration_run_manager::{
    config::{installed_algorithms, Configuration},
    entry::command::Command,
    service::Service,
    Result, RunManager,
};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;

include!("arguments.rs");

fn run_words(
    mut direct: Vec<String>,
    prompt_profile: Option<String>,
    preset: Option<String>,
) -> Result<Command> {
    if let Some(profile) = prompt_profile {
        direct.splice(..0, ["--prompt-profile".into(), profile]);
    }
    if let Some(preset) = preset {
        direct.splice(..0, ["--preset".into(), preset]);
    }
    Command::words(direct, true)
}

impl Arguments {
    fn normalize_output_flags(&mut self) {
        let words = match &mut self.action {
            Action::Run { direct, detach, .. } => {
                *detach |= take_flag(direct, "--detach");
                direct
            }
            Action::Status(query) | Action::Cancel(query) | Action::Result(query) => {
                &mut query.words
            }
            Action::List { ids, query } => {
                *ids |= take_flag(&mut query.words, "--ids");
                &mut query.words
            }
            _ => return,
        };
        self.json |= take_flag(words, "--json");
    }
}

fn take_flag(words: &mut Vec<String>, flag: &str) -> bool {
    let mut options = true;
    let mut found = false;
    words.retain(|word| {
        options &= word != "--";
        let matched = options && word == flag;
        found |= matched;
        !matched
    });
    found
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut args = Arguments::parse();
    args.normalize_output_flags();
    let human = !args.json && std::io::stdout().is_terminal();
    let setup = matches!(args.action, Action::Setup);
    if let Err(error) = run(args, human).await {
        if setup {
            let (red, reset) = if std::io::stderr().is_terminal() {
                ("\x1b[31m", "\x1b[0m")
            } else {
                ("", "")
            };
            eprintln!(
                "\n{red}error:{reset}\n    {}\n\n{red}Setup failed.{reset}",
                output::first_line(&error.to_string())
            );
            std::process::exit(1);
        }
        eprintln!(
            "{}",
            error.downcast_ref::<RunError>().map_or_else(
                || error.to_string(),
                |error| {
                    if human {
                        output::first_line(&error.message)
                    } else {
                        error.json()
                    }
                }
            )
        );
        std::process::exit(1);
    }
}

async fn run(args: Arguments, human: bool) -> Result<()> {
    let path = match args.config {
        Some(path) => path,
        None => {
            let home = std::env::var_os("HOME")
                .ok_or("HOME is required to find ~/.config/xg-go/config.json; or pass --config")?;
            PathBuf::from(home).join(".config/xg-go/config.json")
        }
    };
    if matches!(args.action, Action::Check) {
        return check::run(&path).await;
    }
    let config_path = std::fs::canonicalize(&path)?;
    let config = if matches!(args.action, Action::Reap | Action::ReconcileUsage { .. }) {
        Configuration::load_for_recovery(&config_path)
    } else {
        Configuration::load(&config_path)
    };
    if matches!(args.action, Action::Algorithms) {
        let config = config.map_err(|error| {
            format!("{} is not valid for this version: {error}", path.display())
        })?;
        println!(
            "{}",
            serde_json::to_string(&installed_algorithms(&config)?)?
        );
        return Ok(());
    }
    let config = config?;
    let setup_script = config
        .package_directory
        .as_ref()
        .map(|root| root.join("plugins/setup.py"))
        .filter(|path| path.is_file());
    if matches!(args.action, Action::Setup) {
        let script = setup_script.ok_or("Install xg-go from a release to use xg-go setup")?;
        return Err(std::process::Command::new(&config.python_executable)
            .arg("-IB")
            .arg(script)
            .arg(&config_path)
            .exec()
            .into());
    }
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
        command
            .arg(root.join("plugins").join(&target).join("install.py"))
            .arg("--config")
            .arg(&config_path);
        if let Some(directory) = config_dir {
            command.arg("--config-dir").arg(directory);
        }
        if uninstall {
            command.arg("--uninstall");
        } else {
            for algorithm in installed_algorithms(&config)? {
                command.arg("--algorithm").arg(algorithm);
            }
        }
        if !command.status()?.success() {
            return Err(format!("{target} installation failed").into());
        }
        return Ok(());
    }
    if let Action::View {
        runs_dir,
        port,
        listen,
        token_file,
        public_host,
        show_share_link,
    } = args.action
    {
        let runs_dir = runs_dir
            .map(std::path::absolute)
            .transpose()?
            .unwrap_or(config.runs_dir);
        let mut command = std::process::Command::new(&config.python_executable);
        command
            .args(["-I", "-m", "xgovernor_viewer", "serve", "--runs-dir"])
            .arg(runs_dir)
            .current_dir("/")
            .env_clear()
            .env("PATH", "/usr/local/bin:/usr/bin:/bin");
        if let Some(port) = port {
            command.arg("--port").arg(port.to_string());
        }
        if let Some(address) = listen {
            command.arg("--listen").arg(address);
        }
        if let Some(path) = token_file {
            command.arg("--token-file").arg(std::path::absolute(path)?);
        }
        if let Some(host) = public_host {
            command.arg("--public-host").arg(host);
        }
        if show_share_link {
            command.arg("--show-share-link");
        }
        return Err(command.exec().into());
    }
    if let Action::Export {
        run_id,
        pending,
        candidate,
        output,
    } = args.action
    {
        let manager = RunManager::open_read_only(&config.runs_dir)?
            .with_run_configuration(&config, &run_id)?;
        if let Some(node) = candidate {
            manager.export_candidate(&run_id, &node, &output, config.export_max_bytes)?;
        } else if let Some(node) = pending {
            manager.export_pending(&run_id, &node, &output, config.export_max_bytes)?;
        } else {
            manager.export_run(&run_id, &output, config.export_max_bytes)?;
        }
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
        Action::Status(_) | Action::Result(_) | Action::List { .. }
    ) {
        RunManager::open_read_only(&config.runs_dir)?
    } else {
        RunManager::open(&config.runs_dir, Vec::new())?
    }
    .with_configuration(&config);
    let mut service = Service {
        manager,
        configuration: config_path,
        executable: std::env::current_exe()?,
    };
    let ids = matches!(args.action, Action::List { ids: true, .. });
    let query_verb = match &args.action {
        Action::Status(_) => "status",
        Action::Cancel(_) => "cancel",
        Action::Result(_) => "result",
        Action::List { .. } => "list",
        _ => "",
    };
    let value = match args.action {
        Action::Run {
            request,
            agent,
            detach,
            direct,
            prompt_profile,
            algorithm,
            preset,
            confirm,
        } => {
            let mut command = if let Some(path) = request {
                let wire =
                    serde_json::from_slice::<orchestration_mcp::UniqueJson>(&std::fs::read(path)?)?;
                Command::file(wire.0)?
            } else {
                run_words(direct, prompt_profile, preset)?
            };
            if let Some(token) = confirm {
                command.set_confirmation(token)?;
            }
            let agent = agent.as_deref().map(str::parse).transpose()?;
            service.manager = service
                .manager
                .with_solver_override(command.solver_override(agent)?);
            let client = start::McpEntry { service, config };
            let (mut value, auto_follow) =
                start::command(&client, command, algorithm.as_deref(), true, !args.json).await?;
            if let Some(serde_json::Value::String(warning)) =
                value.as_object_mut().and_then(|v| v.remove("warning"))
            {
                eprintln!("{warning}");
            }
            if human {
                output::run(&value);
                if let Some(run) = value["run_id"].as_str().filter(|_| auto_follow && !detach) {
                    follow::run(&client, run, None, None).await?;
                }
                return Ok(());
            }
            value
        }
        Action::Status(query)
        | Action::Cancel(query)
        | Action::Result(query)
        | Action::List { query, .. } => {
            use orchestration_mcp::query::Query;
            let words = std::iter::once(query_verb.to_owned())
                .chain(query.words)
                .collect();
            let client = start::McpEntry { service, config };
            let query = Command::words(words, false)?.into_query()?;
            if let Query::Status(req, snapshot) = &query {
                if human {
                    let after = (!snapshot).then_some(req.after_sequence);
                    return follow::run(&client, &req.run_id, after, Some(req.limit)).await;
                }
            }
            if ids {
                let Query::List(request) = query else {
                    unreachable!()
                };
                let page = client.service.manager.list_recent_runs(request)?;
                for run in page.runs {
                    println!("{}", run.run_id);
                }
                return Ok(());
            }
            let mut value = query.execute(&client, false).await?;
            if !human {
                value.as_object_mut().unwrap().remove("display");
            }
            match (human, query_verb) {
                (true, "result") => return output::result(&client, value).await,
                (true, "list") => return output::list(value),
                _ => value,
            }
        }
        Action::Mcp { agent } => {
            let agent = agent.as_deref().map(str::parse).transpose()?;
            service.manager = service
                .manager
                .with_solver_override(agent)
                .with_stdio_owner()?;
            let manager = service.manager.clone();
            let transport = orchestration_mcp::McpServer::new(start::McpEntry { service, config })
                .serve(
                    tokio::io::BufReader::new(tokio::io::stdin()),
                    tokio::io::stdout(),
                )
                .await;
            let cancellation = manager.cancel_stdio_runs();
            transport?;
            cancellation?;
            return Ok(());
        }
        Action::Worker { run_id, supervise } => {
            if supervise {
                service.supervise_worker(&run_id).await?;
            } else {
                orchestration_run_manager::entry::run_worker(&service.manager, &config, &run_id)
                    .await?;
            }
            return Ok(());
        }
        Action::ReconcileUsage { run_id } => serde_json::to_value(
            orchestration_run_manager::entry::reconcile_usage(&service.manager, &config, &run_id)
                .await?,
        )?,
        Action::Algorithms
        | Action::Check
        | Action::Setup
        | Action::Install { .. }
        | Action::Reap
        | Action::Export { .. }
        | Action::View { .. } => {
            unreachable!()
        }
    };
    println!("{}", serde_json::to_string(&value)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn custom_flags_before_and_after_goal() {
        for args in [
            ["--prompt-profile", "fast", "repair"],
            ["repair", "--prompt-profile", "fast"],
        ] {
            let parsed =
                Arguments::try_parse_from(["xg-go", "run"].into_iter().chain(args)).unwrap();
            let Action::Run {
                prompt_profile,
                direct,
                ..
            } = parsed.action
            else {
                unreachable!()
            };
            let cfg =
                serde_json::from_value(json!({"runs_dir":"runs","algorithms_dir":"algorithms"}))
                    .unwrap();
            let command = run_words(direct, prompt_profile, None).unwrap();
            assert!(command
                .request(&cfg, None)
                .err()
                .unwrap()
                .to_string()
                .contains("unknown prompt profile: fast"));
        }
    }

    #[test]
    fn direct_flags_build_the_same_request_as_json() {
        let flags = concat!(
            "--goal repair --repo repo ",
            "-a mcts --param branching=1 --param search_policy=versioned",
        );
        let text = flags.strip_prefix("--goal ").unwrap();
        let repeated = format!("{text} --param branching=2");
        let error = Command::parse(&repeated, true).err().unwrap();
        assert_eq!(
            error.downcast_ref::<RunError>().unwrap().code,
            orchestration_contract::run::RunErrorCode::InvalidRequest
        );
        let args =
            Arguments::try_parse_from(["xg-go", "run"].into_iter().chain(flags.split_whitespace()))
                .unwrap();
        let Action::Run {
            direct, algorithm, ..
        } = args.action
        else {
            unreachable!()
        };
        let config = serde_json::from_value(json!({
            "runs_dir":"runs", "algorithms_dir":"algorithms",
        }))
        .unwrap();
        let direct = Command::words(direct, true)
            .unwrap()
            .request(&config, algorithm.as_deref())
            .unwrap()
            .0;
        let mut parsed = Command::parse(text, true)
            .unwrap()
            .request(&config, None)
            .unwrap()
            .0;
        parsed.start_key = direct.start_key.clone();
        assert_eq!(direct, parsed);
        let wire = json!({
            "start_key":direct.start_key, "goal":"repair", "content":"",
            "code_source":{"kind":"local_repository","path":std::path::absolute("repo").unwrap()},
            "config":{},
            "algorithm":"mcts","algorithm_parameters":{"branching":1,"search_policy":"versioned"},
        });
        assert_eq!(direct.config.algorithm.parameters["branching"], 1);
        assert_eq!(
            direct.config.algorithm.parameters["search_policy"],
            "versioned"
        );
        assert_eq!(
            direct,
            Command::file(wire)
                .unwrap()
                .request(&config, None)
                .unwrap()
                .0
        );
        assert!(Arguments::try_parse_from(
            ["xg-go", "run", "--request", "request.json"]
                .into_iter()
                .chain(flags.split_whitespace())
        )
        .is_err());
    }
}
