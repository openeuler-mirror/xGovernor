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

impl Arguments {
    fn normalize_output_flags(&mut self) {
        let words = match &mut self.action {
            Action::Run { direct, detach, .. } => {
                *detach |= take_flag(direct, "--detach");
                direct
            }
            Action::Result(query) => &mut query.words,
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
    let config_path = std::fs::canonicalize(&path)?;
    let config = Configuration::load(&config_path);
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
    if let Action::Export { run_id, output } = args.action {
        RunManager::open_read_only(&config.runs_dir)?
            .with_run_configuration(&config, &run_id)?
            .export_run(&run_id, &output, config.export_max_bytes)?;
        return Ok(());
    }
    if matches!(args.action, Action::Reap) {
        println!(
            "{}",
            serde_json::to_string(&orchestration_run_manager::entry::reap(&config).await?)?
        );
        return Ok(());
    }
    if matches!(args.action, Action::Mcp { .. })
        && std::env::var_os("XG_GO_MCP_URL").is_some_and(|value| !value.is_empty())
    {
        return Err("stdio MCP plugins do not support remote MCP mode".into());
    }
    let manager = if matches!(
        args.action,
        Action::Status { .. } | Action::Result(_) | Action::List { .. }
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
            mut direct,
            algorithm,
            preset,
            confirm_workspace,
        } => {
            if let Some(preset) = preset {
                direct.splice(..0, ["--preset".into(), preset]);
            }
            let command = Command::words(direct, true)?;
            let agent = agent.as_deref().map(str::parse).transpose()?;
            service.manager = service
                .manager
                .with_solver_override(command.solver_override(agent)?);
            let client = start::McpEntry { service, config };
            let value = if let Some(path) = request {
                let wire =
                    serde_json::from_slice::<orchestration_mcp::UniqueJson>(&std::fs::read(path)?)?
                        .0;
                let request = orchestration_run_manager::entry::normalize_start_request(
                    wire,
                    algorithm.as_deref(),
                    None,
                    Some(&client.config),
                )?;
                start::run(
                    &client.service,
                    &client.config,
                    request,
                    confirm_workspace,
                    !args.json,
                )
                .await?
            } else {
                start::command(&client, command, algorithm.as_deref(), true, !args.json).await?
            };
            if human {
                output::run(&value);
                if let Some(run) = value["run_id"].as_str().filter(|_| !detach) {
                    follow::run(&client, run, None, None).await?;
                }
                return Ok(());
            }
            value
        }
        Action::Status {
            run_id,
            after_sequence,
            limit,
        } => {
            let client = start::McpEntry { service, config };
            if human {
                return follow::run(&client, &run_id, after_sequence, limit).await;
            }
            let mut words = vec!["status".to_owned()];
            if let Some(after) = after_sequence {
                words.extend(["--after-sequence".into(), after.to_string()]);
            }
            if let Some(limit) = limit {
                words.extend(["--limit".into(), limit.to_string()]);
            }
            words.extend(["--".into(), run_id.clone()]);
            let mut status = Command::words(words, false)?.query(&client, None).await?;
            if let Some(agent) = client.service.manager.solver_agent(&run_id)? {
                status["agent"] = serde_json::to_value(agent)?;
            }
            status
        }
        Action::Cancel(query) | Action::Result(query) | Action::List { query, .. } => {
            let words = std::iter::once(query_verb.to_owned())
                .chain(query.words)
                .collect();
            let client = start::McpEntry { service, config };
            let command = Command::words(words, false)?;
            if ids {
                let request = command.list_request()?;
                let page = client.service.manager.list_recent_runs(request)?;
                for run in page.runs {
                    println!("{}", run.run_id);
                }
                return Ok(());
            }
            let value = command.query(&client, None).await?;
            match (human, query_verb) {
                (true, "result") => {
                    return output::result(&client, serde_json::from_value(value)?, None).await
                }
                (true, "list") => return output::list(&client, value).await,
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
    use orchestration_run_manager::entry::{command::CommandSource, normalize_start_request};
    use serde_json::json;

    #[test]
    fn run_output_flags_leave_positional_arguments_after_the_separator() {
        let mut args = Arguments::try_parse_from([
            "xg-go", "run", "repair", "--detach", "--json", "--", "--detach",
        ])
        .unwrap();
        args.normalize_output_flags();
        let Action::Run { detach, direct, .. } = args.action else {
            unreachable!();
        };
        assert!(args.json && detach);
        assert_eq!(direct, ["repair", "--", "--detach"]);
    }

    #[test]
    fn run_accepts_an_agent_after_text_and_repository_options() {
        use orchestration_run_manager::config::SolverAgentKind;
        for words in [
            vec!["repair", "--agent", "xiaoo"],
            vec!["repair", "--repo", "example", "--agent", "xiaoo"],
        ] {
            let args =
                Arguments::try_parse_from(["xg-go", "run"].into_iter().chain(words)).unwrap();
            let Action::Run { direct, agent, .. } = args.action else {
                unreachable!();
            };
            let command = Command::words(direct, true).unwrap();
            assert_eq!(
                command
                    .solver_override(agent.as_deref().map(str::parse).transpose().unwrap())
                    .unwrap(),
                Some(SolverAgentKind::Xiaoo),
            );
        }
    }

    #[test]
    fn direct_flags_build_the_same_request_as_json() {
        let flags = concat!(
            "--goal repair --repo repo ",
            "-a mcts --param branching=1 --param label=fast",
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
            "runs_dir":"runs", "algorithms_dir":"algorithms", "models":{},
        }))
        .unwrap();
        let direct = Command::words(direct, true)
            .unwrap()
            .request(&config, CommandSource::Local, algorithm.as_deref())
            .unwrap()
            .0;
        let parsed = Command::parse(text, true)
            .unwrap()
            .request(&config, CommandSource::Local, None)
            .unwrap()
            .0;
        assert_eq!(direct, parsed);
        let wire = json!({
            "start_key":direct.start_key, "goal":"repair", "content":"",
            "code_source":{"kind":"local_repository","path":std::path::absolute("repo").unwrap()},
            "config":{},"approval":{},
            "algorithm":"mcts","algorithm_parameters":{"branching":1,"label":"fast"},
        });
        assert_eq!(direct.config.algorithm.parameters["branching"], 1);
        assert_eq!(direct.config.algorithm.parameters["label"], "fast");
        assert_eq!(
            direct,
            normalize_start_request(wire, None, None, None).unwrap()
        );
        assert!(Arguments::try_parse_from(
            ["xg-go", "run", "--request", "request.json"]
                .into_iter()
                .chain(flags.split_whitespace())
        )
        .is_err());
    }
}
