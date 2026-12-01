#[tokio::main]
async fn main() {
    if let Err(error) = platform_agent_pi::run_worker_from_env().await {
        eprintln!("Pi worker failed: {error}");
        std::process::exit(1);
    }
}
