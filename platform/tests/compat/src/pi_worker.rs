#[tokio::main]
async fn main() -> Result<(), String> {
    platform_agent_pi::run_worker_from_env().await
}
