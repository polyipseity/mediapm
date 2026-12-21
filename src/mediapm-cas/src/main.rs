//! Binary entrypoint for the `mediapm-cas` CLI.

fn main() {
    let worker = std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(run)
        .expect("failed to spawn mediapm-cas worker thread");
    if let Err(payload) = worker.join() {
        std::panic::resume_unwind(payload);
    }
}

/// Builds the multi-thread Tokio runtime and runs the async CAS CLI.
fn run() {
    tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(32 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("failed to build mediapm-cas tokio runtime")
        .block_on(async_main());
}

/// Runs the CAS CLI, reporting a failure as one shared error line.
///
/// Every binary in the workspace prints the same `✗ {error}` line on stderr
/// and exits 1, so a caller reads one shape whichever CLI it invoked.
async fn async_main() {
    if let Err(err) = mediapm_cas::cli::run_from_env().await {
        mediapm_utils::report::print_error(format!("{err:#}"));
        std::process::exit(1);
    }
}
