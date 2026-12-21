//! Binary entrypoint for the `mediapm-cas` CLI.

use mediapm_utils::report::print_error;

fn main() {
    let worker = match std::thread::Builder::new().stack_size(32 * 1024 * 1024).spawn(run) {
        Ok(worker) => worker,
        Err(err) => {
            // A spawn failure is a process failure like any other: one shared
            // error line, then exit 1, so the status agrees with the glyph.
            print_error(format!("failed to spawn mediapm-cas worker thread: {err}"));
            std::process::exit(1);
        }
    };
    if let Err(payload) = worker.join() {
        std::panic::resume_unwind(payload);
    }
}

/// Builds the multi-thread Tokio runtime and runs the async CAS CLI.
fn run() {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(32 * 1024 * 1024)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            print_error(format!("failed to build mediapm-cas tokio runtime: {err}"));
            std::process::exit(1);
        }
    };
    runtime.block_on(async_main());
}

/// Runs the CAS CLI, reporting a failure as one shared error line.
///
/// Every binary in the workspace prints the same `✗ {error}` line on stderr
/// and exits 1, so a caller reads one shape whichever CLI it invoked.
async fn async_main() {
    if let Err(err) = mediapm_cas::cli::run_from_env().await {
        print_error(format!("{err:#}"));
        std::process::exit(1);
    }
}
