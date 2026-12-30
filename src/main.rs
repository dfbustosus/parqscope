#![forbid(unsafe_code)]
#![deny(missing_docs)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

//! `parqscope` CLI binary entrypoint for tracing, comparing, optimizing, and CI-gating
//! Parquet HTTP Range I/O.

use std::process::ExitCode;

use clap::Parser;

fn main() -> ExitCode {
    // Windows defaults to a 1 MiB main-thread stack; clap parsing of the full
    // command tree can exceed that in debug builds. Run the CLI on a larger stack.
    let spawned = std::thread::Builder::new()
        .name("parqscope-main".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(run_cli_on_runtime);
    match spawned {
        Ok(handle) => handle.join().unwrap_or(ExitCode::FAILURE),
        Err(err) => {
            eprintln!("error: failed to start parqscope main thread: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run_cli_on_runtime() -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("error: failed to start async runtime: {err}");
            return ExitCode::FAILURE;
        }
    };
    runtime.block_on(async {
        let cli = parqscope::cli::Cli::parse();
        match Box::pin(parqscope::cli::run_cli(cli)).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("error: {err}");
                if let Some(hint) = err.hint() {
                    eprintln!("hint: {hint}");
                }
                match err {
                    parqscope::Error::GateFailed(_) => ExitCode::from(2),
                    _ => ExitCode::FAILURE,
                }
            }
        }
    })
}
