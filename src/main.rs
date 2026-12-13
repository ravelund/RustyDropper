//! RustyDropper - UDP packet-loss meter. Made By Ravelund.

mod cli;
mod client;
mod logger;
mod net;
mod pacing;
mod packet;
mod report;
mod sender;
mod server;
mod stats;

use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use clap::Parser;

use cli::{Cli, Command};

fn main() -> ExitCode {
    let cli = Cli::parse();
    eprintln!("RustyDropper {}", cli::VERSION_LINE);

    let stop = Arc::new(AtomicBool::new(false));
    {
        let stop = stop.clone();
        // First Ctrl+C: stop cleanly (BYE, final summary). Second: exit now.
        let _ = ctrlc::set_handler(move || {
            if stop.swap(true, Relaxed) {
                eprintln!("aborted");
                std::process::exit(130);
            }
            eprintln!("stopping... (Ctrl+C again to abort)");
        });
    }
    let _timer = pacing::TimerResolution::raise();

    let res = match cli.command {
        Command::Server(a) => server::run(a, stop),
        Command::Client(a) => client::run(a, stop),
    };
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
