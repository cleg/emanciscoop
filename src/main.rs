mod agent;
mod capture;
mod cli;
mod endpoint;
mod stdio;

use std::io::{self, Write};
use std::process::ExitCode;

fn main() -> ExitCode {
    let config = match cli::parse(std::env::args_os().skip(1)) {
        Ok(cli::Action::Run(config)) => config,
        Ok(cli::Action::Help) => {
            println!("{}", cli::USAGE);
            return ExitCode::SUCCESS;
        }
        Ok(cli::Action::Version) => {
            println!("{}", cli::version_string());
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            let _ = writeln!(io::stderr(), "emanciscoop: {error}\n{}", cli::USAGE);
            return ExitCode::from(2);
        }
    };

    #[cfg(not(debug_assertions))]
    let diagnostics = {
        if config.diagnostics {
            let _ = writeln!(
                io::stderr(),
                "emanciscoop: --diagnostics is ignored in release builds"
            );
        }
        false
    };
    #[cfg(debug_assertions)]
    let diagnostics = config.diagnostics;

    let capture = match endpoint::EmancipeConfig::from_environment() {
        Ok(endpoint) => Some(capture::Capture::start(
            config.server,
            config.server_id,
            config.agent,
            config.include_payloads,
            config.max_frame_bytes,
            endpoint,
            diagnostics,
        )),
        Err(error) => {
            let _ = writeln!(io::stderr(), "emanciscoop: capture disabled: {error}");
            None
        }
    };

    stdio::run(config.command, capture)
}
