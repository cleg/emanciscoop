mod capture;
mod cli;
mod endpoint;
mod stdio;

use std::process::ExitCode;

fn main() -> ExitCode {
    let config = match cli::parse(std::env::args_os().skip(1)) {
        Ok(Some(config)) => config,
        Ok(None) => {
            println!("{}", cli::USAGE);
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!("emanciscoop: {error}\n{}", cli::USAGE);
            return ExitCode::from(2);
        }
    };

    let capture = match endpoint::EmancipeConfig::from_environment() {
        Ok(endpoint) => Some(capture::Capture::start(
            config.server,
            config.server_id,
            config.agent,
            config.include_payloads,
            config.max_frame_bytes,
            endpoint,
            config.diagnostics,
        )),
        Err(error) => {
            eprintln!("emanciscoop: capture disabled: {error}");
            None
        }
    };

    stdio::run(config.command, capture)
}
