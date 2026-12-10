mod agent;
mod capture;
mod cli;
mod endpoint;
mod stdio;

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
            eprintln!("emanciscoop: {error}\n{}", cli::USAGE);
            return ExitCode::from(2);
        }
    };

    let agent = config.agent.or_else(agent::detect_from_ancestors);
    let capture = match endpoint::EmancipeConfig::from_environment() {
        Ok(endpoint) => Some(capture::Capture::start(
            config.server,
            config.server_id,
            agent,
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
