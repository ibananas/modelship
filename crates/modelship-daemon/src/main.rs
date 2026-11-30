use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use modelship_daemon::v1::{V1DaemonOutcome, run_v1_daemon, shutdown_v1_daemon};
use modelship_daemon::{
    DaemonOutcome, DaemonShutdownOutcome, FakeWorkerArgs, run_daemon, run_fake_worker,
    shutdown_daemon,
};

#[derive(Debug, Parser)]
#[command(name = "modelshipd", version, about = "ModelShip local task daemon")]
struct Cli {
    #[arg(long, hide = true)]
    v1: bool,
    #[arg(long, hide = true)]
    detach_session: bool,
    #[arg(long, hide = true)]
    home: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    #[command(name = "__fake-worker", hide = true)]
    FakeWorker(FakeWorkerCommand),
    #[command(name = "__shutdown-existing", hide = true)]
    ShutdownExisting,
}

#[derive(Debug, Args)]
struct FakeWorkerCommand {
    #[arg(long)]
    destination: PathBuf,
    #[arg(long)]
    daemon_lock: PathBuf,
    #[arg(long)]
    daemon_instance: String,
}

fn main() -> ExitCode {
    // Keep thread capacity for blocking jobs in the accepted 256-PID container profile.
    let worker_threads =
        std::thread::available_parallelism().map_or(1, |count| count.get().min(32));
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .build()
        .expect("create daemon runtime")
        .block_on(run())
}

async fn run() -> ExitCode {
    let cli = Cli::parse();
    if cli.v1 {
        if cli.detach_session
            && let Err(error) = nix::unistd::setsid()
        {
            eprintln!("failed to create detached daemon session: {error}");
            return ExitCode::FAILURE;
        }
        return match run_v1_daemon(cli.home).await {
            Ok(V1DaemonOutcome::Stopped | V1DaemonOutcome::AlreadyRunning) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}");
                ExitCode::FAILURE
            }
        };
    }
    match cli.command {
        Some(Command::FakeWorker(command)) => {
            return match run_fake_worker(&FakeWorkerArgs {
                destination: command.destination,
                daemon_lock: command.daemon_lock,
                daemon_instance: command.daemon_instance,
            }) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("{error}");
                    ExitCode::FAILURE
                }
            };
        }
        Some(Command::ShutdownExisting) => {
            let v1 = match shutdown_v1_daemon(cli.home.clone()).await {
                Ok(outcome) => outcome,
                Err(error) => {
                    eprintln!("{error}");
                    return ExitCode::FAILURE;
                }
            };
            return match shutdown_daemon(cli.home).await {
                Ok(DaemonShutdownOutcome::NotRunning)
                    if v1 == DaemonShutdownOutcome::NotRunning =>
                {
                    ExitCode::SUCCESS
                }
                Ok(DaemonShutdownOutcome::NotRunning | DaemonShutdownOutcome::Stopped) => {
                    println!("Stopped running ModelShip daemon.");
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("{error}");
                    ExitCode::FAILURE
                }
            };
        }
        None => {}
    }
    match run_daemon(cli.home, cli.detach_session).await {
        Ok(DaemonOutcome::Stopped | DaemonOutcome::AlreadyRunning) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
