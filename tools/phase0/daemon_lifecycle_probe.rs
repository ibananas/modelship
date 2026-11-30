use std::env;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const LOCK_EX: i32 = 2;
const LOCK_NB: i32 = 4;

unsafe extern "C" {
    fn flock(fd: i32, operation: i32) -> i32;
    fn setsid() -> i32;
}

fn lock_path(socket: &Path) -> PathBuf {
    socket.with_extension("lock")
}

fn send(socket: &Path, message: &str) -> Result<String, String> {
    let mut stream = UnixStream::connect(socket).map_err(|error| error.to_string())?;
    stream
        .write_all(message.as_bytes())
        .map_err(|error| error.to_string())?;
    stream
        .shutdown(Shutdown::Write)
        .map_err(|error| error.to_string())?;
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .map_err(|error| error.to_string())?;
    Ok(response)
}

fn serve(socket: &Path) -> Result<(), String> {
    if let Some(parent) = socket.parent() {
        fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    }
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lock_path(socket))
        .map_err(|error| error.to_string())?;
    // SAFETY: flock is called with a valid, open file descriptor and constant flags.
    if unsafe { flock(lock.as_raw_fd(), LOCK_EX | LOCK_NB) } != 0 {
        return Err("another probe daemon owns the lock".to_owned());
    }
    if socket.exists() {
        fs::remove_file(socket).map_err(|error| error.to_string())?;
    }
    let listener = UnixListener::bind(socket).map_err(|error| error.to_string())?;
    fs::set_permissions(socket, fs::Permissions::from_mode(0o600))
        .map_err(|error| error.to_string())?;

    for connection in listener.incoming() {
        let mut stream = connection.map_err(|error| error.to_string())?;
        let mut request = String::new();
        stream
            .read_to_string(&mut request)
            .map_err(|error| error.to_string())?;
        match request.as_str() {
            "ping" => stream
                .write_all(b"pong")
                .map_err(|error| error.to_string())?,
            "shutdown" => {
                stream
                    .write_all(b"bye")
                    .map_err(|error| error.to_string())?;
                break;
            }
            _ => stream
                .write_all(b"unknown")
                .map_err(|error| error.to_string())?,
        }
    }
    drop(listener);
    fs::remove_file(socket).map_err(|error| error.to_string())?;
    Ok(())
}

fn launch(socket: &Path) -> Result<(), String> {
    let executable = env::current_exe().map_err(|error| error.to_string())?;
    let mut command = Command::new(executable);
    command
        .arg("serve")
        .arg(socket)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // SAFETY: pre_exec runs after fork and before exec; setsid takes no Rust-owned pointers.
    unsafe {
        command.pre_exec(|| {
            if setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let child = command.spawn().map_err(|error| error.to_string())?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if send(socket, "ping").as_deref() == Ok("pong") {
            println!("{{\"launched\":true,\"pid\":{}}}", child.id());
            return Ok(());
        }
        thread::sleep(Duration::from_millis(50));
    }
    Err("probe daemon did not become ready within 5 seconds".to_owned())
}

fn path_argument() -> Result<PathBuf, String> {
    env::args_os()
        .nth(2)
        .map(PathBuf::from)
        .ok_or_else(|| "missing socket path".to_owned())
}

fn run() -> Result<(), String> {
    let command = env::args().nth(1).ok_or_else(|| {
        "usage: daemon_lifecycle_probe <launch|serve|ping|shutdown> <socket>".to_owned()
    })?;
    let socket = path_argument()?;
    match command.as_str() {
        "launch" => launch(&socket),
        "serve" => serve(&socket),
        "ping" => {
            println!("{}", send(&socket, "ping")?);
            Ok(())
        }
        "shutdown" => {
            println!("{}", send(&socket, "shutdown")?);
            Ok(())
        }
        _ => Err(format!("unknown command: {command}")),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
