use std::env;
use std::ffi::CString;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

const AT_FDCWD: i32 = -100;
const RENAME_EXCHANGE: u32 = 2;

unsafe extern "C" {
    fn renameat2(
        old_dir_fd: i32,
        old_path: *const std::ffi::c_char,
        new_dir_fd: i32,
        new_path: *const std::ffi::c_char,
        flags: u32,
    ) -> i32;
}

fn exchange(left: &Path, right: &Path) -> Result<(), String> {
    let left = CString::new(left.as_os_str().as_bytes()).map_err(|error| error.to_string())?;
    let right = CString::new(right.as_os_str().as_bytes()).map_err(|error| error.to_string())?;
    // SAFETY: both C strings are NUL-terminated and remain alive for the syscall.
    let result = unsafe {
        renameat2(
            AT_FDCWD,
            left.as_ptr(),
            AT_FDCWD,
            right.as_ptr(),
            RENAME_EXCHANGE,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error().to_string())
    }
}

fn run(root: &Path) -> Result<(), String> {
    fs::create_dir_all(root).map_err(|error| error.to_string())?;
    let probe = root.join(format!("modelship-atomic-probe-{}", std::process::id()));
    let staging = probe.join("staging");
    let final_path = probe.join("final");
    fs::create_dir_all(&staging).map_err(|error| error.to_string())?;
    fs::create_dir_all(&final_path).map_err(|error| error.to_string())?;
    fs::write(staging.join("generation"), b"new").map_err(|error| error.to_string())?;
    fs::write(final_path.join("generation"), b"old").map_err(|error| error.to_string())?;

    exchange(&staging, &final_path)?;
    let final_value = fs::read_to_string(final_path.join("generation"))
        .map_err(|error| error.to_string())?;
    let staging_value =
        fs::read_to_string(staging.join("generation")).map_err(|error| error.to_string())?;
    if final_value != "new" || staging_value != "old" {
        return Err("rename exchange produced unexpected directory contents".to_owned());
    }

    fs::remove_dir_all(&probe).map_err(|error| error.to_string())?;
    println!(
        "{{\"rename_exchange\":true,\"final_generation\":\"new\",\"staging_generation\":\"old\"}}"
    );
    Ok(())
}

fn main() -> ExitCode {
    let root = env::args_os().nth(1).map_or_else(
        || Err("usage: linux_atomic_exchange_probe <existing-root>".to_owned()),
        |value| Ok(PathBuf::from(value)),
    );
    match root.and_then(|path| run(&path)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
