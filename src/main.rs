use mcprun::ansi::Logger;
use mcprun::config::{Cli, CliAction, ServerConfig};
use mcprun::server::bind_and_run;
use mcprun::sync::{ShutdownSignal, create_nonblocking_pipe};
use std::os::unix::io::RawFd;
use std::process::ExitCode;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

static SIGNAL_WAKE_FD: AtomicI32 = AtomicI32::new(-1);

extern "C" fn handle_posix_signal(_sig: libc::c_int) {
    let fd = SIGNAL_WAKE_FD.load(Ordering::Relaxed);
    if fd >= 0 {
        let byte = [1u8; 1];
        unsafe {
            let _ = libc::write(fd, byte.as_ptr().cast(), 1);
        }
    }
}

fn main() -> ExitCode {
    dispatch_cli(Cli::parse_env_and_args(), run)
}

fn dispatch_cli(
    parsed: Result<CliAction, String>,
    runner: fn(Cli) -> Result<(), String>,
) -> ExitCode {
    let cli = match parsed {
        Ok(CliAction::Run(cli)) => cli,
        Ok(CliAction::PrintAndExit(text)) => {
            print!("{text}");
            return ExitCode::SUCCESS;
        }
        Err(err) => {
            eprintln!("mcprun error: {err}");
            return ExitCode::from(2);
        }
    };
    if let Err(err) = runner(cli) {
        eprintln!("mcprun error: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn run(cli: Cli) -> Result<(), String> {
    let config = ServerConfig::from_cli(cli)?;
    let shutdown = ShutdownSignal::new().map_err(|e| format!("shutdown signal init failed: {e}"))?;
    install_signal_handler(shutdown.clone(), &[libc::SIGINT, libc::SIGTERM])?;
    bind_and_run(config, shutdown, Duration::from_secs(30), Logger::stderr())
}

fn install_signal_handler(shutdown: ShutdownSignal, signals: &[libc::c_int]) -> Result<(), String> {
    let (read_fd, write_fd) =
        create_nonblocking_pipe().map_err(|e| format!("signal pipe failed: {e}"))?;
    SIGNAL_WAKE_FD.store(write_fd, Ordering::Release);
    for &sig in signals {
        set_sigaction(sig)?;
    }

    std::thread::spawn(move || {
        wait_pipe_readable(read_fd);
        shutdown.trigger();
    });
    Ok(())
}

fn set_sigaction(sig: libc::c_int) -> Result<(), String> {
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = handle_posix_signal as *const () as usize;
        sa.sa_flags = libc::SA_RESTART;
        libc::sigemptyset(&mut sa.sa_mask);
        if libc::sigaction(sig, &sa, std::ptr::null_mut()) != 0 {
            return Err(format!(
                "sigaction({sig}) failed: {}",
                std::io::Error::last_os_error()
            ));
        }
    }
    Ok(())
}

fn wait_pipe_readable(read_fd: RawFd) {
    let mut pfd = libc::pollfd {
        fd: read_fd,
        events: libc::POLLIN,
        revents: 0,
    };
    loop {
        let rc = unsafe { libc::poll(&mut pfd, 1, -1) };
        if rc > 0 {
            break;
        }
        if rc < 0 && std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dispatch_cli_and_signal_pipe() {
        assert_eq!(
            dispatch_cli(Ok(CliAction::PrintAndExit(String::new())), |_| Ok(())),
            ExitCode::SUCCESS
        );
        assert_eq!(
            dispatch_cli(Err("bad flag".to_string()), |_| Ok(())),
            ExitCode::from(2)
        );
        assert_eq!(
            dispatch_cli(Ok(CliAction::Run(Cli::default())), |_| Err("boom".to_string())),
            ExitCode::FAILURE
        );
        assert_eq!(
            dispatch_cli(Ok(CliAction::Run(Cli::default())), |_| Ok(())),
            ExitCode::SUCCESS
        );

        let bad_cli = Cli {
            addr: "bad-addr".to_string(),
            ..Cli::default()
        };
        assert!(run(bad_cli).is_err());

        let sig = ShutdownSignal::new().unwrap();
        install_signal_handler(sig.clone(), &[libc::SIGUSR1]).unwrap();
        handle_posix_signal(libc::SIGUSR1);
        assert!(sig.wait_timeout(Duration::from_secs(2)));
    }
}
