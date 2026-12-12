use std::os::unix::io::RawFd;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

struct ShutdownInner {
    state: Mutex<bool>,
    cvar: Condvar,
    read_fd: RawFd,
    write_fd: RawFd,
}

impl Drop for ShutdownInner {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.read_fd);
            libc::close(self.write_fd);
        }
    }
}

/// Process-wide or server-scoped shutdown signal backed by a Condvar and a non-blocking self-pipe.
#[derive(Clone)]
pub struct ShutdownSignal {
    inner: Arc<ShutdownInner>,
}

impl ShutdownSignal {
    pub fn new() -> std::io::Result<Self> {
        let (read_fd, write_fd) = create_nonblocking_pipe()?;
        Ok(Self {
            inner: Arc::new(ShutdownInner {
                state: Mutex::new(false),
                cvar: Condvar::new(),
                read_fd,
                write_fd,
            }),
        })
    }

    pub fn trigger(&self) {
        let mut fired = self.inner.state.lock().unwrap();
        if !*fired {
            *fired = true;
            self.inner.cvar.notify_all();
            let byte = [1u8; 1];
            unsafe {
                let _ = libc::write(self.inner.write_fd, byte.as_ptr().cast(), 1);
            }
        }
    }

    pub fn is_triggered(&self) -> bool {
        *self.inner.state.lock().unwrap()
    }

    pub fn wake_fd(&self) -> RawFd {
        self.inner.read_fd
    }

    pub fn wait_timeout(&self, timeout: Duration) -> bool {
        let guard = self.inner.state.lock().unwrap();
        let (guard, _) = self
            .inner
            .cvar
            .wait_timeout_while(guard, timeout, |fired| !*fired)
            .unwrap();
        *guard
    }
}

/// Reference-counted active-task tracker used to drain connection threads on shutdown.
#[derive(Clone, Default)]
pub struct WaitGroup {
    inner: Arc<(Mutex<usize>, Condvar)>,
}

pub struct WaitGuard {
    inner: Arc<(Mutex<usize>, Condvar)>,
}

impl Drop for WaitGuard {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.inner;
        let mut count = lock.lock().unwrap();
        *count = count.saturating_sub(1);
        if *count == 0 {
            cvar.notify_all();
        }
    }
}

impl WaitGroup {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn track(&self) -> WaitGuard {
        *self.inner.0.lock().unwrap() += 1;
        WaitGuard {
            inner: Arc::clone(&self.inner),
        }
    }

    pub fn count(&self) -> usize {
        *self.inner.0.lock().unwrap()
    }

    pub fn wait_timeout(&self, timeout: Duration) -> bool {
        let (lock, cvar) = &*self.inner;
        let guard = lock.lock().unwrap();
        let (guard, _) = cvar
            .wait_timeout_while(guard, timeout, |c| *c > 0)
            .unwrap();
        *guard == 0
    }
}

pub fn create_nonblocking_pipe() -> std::io::Result<(RawFd, RawFd)> {
    let mut fds = [0 as RawFd; 2];
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    for fd in fds {
        if let Err(e) = configure_pipe_fd(fd) {
            unsafe {
                libc::close(fds[0]);
                libc::close(fds[1]);
            }
            return Err(e);
        }
    }
    Ok((fds[0], fds[1]))
}

fn configure_pipe_fd(fd: RawFd) -> std::io::Result<()> {
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let fd_flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if fd_flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFD, fd_flags | libc::O_CLOEXEC) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Counting semaphore with cancellation predicate support.
pub struct Semaphore {
    inner: Arc<(Mutex<usize>, Condvar)>,
}

pub struct SemaphorePermit {
    sem: Arc<(Mutex<usize>, Condvar)>,
}

impl Drop for SemaphorePermit {
    fn drop(&mut self) {
        let mut count = self.sem.0.lock().unwrap();
        *count += 1;
        self.sem.1.notify_one();
    }
}

impl Semaphore {
    pub fn new(permits: usize) -> Self {
        Self {
            inner: Arc::new((Mutex::new(permits), Condvar::new())),
        }
    }

    pub fn notify_all(&self) {
        let _guard = self.inner.0.lock().unwrap();
        self.inner.1.notify_all();
    }

    pub fn acquire_unless(&self, cancelled: impl Fn() -> bool) -> Option<SemaphorePermit> {
        let mut count = self.inner.0.lock().unwrap();
        loop {
            if cancelled() {
                return None;
            }
            if *count > 0 {
                *count -= 1;
                return Some(SemaphorePermit {
                    sem: Arc::clone(&self.inner),
                });
            }
            count = self.inner.1.wait(count).unwrap();
        }
    }
}

#[derive(Debug)]
pub enum PollOutcome {
    Ready,
    Woken,
    PeerClosed,
    Timeout,
    Error(std::io::Error),
}

/// Polls `fd` for readability alongside a shutdown `wake_fd`.
pub fn poll_fd_or_wake(fd: RawFd, wake_fd: RawFd, timeout_ms: i32) -> PollOutcome {
    let mut fds = [
        libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: wake_fd,
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    loop {
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), 2, timeout_ms) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return PollOutcome::Error(err);
        }
        if rc == 0 {
            return PollOutcome::Timeout;
        }
        if fds[1].revents != 0 {
            return PollOutcome::Woken;
        }
        if (fds[0].revents & libc::POLLIN) != 0 {
            return PollOutcome::Ready;
        }
        if (fds[0].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
            return PollOutcome::PeerClosed;
        }
    }
}

/// Checks if a blocking TCP socket has been closed by the peer when `poll` reported `POLLIN`.
pub fn is_tcp_peer_closed(fd: RawFd) -> bool {
    let mut byte = [0u8; 1];
    let rc = unsafe {
        libc::recv(
            fd,
            byte.as_mut_ptr().cast(),
            1,
            libc::MSG_PEEK | libc::MSG_DONTWAIT,
        )
    };
    if rc == 0 {
        return true;
    }
    if rc < 0 {
        let err = std::io::Error::last_os_error();
        return err.kind() != std::io::ErrorKind::WouldBlock
            && err.kind() != std::io::ErrorKind::Interrupted;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn test_shutdown_signal_and_poll() {
        let sig = ShutdownSignal::new().unwrap();
        assert!(!sig.is_triggered());
        assert!(!sig.wait_timeout(Duration::from_millis(15)));

        let (r_fd, w_fd) = create_nonblocking_pipe().unwrap();
        assert!(matches!(
            poll_fd_or_wake(r_fd, sig.wake_fd(), 15),
            PollOutcome::Timeout
        ));

        let sig2 = sig.clone();
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            sig2.trigger();
        });
        assert!(sig.wait_timeout(Duration::from_secs(2)));
        assert!(sig.is_triggered());
        assert!(matches!(
            poll_fd_or_wake(r_fd, sig.wake_fd(), 100),
            PollOutcome::Woken
        ));
        handle.join().unwrap();

        unsafe {
            libc::write(w_fd, b"x".as_ptr().cast(), 1);
        }
        let sig_fresh = ShutdownSignal::new().unwrap();
        assert!(matches!(
            poll_fd_or_wake(r_fd, sig_fresh.wake_fd(), 100),
            PollOutcome::Ready
        ));
        unsafe {
            libc::close(r_fd);
            libc::close(w_fd);
        }
    }

    #[test]
    fn test_semaphore_acquire_and_cancel() {
        let sem = Arc::new(Semaphore::new(1));
        let p1 = sem.acquire_unless(|| false).unwrap();

        let cancelled = Arc::new(AtomicBool::new(false));
        let sem2 = Arc::clone(&sem);
        let c2 = Arc::clone(&cancelled);
        let t = std::thread::spawn(move || sem2.acquire_unless(|| c2.load(Ordering::Acquire)));

        std::thread::sleep(Duration::from_millis(20));
        cancelled.store(true, Ordering::Release);
        sem.notify_all();
        assert!(t.join().unwrap().is_none());

        drop(p1);
        assert!(sem.acquire_unless(|| false).is_some());
    }

    #[test]
    fn test_is_tcp_peer_closed_via_socketpair() {
        let mut fds = [0 as RawFd; 2];
        assert_eq!(
            unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, fds.as_mut_ptr()) },
            0
        );
        assert!(!is_tcp_peer_closed(fds[0]));
        unsafe {
            libc::write(fds[1], b"a".as_ptr().cast(), 1);
        }
        assert!(!is_tcp_peer_closed(fds[0]));
        let mut drain = [0u8; 1];
        unsafe {
            libc::read(fds[0], drain.as_mut_ptr().cast(), 1);
            libc::close(fds[1]);
        }
        assert!(is_tcp_peer_closed(fds[0]));
        unsafe {
            libc::close(fds[0]);
        }
    }

    #[test]
    fn test_wait_group_track_and_timeout() {
        let wg = WaitGroup::new();
        assert_eq!(wg.count(), 0);
        assert!(wg.wait_timeout(Duration::from_millis(10)));

        let g1 = wg.track();
        let g2 = wg.track();
        assert_eq!(wg.count(), 2);
        assert!(!wg.wait_timeout(Duration::from_millis(15)));

        let h1 = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(15));
            drop(g1);
        });
        let h2 = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(40));
            drop(g2);
        });
        let start = std::time::Instant::now();
        assert!(wg.wait_timeout(Duration::from_secs(2)));
        assert!(start.elapsed() < Duration::from_millis(500));
        assert_eq!(wg.count(), 0);
        h1.join().unwrap();
        h2.join().unwrap();
    }
}
