//! Darwin reports writable pipe bytes with EVFILT_WRITE. Scoop is the sole
//! writer of the MCP stream, so the reader can only increase that space.
//! Keep inherited file status flags intact (even dup shares O_NONBLOCK).
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::os::unix::fs::FileTypeExt;
use std::os::unix::net::UnixStream;
use std::ptr;

pub(super) fn watch(output: BorrowedFd<'_>, stop: &UnixStream) -> Option<OwnedFd> {
    let file = File::from(output.try_clone_to_owned().ok()?);
    if !file.metadata().ok()?.file_type().is_fifo() {
        return None;
    }
    let fd = unsafe { libc::kqueue() };
    if fd < 0 {
        return None;
    }
    // SAFETY: kqueue returned a fresh descriptor owned by this thread.
    let queue = unsafe { OwnedFd::from_raw_fd(fd) };
    let event = |fd: i32, filter| libc::kevent64_s {
        ident: fd as u64,
        filter,
        flags: libc::EV_ADD,
        fflags: 0,
        data: 0,
        udata: 0,
        ext: [0; 2],
    };
    let changes = [
        event(output.as_raw_fd(), libc::EVFILT_WRITE),
        event(stop.as_raw_fd(), libc::EVFILT_READ),
    ];
    // Both descriptors outlive the queue. Fall back to poll on setup failure.
    let result =
        unsafe { libc::kevent64(fd, changes.as_ptr(), 2, ptr::null_mut(), 0, 0, ptr::null()) };
    (result == 0).then_some(queue)
}

pub(super) fn wait(queue: &OwnedFd) -> io::Result<usize> {
    let mut events: [libc::kevent64_s; 2] = unsafe { std::mem::zeroed() };
    loop {
        // Level-triggered events, enough slots to observe cancellation even
        // when stdout is also writable.
        let count = unsafe {
            libc::kevent64(
                queue.as_raw_fd(),
                ptr::null(),
                0,
                events.as_mut_ptr(),
                2,
                0,
                ptr::null(),
            )
        };
        if count < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        let ready = &events[..count as usize];
        if ready.iter().any(|event| event.filter == libc::EVFILT_READ) {
            return Ok(0);
        }
        if let Some(event) = ready.first() {
            if event.flags & (libc::EV_EOF | libc::EV_ERROR) != 0 {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            return Ok(event.data.max(1) as usize);
        }
    }
}
