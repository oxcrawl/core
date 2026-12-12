//! Name of the compio network driver this process is using.
//!
//! Linux uses compio's io_uring driver when the kernel allows a ring, and
//! compio's polling driver otherwise. macOS is kqueue. Windows is IOCP.
//! `OXCRAWL_LOCAL_IO=polling` selects the polling label on Linux. The regional
//! worker does not call this.

pub fn label() -> &'static str {
    #[cfg(target_os = "linux")]
    {
        linux_label()
    }
    #[cfg(target_os = "macos")]
    {
        "kqueue"
    }
    #[cfg(target_os = "windows")]
    {
        "iocp"
    }
}

pub fn check_choice() -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        match std::env::var("OXCRAWL_LOCAL_IO") {
            Ok(value) if value == "polling" || value == "io_uring" => Ok(()),
            Err(std::env::VarError::NotPresent) => Ok(()),
            _ => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "OXCRAWL_LOCAL_IO must be io_uring or polling",
            )),
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn linux_label() -> &'static str {
    if std::env::var("OXCRAWL_LOCAL_IO").ok().as_deref() == Some("polling") {
        return "polling";
    }
    if ring_opens() { "io_uring" } else { "polling" }
}

#[cfg(target_os = "linux")]
fn ring_opens() -> bool {
    io_uring::IoUring::<io_uring::squeue::Entry, io_uring::cqueue::Entry>::builder()
        .setup_no_sqarray()
        .build(32)
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn this_process_reports_a_known_driver() {
        let name = label();
        assert!(matches!(name, "io_uring" | "polling" | "kqueue" | "iocp"));
    }
}
