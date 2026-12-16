#![cfg(unix)]

use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::fd::AsFd;
use std::process::Command;
use std::time::{Duration, Instant};

use nix::poll::{poll, PollFd, PollFlags};
use nix::pty::openpty;
use nix::sys::termios::{tcgetattr, LocalFlags};
use serde_json::json;

fn wait_readable(fd: &impl AsFd) {
    let mut fds = [PollFd::new(fd.as_fd(), PollFlags::POLLIN)];
    assert_eq!(
        poll(&mut fds, 5000u16).unwrap(),
        1,
        "timed out waiting for terminal or request"
    );
}

#[test]
fn update_prompt_preserves_typeahead_and_follows_unterminated_output() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path().canonicalize().unwrap();
    let bin = root.join("bin/rtree");
    fs::create_dir(bin.parent().unwrap()).unwrap();
    fs::copy(env!("CARGO_BIN_EXE_rtree"), &bin).unwrap();
    let receipt = json!({
        "binaries": ["rtree"], "binary_aliases": {}, "cdylibs": [], "cstaticlibs": [],
        "install_layout": "cargo-home", "install_prefix": root, "modify_path": false,
        "provider": {"source":"cargo-dist","version":"0.30.4"},
        "source": {"app_name":"rawtree-cli","name":"rawtree-cli","owner":"rawtreedb","release_type":"github"},
        "version": env!("CARGO_PKG_VERSION")
    });
    fs::write(root.join("rawtree-cli-receipt.json"), receipt.to_string()).unwrap();
    let cache = root.join(".config/rtree/update-check.json");
    fs::create_dir_all(cache.parent().unwrap()).unwrap();
    let offer = json!({"checked_at": chrono::Utc::now().timestamp(), "latest_version":"99.0.0"})
        .to_string();
    fs::write(&cache, &offer).unwrap();
    let server = TcpListener::bind("127.0.0.1:0").unwrap();

    // Delay the docs response so we can queue keystrokes while the command runs.
    for queued in ["yes\n", "y", ""] {
        let pty = openpty(None, None).unwrap();
        let mut terminal = File::from(pty.master);
        let mut slave = File::from(pty.slave);
        let original = tcgetattr(&slave).unwrap();
        let mut child = Command::new(&bin)
            .args([
                "--api-url",
                &format!("http://{}", server.local_addr().unwrap()),
                "docs",
            ])
            .env_clear()
            .env("HOME", &root)
            .env("AXOUPDATER_CONFIG_PATH", &root)
            .env("RAWTREE_CLI_INSTALLER_GHE_BASE_URL", "http://127.0.0.1:1")
            .stdin(slave.try_clone().unwrap())
            .stdout(slave.try_clone().unwrap())
            .stderr(slave.try_clone().unwrap())
            .spawn()
            .unwrap();
        wait_readable(&server);
        let (mut stream, _) = server.accept().unwrap();
        for line in BufReader::new(&stream).lines() {
            if line.unwrap().is_empty() {
                break;
            }
        }
        terminal.write_all(queued.as_bytes()).unwrap();
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nDOCS")
            .unwrap();
        drop(stream);

        if queued.is_empty() {
            let mut output = String::new();
            while !output.contains("[y/N]") {
                wait_readable(&terminal);
                let mut buf = [0; 512];
                let n = terminal.read(&mut buf).unwrap();
                output.push_str(&String::from_utf8_lossy(&buf[..n]));
            }
            assert!(output.starts_with("DOCS"), "{output}");
            terminal.write_all(b"\n").unwrap();
        }
        let start = Instant::now();
        while child.try_wait().unwrap().is_none() {
            if start.elapsed() > Duration::from_secs(5) {
                let _ = child.kill();
                let _ = child.wait();
                panic!("unexpected wait for input with {queued:?} queued");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(child.wait().unwrap().success());
        let restored = tcgetattr(&slave).unwrap();
        assert_eq!(
            restored.local_flags & LocalFlags::ICANON,
            original.local_flags & LocalFlags::ICANON
        );
        assert_eq!(restored.control_chars, original.control_chars);
        if !queued.is_empty() {
            assert_eq!(fs::read_to_string(&cache).unwrap(), offer);
            if !queued.ends_with('\n') {
                terminal.write_all(b"\n").unwrap();
            }
            wait_readable(&slave);
            let mut bytes = vec![0; queued.len()];
            slave.read_exact(&mut bytes).unwrap();
            assert_eq!(bytes, queued.as_bytes());
        }
    }
}
