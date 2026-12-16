#![cfg(unix)]

use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::fd::AsFd;
use std::process::Command;
use std::time::{Duration, Instant};

use nix::poll::{poll, PollFd, PollFlags};
use nix::pty::openpty;
use nix::sys::termios::{tcgetattr, LocalFlags, SpecialCharacterIndices::VERASE};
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
fn update_offer_respects_build_origin_and_preserves_editable_typeahead() {
    // CI runs this test twice, once for a source build placed over an existing
    // installation and once for a build carrying the release workflow marker.
    let release = option_env!("GITHUB_WORKFLOW_REF")
        == Some(concat!(
            "rawtreedb/rawtree-cli/.github/workflows/release.yml@refs/tags/v",
            env!("CARGO_PKG_VERSION")
        ));
    let home = tempfile::tempdir().unwrap();
    let root = home.path().canonicalize().unwrap();
    let bin = root.join("bin/rtree");
    fs::create_dir(bin.parent().unwrap()).unwrap();
    fs::write(&bin, "previous release").unwrap();
    let receipt = json!({
        "binaries": ["rtree"], "binary_aliases": {}, "cdylibs": [], "cstaticlibs": [],
        "install_layout": "cargo-home", "install_prefix": root, "modify_path": false,
        "provider": {"source":"cargo-dist","version":"0.30.4"},
        "source": {"app_name":"rawtree-cli","name":"rawtree-cli","owner":"rawtreedb","release_type":"github"},
        "version": env!("CARGO_PKG_VERSION")
    });
    fs::write(root.join("rawtree-cli-receipt.json"), receipt.to_string()).unwrap();
    fs::copy(env!("CARGO_BIN_EXE_rtree"), &bin).unwrap();
    let cache = root.join(".config/rtree/update-check.json");
    fs::create_dir_all(cache.parent().unwrap()).unwrap();
    let offer = json!({"checked_at": chrono::Utc::now().timestamp(), "latest_version":"99.0.0"})
        .to_string();
    let server = TcpListener::bind("127.0.0.1:0").unwrap();

    // Delay the docs response so we can queue keystrokes while the command runs.
    for queued in ["yes\n", "echo ab", ""] {
        fs::write(&cache, &offer).unwrap();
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

        let mac_prompt = cfg!(target_os = "macos") && release && queued.is_empty();
        if mac_prompt {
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
        let offered = release && (!cfg!(target_os = "macos") || queued.is_empty());
        assert_eq!(fs::read_to_string(&cache).unwrap() != offer, offered);
        if !mac_prompt {
            let mut output = String::new();
            while poll(
                &mut [PollFd::new(terminal.as_fd(), PollFlags::POLLIN)],
                0u16,
            )
            .unwrap()
                != 0
            {
                let mut buf = [0; 512];
                let n = terminal.read(&mut buf).unwrap();
                output.push_str(&String::from_utf8_lossy(&buf[..n]));
            }
            assert!(output.contains("DOCS"), "{output}");
            assert_eq!(output.contains("Run `rtree update`"), offered, "{output}");
            assert!(!output.contains("[y/N]"), "{output}");
            if offered {
                assert!(
                    output.contains("DOCS\r\nUpdate available")
                        || output.contains("DOCS\nUpdate available"),
                    "{output}"
                );
            }
        }
        if !queued.is_empty() {
            let expected = if queued.ends_with('\n') {
                queued
            } else {
                // A terminal mode roundtrip can make the unfinished line readable
                // and prevent Backspace from editing it even after ICANON is restored.
                let mut fds = [PollFd::new(slave.as_fd(), PollFlags::POLLIN)];
                assert_eq!(poll(&mut fds, 0u16).unwrap(), 0);
                terminal
                    .write_all(&[original.control_chars[VERASE as usize], b'c', b'\n'])
                    .unwrap();
                "echo ac\n"
            };
            wait_readable(&slave);
            let mut bytes = [0; 64];
            let n = slave.read(&mut bytes).unwrap();
            assert_eq!(&bytes[..n], expected.as_bytes());
        }
    }
}
