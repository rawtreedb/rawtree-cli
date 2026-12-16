use std::fs;
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use axoupdater::{AxoUpdater, UpdateRequest, Version};
use serde::{Deserialize, Serialize};

use super::{managed_updater, CURRENT_VERSION};
use crate::config;

const DAY: u64 = 24 * 60 * 60;
const LATEST_RELEASE: &str = "https://api.github.com/repos/rawtreedb/rawtree-cli/releases/latest";

#[derive(Default, Deserialize, Serialize)]
struct Cache {
    checked_at: u64,
    latest_version: Option<String>,
}

impl Cache {
    fn due(&self, now: u64) -> bool {
        self.checked_at == 0 || self.checked_at > now || now - self.checked_at >= DAY
    }

    fn take_offer(&mut self, now: u64) -> Option<Version> {
        if self.due(now) {
            return None;
        }
        let version: Version = self.latest_version.as_ref()?.parse().ok()?;
        let current: Version = CURRENT_VERSION.parse().ok()?;
        if !version.pre.is_empty() || !version.build.is_empty() || version <= current {
            return None;
        }
        // The caller persists the cooldown only if we actually prompt.
        self.checked_at = now;
        self.latest_version = None;
        Some(version)
    }

    fn save(&self, path: &Path) -> Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(
            path.parent().context("missing update cache directory")?,
        )?;
        serde_json::to_writer(&mut file, self)?;
        file.persist(path)?;
        Ok(())
    }
}

fn disabled() -> bool {
    // A source build can replace the binary in ~/.cargo/bin without removing
    // its receipt. Only binaries built by the tagged release workflow opt in.
    const RELEASE_WORKFLOW: &str = concat!(
        "rawtreedb/rawtree-cli/.github/workflows/release.yml@refs/tags/v",
        env!("CARGO_PKG_VERSION")
    );
    option_env!("GITHUB_WORKFLOW_REF") != Some(RELEASE_WORKFLOW)
        || std::env::var_os("CI").is_some()
        || std::env::var_os("RAWTREE_NO_UPDATE_CHECK").is_some()
}

pub fn offer_update() {
    if !cfg!(unix)
        || disabled()
        || !io::stdin().is_terminal()
        || !io::stdout().is_terminal()
        || !io::stderr().is_terminal()
    {
        return;
    }
    // A failed check must never fail the command that just completed.
    let _ = check(false);
}

pub fn refresh_cache() -> Result<()> {
    if !disabled() {
        check(true)?;
    }
    Ok(())
}

fn check(background: bool) -> Result<()> {
    let updater = managed_updater()?;
    let path = config::path()?.with_file_name("update-check.json");
    fs::create_dir_all(path.parent().context("missing update cache directory")?)?;
    // Concurrent shells should neither wait on a network call nor offer the same release twice.
    let lock = fs::File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path.with_extension("lock"))?;
    lock.try_lock()?;
    let mut cache: Cache = fs::read(&path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();

    if background {
        if cache.due(now) {
            // Cache failed attempts too, so offline commands don't keep retrying.
            cache.checked_at = now;
            cache.latest_version = fetch_version().ok();
            cache.save(&path)?;
        }
    } else if cache.due(now) {
        drop(lock);
        // The helper outlives this command and never owns the terminal.
        Command::new(std::env::current_exe()?)
            .args(["update", "--refresh-cache"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
    } else if let Some(version) = cache.take_offer(now) {
        io::stdout().flush()?;
        if !cfg!(target_os = "macos") {
            // Linux commits partially typed lines when leaving canonical mode.
            // Show a notice without reading stdin or changing terminal settings.
            writeln!(
                io::stderr(),
                "\nUpdate available   rtree {CURRENT_VERSION} → {version}\nRun `rtree update` to install it."
            )?;
            cache.save(&path)?;
        } else if terminal_idle(&io::stdin())? {
            // Leave the cached offer untouched if the user has started typing.
            let accepted = confirm(&mut io::stdin().lock(), &mut io::stderr().lock(), &version)?;
            let _ = cache.save(&path);
            drop(lock);
            if accepted {
                install(updater, version)?;
            } else {
                writeln!(io::stderr(), "Skipped. Run `rtree update` anytime.")?;
            }
        }
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn terminal_idle(input: &impl std::os::fd::AsFd) -> Result<bool> {
    use nix::poll::{poll, PollFd, PollFlags, PollTimeout};
    use nix::sys::termios::{
        tcgetattr, tcsetattr, LocalFlags,
        SetArg::TCSANOW,
        SpecialCharacterIndices::{VMIN, VTIME},
    };
    use nix::unistd::{getpgrp, tcgetpgrp};

    // A background job must not try to change the foreground terminal.
    if tcgetpgrp(input).is_ok_and(|group| group != getpgrp()) {
        return Ok(false);
    }
    let mut fds = [PollFd::new(input.as_fd(), PollFlags::POLLIN)];
    if poll(&mut fds, PollTimeout::ZERO)? != 0 {
        return Ok(false);
    }

    // Canonical mode hides partially typed lines from poll. Probe without
    // reading or flushing any bytes, then restore the mode even on poll errors.
    let original = tcgetattr(input)?;
    let mut probe = original.clone();
    probe.local_flags.remove(LocalFlags::ICANON);
    probe.control_chars[VMIN as usize] = 1;
    probe.control_chars[VTIME as usize] = 0;
    tcsetattr(input, TCSANOW, &probe)?;
    let ready = poll(&mut fds, PollTimeout::ZERO);
    tcsetattr(input, TCSANOW, &original)?;
    Ok(ready? == 0)
}

#[cfg(not(target_os = "macos"))]
fn terminal_idle(_: &io::Stdin) -> Result<bool> {
    Ok(false)
}

fn install(mut updater: AxoUpdater, version: Version) -> Result<()> {
    updater.configure_version_specifier(UpdateRequest::SpecificTag(format!("v{version}")));
    updater.disable_installer_output();
    writeln!(io::stderr(), "Updating rtree…")?;
    match updater.run_sync() {
        Ok(Some(result)) => writeln!(
            io::stderr(),
            "Updated rtree from {CURRENT_VERSION} to {}.",
            result.new_version
        )?,
        Ok(None) | Err(_) => writeln!(
            io::stderr(),
            "Could not update rtree. Run `rtree update` to retry."
        )?,
    }
    Ok(())
}

fn confirm(
    input: &mut impl BufRead,
    output: &mut impl Write,
    version: &Version,
) -> io::Result<bool> {
    writeln!(
        output,
        "\nUpdate available   rtree {CURRENT_VERSION} → {version}"
    )?;
    write!(output, "Update now? [y/N] ")?;
    output.flush()?;
    let mut answer = String::new();
    input.read_line(&mut answer)?;
    let answer = answer.trim();
    Ok(answer.eq_ignore_ascii_case("y") || answer.eq_ignore_ascii_case("yes"))
}

fn fetch_version() -> Result<String> {
    #[derive(Deserialize)]
    struct Release {
        tag_name: String,
    }
    let release: Release = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(2))
        .user_agent(concat!("rawtree-cli/", env!("CARGO_PKG_VERSION")))
        .build()?
        .get(LATEST_RELEASE)
        .send()?
        .error_for_status()?
        .json()?;
    Ok(release
        .tag_name
        .strip_prefix('v')
        .context("expected a v-prefixed release tag")?
        .to_owned())
}

#[cfg(test)]
mod tests {
    use super::{confirm, Cache, CURRENT_VERSION, DAY};

    #[test]
    fn only_a_fresh_newer_stable_release_is_offered() {
        for version in [
            CURRENT_VERSION,
            "0.0.1",
            "99.0.0-rc.1",
            "99.0.0+build",
            "invalid",
        ] {
            let mut cache = Cache {
                checked_at: 10,
                latest_version: Some(version.into()),
            };
            assert!(cache.take_offer(11).is_none());
        }
        let mut stale = Cache {
            checked_at: 10,
            latest_version: Some("99.0.0".into()),
        };
        assert!(stale.take_offer(10 + DAY).is_none());
        assert!(stale.due(9));
    }

    #[test]
    fn consuming_an_offer_snoozes_checks_for_a_full_day() {
        let mut cache = Cache {
            checked_at: 1,
            latest_version: Some("99.0.0".into()),
        };
        assert_eq!(cache.take_offer(DAY).unwrap().to_string(), "99.0.0");
        assert!(cache.take_offer(DAY + 1).is_none());
        assert!(!cache.due(2 * DAY - 1));
        assert!(cache.due(2 * DAY));
    }

    #[test]
    fn only_explicit_confirmation_installs_the_shown_version() {
        let version = "99.0.0".parse().unwrap();
        for answer in ["y\n", " YES \n", "Yes\r\n"] {
            let mut out = Vec::new();
            assert!(confirm(&mut answer.as_bytes(), &mut out, &version).unwrap());
            let prompt = String::from_utf8(out).unwrap();
            assert!(prompt.contains(&format!("{CURRENT_VERSION} → 99.0.0")));
            assert!(prompt.ends_with("[y/N] "));
        }
        for answer in ["", "\n", "n\n", "no\n", "yesterday\n"] {
            assert!(!confirm(&mut answer.as_bytes(), &mut Vec::new(), &version).unwrap());
        }
    }
}
