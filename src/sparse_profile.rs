//! Cone-mode Git sparse-checkout helpers for slimming linked worktree checkouts.

use crate::cold_park_contract::SparseCheckoutProfileSpec;
use crate::{
    is_plain_path, json_escape, json_str_array, normalize_slash, resolve_worktree_admin, run_git,
};
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SparseApplyReport {
    pub slot_path: String,
    pub cone: bool,
    pub directories: Vec<String>,
    pub enabled: bool,
}

impl SparseApplyReport {
    pub fn to_json(&self) -> String {
        format!(
            "{{\"ok\":true,\"slot_path\":\"{}\",\"cone\":{},\"directories\":{},\"enabled\":{}}}",
            json_escape(&self.slot_path),
            self.cone,
            json_str_array(&self.directories),
            self.enabled,
        )
    }
}

pub fn validate_sparse_profile(spec: &SparseCheckoutProfileSpec) -> Result<(), String> {
    spec.validate()
}

pub fn apply_sparse_profile(
    slot: &Path,
    spec: &SparseCheckoutProfileSpec,
) -> Result<SparseApplyReport, String> {
    validate_sparse_profile(spec)?;
    if !is_plain_path(slot, true) {
        return Err("slot_not_plain_directory".into());
    }
    let _admin = resolve_worktree_admin(slot)?;
    let init = run_git(slot, &["sparse-checkout", "init", "--cone"]);
    if init.code != 0 {
        return Err(format!(
            "sparse_checkout_init_failed: {}",
            init.stderr.trim()
        ));
    }
    let mut args = Vec::with_capacity(2 + spec.directories.len());
    args.push("sparse-checkout");
    args.push("set");
    for d in &spec.directories {
        args.push(d.as_str());
    }
    let set = run_git(slot, &args);
    if set.code != 0 {
        return Err(format!("sparse_checkout_set_failed: {}", set.stderr.trim()));
    }
    Ok(SparseApplyReport {
        slot_path: normalize_slash(slot),
        cone: spec.cone,
        directories: spec.directories.clone(),
        enabled: true,
    })
}

pub fn disable_sparse_profile(slot: &Path) -> Result<SparseApplyReport, String> {
    if !is_plain_path(slot, true) {
        return Err("slot_not_plain_directory".into());
    }
    let _admin = resolve_worktree_admin(slot)?;
    let out = run_git(slot, &["sparse-checkout", "disable"]);
    if out.code != 0 {
        return Err(format!(
            "sparse_checkout_disable_failed: {}",
            out.stderr.trim()
        ));
    }
    Ok(SparseApplyReport {
        slot_path: normalize_slash(slot),
        cone: false,
        directories: Vec::new(),
        enabled: false,
    })
}

pub fn read_sparse_profile(slot: &Path) -> Result<Vec<String>, String> {
    if !is_plain_path(slot, true) {
        return Err("slot_not_plain_directory".into());
    }
    let _admin = resolve_worktree_admin(slot)?;
    let out = run_git(slot, &["sparse-checkout", "list"]);
    if out.code != 0 {
        let err = out.stderr.trim().to_ascii_lowercase();
        if err.contains("not a sparse") || err.contains("no sparse-checkout") {
            return Ok(Vec::new());
        }
        return Err(format!(
            "sparse_checkout_list_failed: {}",
            out.stderr.trim()
        ));
    }
    Ok(out
        .stdout
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(ToOwned::to_owned)
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unix_now_nanos;
    use std::fs;

    #[test]
    fn rejects_non_cone_and_unsafe_directories() {
        let bad_cases = [
            SparseCheckoutProfileSpec {
                cone: false,
                directories: vec!["docs".into()],
            },
            SparseCheckoutProfileSpec {
                cone: true,
                directories: vec![],
            },
            SparseCheckoutProfileSpec {
                cone: true,
                directories: vec!["a/../b".into()],
            },
            SparseCheckoutProfileSpec {
                cone: true,
                directories: vec!["/root".into()],
            },
            SparseCheckoutProfileSpec {
                cone: true,
                directories: vec!["a\\b".into()],
            },
        ];
        for spec in &bad_cases {
            assert!(validate_sparse_profile(spec).is_err());
        }
    }

    #[test]
    fn applies_lists_and_disables_cone_sparse_checkout_on_linked_worktree() {
        let base = std::env::temp_dir().join(format!(
            "wtp-sparse-{}-{}",
            std::process::id(),
            unix_now_nanos()
        ));
        let repo = base.join("repo");
        let wt = base.join("wt");
        fs::create_dir_all(repo.join("crates/core")).unwrap();
        fs::create_dir_all(repo.join("assets/heavy")).unwrap();
        for args in [
            &["init", "-b", "main"][..],
            &["config", "user.email", "t@example.invalid"],
            &["config", "user.name", "T"],
        ] {
            assert_eq!(run_git(&repo, args).code, 0);
        }
        fs::write(repo.join("README.md"), "root\n").unwrap();
        fs::write(repo.join("crates/core/lib.rs"), "pub fn ok() {}\n").unwrap();
        fs::write(repo.join("assets/heavy/blob.txt"), "heavy\n").unwrap();
        for args in [&["add", "."][..], &["commit", "-m", "init"]] {
            assert_eq!(run_git(&repo, args).code, 0);
        }
        assert_eq!(
            run_git(
                &repo,
                &[
                    "worktree",
                    "add",
                    "-b",
                    "wt/s1",
                    &wt.to_string_lossy(),
                    "main"
                ]
            )
            .code,
            0
        );
        let spec = SparseCheckoutProfileSpec {
            cone: true,
            directories: vec!["crates/core".into()],
        };
        let applied = apply_sparse_profile(&wt, &spec).unwrap();
        assert!(applied.enabled && applied.to_json().contains("\"cone\":true"));
        assert!(wt.join("crates/core/lib.rs").is_file());
        assert!(!wt.join("assets/heavy/blob.txt").exists());
        assert_eq!(read_sparse_profile(&wt).unwrap(), vec!["crates/core"]);
        let disabled = disable_sparse_profile(&wt).unwrap();
        assert!(!disabled.enabled);
        assert!(wt.join("assets/heavy/blob.txt").is_file());
        let _ = fs::remove_dir_all(base);
    }
}
