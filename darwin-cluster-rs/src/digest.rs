use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use crate::{invalid_data, invalid_input, Result};

pub(crate) fn sha256_bytes(bytes: &[u8]) -> Result<String> {
    run_sha256(|stdin| {
        stdin.write_all(bytes)?;
        Ok(())
    })
}

pub(crate) fn sha256_file(path: &Path) -> Result<String> {
    if !path.is_file() {
        return Err(invalid_input(format!(
            "SHA-256 input is not a regular file: {}",
            path.display()
        )));
    }
    run_sha256(|stdin| {
        let mut file = fs::File::open(path)?;
        io::copy(&mut file, stdin)?;
        Ok(())
    })
}

#[cfg(test)]
pub(crate) fn sha256_directory(directory: &Path) -> Result<String> {
    sha256_directory_filtered(directory, |_| true)
}

pub(crate) fn sha256_directory_filtered(
    directory: &Path,
    mut include: impl FnMut(&str) -> bool,
) -> Result<String> {
    if !directory.is_dir() {
        return Err(invalid_input(format!(
            "SHA-256 input is not a directory: {}",
            directory.display()
        )));
    }
    let mut files = fs::read_dir(directory)?
        .map(|entry| {
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| invalid_data("SHA-256 input contains a non-UTF-8 file name"))?;
            if !include(&name) {
                return Ok(None);
            }
            if !entry.file_type()?.is_file() {
                return Err(invalid_input(format!(
                    "SHA-256 input entry {name:?} is not a regular file"
                )));
            }
            Ok(Some((name, entry.path())))
        })
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    files.sort_by(|left, right| left.0.cmp(&right.0));
    if files.is_empty() {
        return Err(invalid_input(format!(
            "SHA-256 input directory is empty: {}",
            directory.display()
        )));
    }
    run_sha256(|stdin| {
        stdin.write_all(b"darwin-cluster-config-v1\0")?;
        for (name, path) in &files {
            write_field(stdin, name.as_bytes())?;
            let size = fs::metadata(path)?.len();
            stdin.write_all(&size.to_be_bytes())?;
            let mut file = fs::File::open(path)?;
            io::copy(&mut file, stdin)?;
        }
        Ok(())
    })
}

pub(crate) fn sha256_tree(directory: &Path) -> Result<String> {
    if !directory.is_dir() {
        return Err(invalid_input(format!(
            "SHA-256 tree input is not a directory: {}",
            directory.display()
        )));
    }
    let mut files = Vec::new();
    collect_tree_files(directory, directory, &mut files)?;
    files.sort_by(|left, right| left.0.cmp(&right.0));
    if files.is_empty() {
        return Err(invalid_input(format!(
            "SHA-256 tree input is empty: {}",
            directory.display()
        )));
    }
    run_sha256(|stdin| {
        stdin.write_all(b"darwin-cluster-tree-v1\0")?;
        for (relative, path) in &files {
            write_field(stdin, relative.as_bytes())?;
            let size = fs::metadata(path)?.len();
            stdin.write_all(&size.to_be_bytes())?;
            let mut file = fs::File::open(path)?;
            io::copy(&mut file, stdin)?;
        }
        Ok(())
    })
}

fn collect_tree_files(
    root: &Path,
    directory: &Path,
    files: &mut Vec<(String, PathBuf)>,
) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let path = entry.path();
        if file_type.is_symlink() {
            return Err(invalid_input(format!(
                "SHA-256 tree rejects symbolic link {}",
                path.display()
            )));
        }
        if file_type.is_dir() {
            collect_tree_files(root, &path, files)?;
        } else if file_type.is_file() {
            let relative = path.strip_prefix(root).map_err(|_| {
                invalid_data(format!("tree path {} escaped its root", path.display()))
            })?;
            let relative = relative.to_str().ok_or_else(|| {
                invalid_data(format!("tree path {} is not UTF-8", relative.display()))
            })?;
            files.push((relative.replace('\\', "/"), path));
        } else {
            return Err(invalid_input(format!(
                "SHA-256 tree entry is not a regular file or directory: {}",
                path.display()
            )));
        }
    }
    Ok(())
}

fn write_field(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    let length = u64::try_from(bytes.len())?;
    output.write_all(&length.to_be_bytes())?;
    output.write_all(bytes)?;
    Ok(())
}

fn run_sha256(write_input: impl FnOnce(&mut dyn Write) -> Result<()>) -> Result<String> {
    let mut child = Command::new("sha256sum")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| invalid_input(format!("execute sha256sum: {error}")))?;
    let write_result = match child.stdin.take() {
        Some(mut stdin) => write_input(&mut stdin),
        None => Err(invalid_data("sha256sum stdin pipe is unavailable")),
    };
    if let Err(error) = write_result {
        let _ = child.kill();
        let _ = child.wait();
        return Err(error);
    }
    let output = child.wait_with_output()?;
    if !output.status.success() {
        return Err(invalid_data(format!(
            "sha256sum failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let stdout = String::from_utf8(output.stdout)
        .map_err(|_| invalid_data("sha256sum returned non-UTF-8 output"))?;
    let digest = stdout
        .split_whitespace()
        .next()
        .ok_or_else(|| invalid_data("sha256sum returned an empty digest"))?;
    if digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(invalid_data(format!(
            "sha256sum returned invalid digest {digest:?}"
        )));
    }
    Ok(digest.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn test_dir(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "darwin-cluster-digest-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn hashes_the_standard_abc_vector() {
        assert_eq!(
            sha256_bytes(b"abc").unwrap(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn directory_digest_is_ordered_and_content_sensitive() {
        let first = test_dir("first");
        let second = test_dir("second");
        fs::create_dir(&first).unwrap();
        fs::create_dir(&second).unwrap();
        fs::write(first.join("b.bin"), b"two").unwrap();
        fs::write(first.join("a.bin"), b"one").unwrap();
        fs::write(second.join("a.bin"), b"one").unwrap();
        fs::write(second.join("b.bin"), b"two").unwrap();
        assert_eq!(
            sha256_directory(&first).unwrap(),
            sha256_directory(&second).unwrap()
        );
        fs::write(second.join("b.bin"), b"changed").unwrap();
        assert_ne!(
            sha256_directory(&first).unwrap(),
            sha256_directory(&second).unwrap()
        );
        fs::remove_dir_all(first).unwrap();
        fs::remove_dir_all(second).unwrap();
    }

    #[test]
    fn tree_digest_includes_relative_paths_and_nested_content() {
        let first = test_dir("tree-first");
        let second = test_dir("tree-second");
        fs::create_dir_all(first.join("nested")).unwrap();
        fs::create_dir_all(second.join("nested")).unwrap();
        fs::write(first.join("root.bin"), b"root").unwrap();
        fs::write(first.join("nested/item.bin"), b"item").unwrap();
        fs::write(second.join("nested/item.bin"), b"item").unwrap();
        fs::write(second.join("root.bin"), b"root").unwrap();
        assert_eq!(sha256_tree(&first).unwrap(), sha256_tree(&second).unwrap());

        fs::rename(
            second.join("nested/item.bin"),
            second.join("nested/renamed.bin"),
        )
        .unwrap();
        assert_ne!(sha256_tree(&first).unwrap(), sha256_tree(&second).unwrap());
        fs::remove_dir_all(first).unwrap();
        fs::remove_dir_all(second).unwrap();
    }
}
