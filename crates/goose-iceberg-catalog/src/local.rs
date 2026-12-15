// Copyright 2026 GeeseLabs Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Adapted from GooseFlow (Copyright 2026 GooseFlow Developers, Apache-2.0).
use std::fs::File;
use std::fs::{self};
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use goose_iceberg_spec::location::duckdb_location;
use goose_iceberg_spec::location::local_path;

use super::Catalog;
use super::Conflict;
use super::DurabilityUncertain;
use super::ObjectIO;

pub struct LocalCatalog {
    root: PathBuf,
    uri: String,
    #[cfg(test)]
    fault: Option<(&'static str, &'static str)>,
}
impl LocalCatalog {
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        // Resolve existing prefixes before handling "..". A target may
        // not exist yet, including under a symlinked warehouse.
        let mut root = PathBuf::new();
        for part in std::path::absolute(path)?.components() {
            match part {
                std::path::Component::ParentDir => {
                    root.pop();
                }
                std::path::Component::CurDir => {}
                _ => {
                    root.push(part);
                    match root.symlink_metadata() {
                        Ok(_) => root = root.canonicalize()?,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e.into()),
                    }
                }
            }
        }
        let path = root.to_str().context("non-UTF8 table location")?;
        let uri = duckdb_location(path)?;
        Ok(Self {
            root,
            uri,
            #[cfg(test)]
            fault: None,
        })
    }
    fn metadata(&self) -> PathBuf {
        self.root.join("metadata")
    }
    // Object identity is lexical in the spec. Reject even in-table links,
    // including dangling ones, but allow a not-yet-staged suffix.
    fn object_path(location: &str) -> Result<PathBuf> {
        let path = PathBuf::from(local_path(location)?);
        let mut prefix = PathBuf::new();
        for part in path.components() {
            prefix.push(part);
            match prefix.symlink_metadata() {
                Ok(meta) => ensure!(!meta.is_symlink(), "symlink in object path {location}"),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(path)
    }
    fn hint(&self) -> Result<Option<u64>> {
        use std::io::Read;
        match File::open(self.metadata().join("version-hint.text")) {
            Ok(file) => {
                let mut s = String::new();
                file.take(65).read_to_string(&mut s)?;
                ensure!(s.len() <= 64, "oversized version hint");
                let v = s.trim().parse::<u64>()?;
                ensure!(v > 0, "invalid version");
                Ok(Some(v))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    // Only canonical numbered files are commits. NamedTempFile staging names
    // are invisible even if a process dies after syncing their contents.
    fn published_version(&self) -> Result<Option<u64>> {
        let hint = self.hint()?;
        let mut latest = None;
        for item in fs::read_dir(self.metadata())? {
            let item = item?;
            let name = item.file_name();
            let Some(digits) = name
                .to_str()
                .and_then(|n| n.strip_prefix('v'))
                .and_then(|n| n.strip_suffix(".metadata.json"))
                .filter(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            else {
                continue;
            };
            let version = digits.parse::<u64>()?;
            ensure!(
                version > 0 && digits == version.to_string() && item.file_type()?.is_file(),
                "invalid numbered metadata file"
            );
            latest = latest.max(Some(version));
        }
        ensure!(hint <= latest, "version hint ahead of published metadata");
        Ok(latest)
    }

    // Include existing ancestors so a retry also establishes any directory
    // left visible by a previous failed sync or a concurrent creator.
    fn ensure_dir(&self, dir: &Path) -> Result<()> {
        fs::create_dir_all(dir)?;
        for parent in dir.ancestors().skip(1) {
            self.checkpoint(dir, "parent-sync")?;
            File::open(parent)?.sync_all()?;
        }
        Ok(())
    }

    fn checkpoint(&self, _path: &Path, _stage: &str) -> Result<()> {
        #[cfg(test)]
        if let Some((file, stage)) = self.fault {
            ensure!(
                !_path.ends_with(file) || stage != _stage,
                "injected failure at {stage}"
            );
        }
        Ok(())
    }

    fn install(&self, path: &Path, bytes: &[u8], replace: bool) -> Result<()> {
        let dir = path.parent().context("missing parent")?;
        let mut temp = tempfile::NamedTempFile::new_in(dir)?;
        temp.write_all(bytes)?;
        self.checkpoint(path, "file-sync")?;
        temp.as_file().sync_all()?;
        self.checkpoint(path, "rename")?;
        if replace {
            temp.persist(path)?;
        } else {
            temp.persist_noclobber(path)?;
        }
        Ok(())
    }

    fn sync_directory(&self, path: &Path) -> Result<()> {
        let dir = path.parent().context("missing parent")?;
        self.checkpoint(path, "dir-sync")?;
        File::open(dir)?.sync_all()?;
        Ok(())
    }
}

impl Catalog for LocalCatalog {
    fn location(&self) -> &str {
        &self.uri
    }
    fn same_location(&self, other: &str) -> Result<bool> {
        let other = Self::new(local_path(other)?)?;
        if self.root == other.root {
            return Ok(true);
        }
        // Target names are ASCII. Probe only case-only collisions, in the
        // closest existing shared directory, without creating either table.
        if !self.uri.eq_ignore_ascii_case(&other.uri) {
            return Ok(false);
        }

        for dir in self.root.ancestors() {
            if other.root.starts_with(dir) && dir.try_exists()? {
                let probe = tempfile::Builder::new()
                    .prefix(".goose-iceberg-")
                    .tempfile_in(dir)?;
                let alias = probe.path().file_name().unwrap().to_ascii_uppercase();
                return Ok(dir.join(alias).try_exists()?);
            }
        }
        anyhow::bail!("no shared directory for local target locations")
    }
    fn load(&self) -> Result<Option<(String, Vec<u8>)>> {
        if !self.metadata().try_exists()? {
            return Ok(None);
        }
        let Some(v) = self.published_version()? else {
            return Ok(None);
        };
        // Fence a publication that may have failed before its directory sync.
        let path = self.metadata().join(format!("v{v}.metadata.json"));
        self.sync_directory(&path).context(DurabilityUncertain)?;
        Ok(Some((v.to_string(), fs::read(path)?)))
    }
    fn compare_and_swap(&self, expected: Option<&str>, metadata: &[u8]) -> Result<String> {
        let dir = self.metadata();
        self.ensure_dir(&dir)?;
        let lock = File::options()
            .create(true)
            .append(true)
            .open(dir.join(".commit.lock"))?;
        lock.lock()?;
        let prior = self.published_version()?;
        if prior.map(|v| v.to_string()).as_deref() != expected {
            return Err(Conflict.into());
        }
        let version = prior
            .unwrap_or(0)
            .checked_add(1)
            .context("version overflow")?
            .to_string();
        // Publishing the numbered name is the commit point, even when a
        // subsequent sync or hint update fails. Never retry that as a CAS miss.
        let path = dir.join(format!("v{version}.metadata.json"));
        self.install(&path, metadata, false)?;
        self.sync_directory(&path).context(DurabilityUncertain)?;
        let hint = dir.join("version-hint.text");
        self.install(&hint, version.as_bytes(), true)
            .and_then(|()| self.sync_directory(&hint))
            .context(DurabilityUncertain)?;
        Ok(version)
    }
}

impl ObjectIO for LocalCatalog {
    fn validate_object_path(&self, path: &str) -> Result<()> {
        if path.starts_with('/') || path.starts_with("file://") {
            Self::object_path(path)?;
        }
        Ok(())
    }
    fn get(&self, path: &str) -> Result<Vec<u8>> {
        fs::read(Self::object_path(path)?).with_context(|| format!("reading {path}"))
    }
    fn put(&self, path: &str, bytes: &[u8]) -> Result<()> {
        self.put_if_absent(path, bytes).map(|_| ())
    }
}

impl LocalCatalog {
    /// Atomically install a staged object. Return false for an identical retry.
    pub fn put_if_absent(&self, path: &str, bytes: &[u8]) -> Result<bool> {
        let path = Self::object_path(path)?;
        ensure!(
            path.starts_with(&self.root) && path != self.root,
            "object outside table"
        );
        let parent = path.parent().context("missing parent")?;
        if parent == self.metadata() {
            let name = path
                .file_name()
                .context("missing name")?
                .to_string_lossy()
                .to_ascii_lowercase();
            ensure!(
                !matches!(name.as_str(), "version-hint.text" | ".commit.lock")
                    && !name.ends_with(".metadata.json"),
                "catalog-owned path"
            );
        }
        self.ensure_dir(parent)?;
        let created = match self.install(&path, bytes, false) {
            Err(err)
                if err
                    .downcast_ref::<tempfile::PersistError>()
                    .is_some_and(|e| e.error.kind() == std::io::ErrorKind::AlreadyExists) =>
            {
                ensure!(fs::read(&path)? == bytes, "immutable object already exists");
                false
            }
            result => {
                result?;
                true
            }
        };
        self.sync_directory(&path)?;
        Ok(created)
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn individual_publication_barriers() -> Result<()> {
        for (file, stage) in [
            ("metadata", "parent-sync"),
            ("v1.metadata.json", "file-sync"),
            ("v1.metadata.json", "rename"),
            ("v1.metadata.json", "dir-sync"),
            ("version-hint.text", "file-sync"),
            ("version-hint.text", "rename"),
            ("version-hint.text", "dir-sync"),
        ] {
            let dir = tempfile::tempdir()?;
            let mut local = LocalCatalog::new(dir.path().join("new/warehouse/table"))?;
            local.fault = Some((file, stage));
            let err = local.compare_and_swap(None, b"first").unwrap_err();
            let visible = file == "version-hint.text" || stage == "dir-sync";
            assert_eq!(err.is::<DurabilityUncertain>(), visible);
            if visible {
                assert_eq!(
                    local.hint()?,
                    (file == "version-hint.text" && stage == "dir-sync").then_some(1)
                );
                local.fault = Some(("v1.metadata.json", "dir-sync"));
                assert!(local.load().unwrap_err().is::<DurabilityUncertain>());
                // A fresh reader cannot rely on publisher-local state.
                let mut reopened = LocalCatalog::new(&local.root)?;
                reopened.fault = local.fault;
                assert!(reopened.load().unwrap_err().is::<DurabilityUncertain>());
                reopened.fault = None;
                assert_eq!(reopened.load()?.unwrap(), ("1".into(), b"first".to_vec()));
            }
            local.fault = None;
            assert_eq!(
                local.load()?,
                visible.then(|| ("1".into(), b"first".to_vec()))
            );
            local.compare_and_swap(visible.then_some("1"), b"retry")?;
            assert_eq!(local.load()?.unwrap().1, b"retry");
        }
        let dir = tempfile::tempdir()?;
        let mut local = LocalCatalog::new(dir.path().join("new/warehouse/table"))?;
        let file = format!("{}/data/data.parquet", local.location());
        local.fault = Some(("data", "parent-sync"));
        assert!(local.put(&file, b"staged").is_err());
        assert!(local.get(&file).is_err());
        local.fault = None;
        local.put(&file, b"staged")?;
        assert_eq!(local.get(&file)?, b"staged");
        Ok(())
    }

    #[test]
    fn missing_and_stale_hints_cannot_replace_commits() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let local = LocalCatalog::new(dir.path())?;
        let metadata = local.metadata();
        fs::create_dir(&metadata)?;
        fs::write(metadata.join(".tmp123"), b"unpublished")?;
        assert!(local.load()?.is_none());
        local.compare_and_swap(None, b"first")?;
        local.compare_and_swap(Some("1"), b"second")?;
        let hint = metadata.join("version-hint.text");
        fs::remove_file(&hint)?;
        for stale in [false, true] {
            if stale {
                fs::write(&hint, b"1")?;
            }
            assert_eq!(local.load()?.unwrap(), ("2".into(), b"second".to_vec()));
            for expected in [None, Some("1")] {
                assert!(
                    local
                        .compare_and_swap(expected, b"wrong")
                        .unwrap_err()
                        .is::<Conflict>()
                );
            }
            assert_eq!(fs::read(metadata.join("v1.metadata.json"))?, b"first");
            assert_eq!(fs::read(metadata.join("v2.metadata.json"))?, b"second");
        }
        Ok(())
    }

    #[test]
    fn existing_next_version_is_already_published() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let local = LocalCatalog::new(dir.path())?;
        local.compare_and_swap(None, b"first")?;
        let path = local.metadata().join("v2.metadata.json");
        fs::write(&path, b"other")?;
        assert!(
            local
                .compare_and_swap(Some("1"), b"mine")
                .unwrap_err()
                .is::<Conflict>()
        );
        assert_eq!(fs::read(path)?, b"other");
        assert_eq!(local.compare_and_swap(Some("2"), b"third")?, "3");
        Ok(())
    }

    #[test]
    fn immutable_retry_and_physical_aliases() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut local = LocalCatalog::new(dir.path().join("data lake"))?;
        let file = format!("{}/data/item", local.location());
        local.fault = Some(("item", "dir-sync"));
        assert!(local.put(&file, b"original").is_err());
        assert_eq!(local.get(&file)?, b"original");
        assert!(local.put(&file, b"original").is_err());
        local.fault = None;
        local.put(&file, b"original")?;
        assert!(local.put(&file, b"different").is_err());
        for alias in ["/data/./item", "/data//item", "/data/%2e/item"] {
            let alias = format!("{}{alias}", local.location());
            assert_eq!(local.get(&alias)?, b"original");
            assert!(local.put(&alias, b"different").is_err());
        }
        let parent = format!("{}/data/../data/item", local.location());
        assert!(local.get(&parent).is_err());
        assert!(local.put(&parent, b"original").is_err());
        assert!(local.same_location(&local.uri.replace(' ', "%20"))?);
        assert_eq!(
            local.same_location(&local.uri.replace("lake", "Lake"))?,
            dir.path().join("data Lake").exists()
        );
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&local.root, dir.path().join("alias"))?;
            assert!(local.same_location(dir.path().join("alias").to_str().unwrap())?);
        }
        Ok(())
    }

    #[test]
    fn one_winner_for_concurrent_publication() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let local = LocalCatalog::new(dir.path())?;
        let barrier = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            let attempts = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        local.compare_and_swap(None, b"winner")
                    })
                })
                .collect::<Vec<_>>();
            let mut wins = 0;
            for attempt in attempts {
                match attempt.join().unwrap() {
                    Ok(v) => {
                        assert_eq!(v, "1");
                        wins += 1
                    }
                    Err(e) => assert!(e.is::<Conflict>()),
                }
            }
            assert_eq!(wins, 1);
        });
        assert_eq!(local.load()?.unwrap(), ("1".into(), b"winner".to_vec()));
        Ok(())
    }
}
