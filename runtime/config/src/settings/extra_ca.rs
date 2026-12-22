//! Loads the extra CA certificates that outgoing connections trust beside the system list.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::{Path, PathBuf};

use aruna_core::extra_roots::ExtraRoots;
use rustls::RootCertStore;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

use super::SettingsEnv;
use super::env::{invalid_config_value, optional_nonempty_env};
use crate::SetupError;

/// Names one PEM file, or a folder of PEM files, with extra trusted CA certificates.
pub const EXTRA_CA_PATH: &str = "ARUNA_EXTRA_CA_PATH";

/// The certificates [`EXTRA_CA_PATH`] names, none when it is unset. In a folder every file must
/// hold one; folders and names that start with a dot, as in Kubernetes mounts, are left out.
pub fn extra_ca_env(env: &dyn SettingsEnv) -> Result<ExtraRoots, SetupError> {
    let Some(path) = optional_nonempty_env(env, EXTRA_CA_PATH)?.map(PathBuf::from) else {
        return Ok(ExtraRoots::default());
    };
    // Git hooks read the setting again from another working directory.
    if !path.is_absolute() {
        return Err(refused(&path, "must be an absolute path"));
    }
    let files = match path.is_dir() {
        true => folder_files(&path).map_err(|error| refused(&path, error))?,
        false => vec![path.clone()],
    };
    if files.is_empty() {
        return Err(refused(&path, "holds no PEM file"));
    }
    let mut certificates = Vec::new();
    for file in files {
        certificates.extend(read_certificates(&file)?);
    }
    Ok(ExtraRoots::new(certificates))
}

/// The files directly in `folder`, by name, with links followed.
fn folder_files(folder: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(folder)? {
        let entry = entry?;
        let hidden = entry.file_name().to_string_lossy().starts_with('.');
        if !hidden && !entry.path().is_dir() {
            files.push(entry.path());
        }
    }
    files.sort();
    Ok(files)
}

fn read_certificates(file: &Path) -> Result<Vec<Vec<u8>>, SetupError> {
    let pem = std::fs::read(file).map_err(|error| refused(file, error))?;
    let certificates = CertificateDer::pem_slice_iter(&pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| refused(file, error))?;
    if certificates.is_empty() {
        return Err(refused(file, "holds no PEM certificate"));
    }
    // The AWS SDK client panics on a certificate that is no trust anchor, so it stops here.
    let mut store = RootCertStore::empty();
    for certificate in &certificates {
        (store.add(certificate.clone()))
            .map_err(|error| refused(file, format!("holds an unusable certificate: {error}")))?;
    }
    Ok(certificates.iter().map(|der| der.to_vec()).collect())
}

fn refused(path: &Path, reason: impl std::fmt::Display) -> SetupError {
    let path = path.display().to_string();
    let reason = format!("{path:?}: {reason}");
    invalid_config_value(EXTRA_CA_PATH, path, reason)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rcgen::{CertificateParams, KeyPair};

    use super::*;

    fn load(path: &Path) -> Result<Vec<Vec<u8>>, String> {
        let path = path.to_str().expect("UTF-8 path").to_string();
        let env = BTreeMap::from([(EXTRA_CA_PATH.to_string(), path)]);
        extra_ca_env(&env)
            .map(|roots| roots.iter().map(<[u8]>::to_vec).collect())
            .map_err(|error| error.to_string())
    }

    /// A self-signed certificate as PEM text and DER bytes.
    fn certificate() -> (String, Vec<u8>) {
        let key = KeyPair::generate().expect("key");
        let params = CertificateParams::new(vec!["ca.test".to_string()]).expect("params");
        let certificate = params.self_signed(&key).expect("certificate");
        (certificate.pem(), certificate.der().to_vec())
    }

    fn assert_refused(loaded: Result<Vec<Vec<u8>>, String>, file: &Path, reason: &str) {
        let error = loaded.expect_err("the path is refused");
        // The message holds the path in its debug form, which escapes Windows separators.
        let named = format!("{:?}", file.display().to_string());
        assert!(
            error.contains(EXTRA_CA_PATH) && error.contains(&named) && error.contains(reason),
            "{error}"
        );
    }

    #[test]
    fn unset_adds_none() {
        assert_eq!(
            extra_ca_env(&BTreeMap::<String, String>::new())
                .unwrap()
                .iter()
                .count(),
            0
        );
        let empty = BTreeMap::from([(EXTRA_CA_PATH.to_string(), String::new())]);
        assert_eq!(extra_ca_env(&empty).unwrap().iter().count(), 0);
    }

    #[test]
    fn file_holds_several() {
        let dir = tempfile::tempdir().unwrap();
        let (first, second) = (certificate(), certificate());
        let file = dir.path().join("ca.pem");
        std::fs::write(&file, format!("# Own CAs\n{}{}", first.0, second.0)).unwrap();
        assert_eq!(load(&file).unwrap(), [first.1, second.1]);
    }

    #[test]
    fn folder_reads_files() {
        let dir = tempfile::tempdir().unwrap();
        let (first, second) = (certificate(), certificate());
        std::fs::write(dir.path().join("b.crt"), &second.0).unwrap();
        std::fs::write(dir.path().join("a.pem"), &first.0).unwrap();
        std::fs::write(dir.path().join(".hidden"), "no certificate").unwrap();
        std::fs::create_dir(dir.path().join("nested")).unwrap();
        assert_eq!(load(dir.path()).unwrap(), [first.1, second.1]);

        let other = dir.path().join("readme.txt");
        std::fs::write(&other, "no certificate").unwrap();
        assert_refused(load(dir.path()), &other, "holds no PEM certificate");
    }

    #[test]
    fn unusable_path_refused() {
        let dir = tempfile::tempdir().unwrap();
        assert_refused(load(dir.path()), dir.path(), "holds no PEM file");
        let missing = dir.path().join("missing.pem");
        assert_refused(load(&missing), &missing, "os error 2");
        assert_refused(load(Path::new("ca.pem")), Path::new("ca.pem"), "absolute");
        let broken = dir.path().join("broken.pem");
        let text = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        std::fs::write(&broken, text).unwrap();
        assert_refused(load(&broken), &broken, "unusable certificate");
    }
}
