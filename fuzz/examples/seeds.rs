//! Writes the committed seed corpus of the fuzz targets from their fixed fixtures and encoders.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::fs;
use std::path::Path;

use aruna_fuzz::kpabe::fixture;

fn main() -> std::io::Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("seeds");
    let kpabe = fixture();
    let mut corpora = vec![
        ("kpabe_parameters", vec![kpabe.parameters.to_bytes()]),
        ("kpabe_ciphertext", kpabe.ciphertexts.clone()),
        ("kpabe_envelope", kpabe.envelopes.clone()),
        ("kpabe_user_key", kpabe.keys.clone()),
    ];
    #[cfg(feature = "nfs")]
    corpora.extend(aruna_fuzz::nfs::seeds());
    #[cfg(feature = "peer")]
    corpora.extend(aruna_fuzz::peer::seeds());
    #[cfg(feature = "s3")]
    corpora.extend(aruna_fuzz::s3::seeds());
    #[cfg(feature = "smb")]
    corpora.extend(aruna_fuzz::smb::seeds());
    for (target, encodings) in corpora {
        let folder = root.join(target);
        fs::create_dir_all(&folder)?;
        for (index, bytes) in encodings.iter().enumerate() {
            fs::write(folder.join(format!("valid_{index}.bin")), bytes)?;
        }
    }
    Ok(())
}
