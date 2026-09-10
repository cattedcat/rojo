use std::{
    env, io,
    path::{Path, PathBuf},
};

use fs_err as fs;
use fs_err::File;
use maplit::hashmap;
use memofs::VfsSnapshot;
use semver::Version;

fn snapshot_from_fs_path(path: &Path) -> io::Result<VfsSnapshot> {
    println!("cargo:rerun-if-changed={}", path.display());

    if path.is_dir() {
        let mut children = Vec::new();

        for entry in fs::read_dir(path)? {
            let entry = entry?;

            let file_name = entry.file_name().to_str().unwrap().to_owned();

            if file_name.starts_with(".git") {
                continue;
            }

            // We can skip any TestEZ test files since they aren't necessary for
            // the plugin to run.
            if file_name.ends_with(".spec.lua") || file_name.ends_with(".spec.luau") {
                continue;
            }

            // Ignore images in msgpack-luau because they aren't UTF-8 encoded.
            if file_name.ends_with(".png") {
                continue;
            }

            let child_snapshot = snapshot_from_fs_path(&entry.path())?;
            children.push((file_name, child_snapshot));
        }

        Ok(VfsSnapshot::dir(children))
    } else {
        let content = fs::read_to_string(path)?;

        Ok(VfsSnapshot::file(content))
    }
}

// Fingerprint effective source contents, including local dependencies and dirty
// files, rather than Git metadata. Paths and lengths frame each entry so the
// digest is deterministic and independent of checkout location or timestamps.
fn hash_source_path(root: &Path, path: &Path, hash: &mut blake3::Hasher) -> io::Result<()> {
    println!("cargo:rerun-if-changed={}", path.display());
    if path.is_dir() {
        let mut entries = fs::read_dir(path)?.collect::<Result<Vec<_>, _>>()?;
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name == ".git" || name == "target" {
                continue;
            }
            hash_source_path(root, &entry.path(), hash)?;
        }
    } else {
        let relative = path
            .strip_prefix(root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let contents = fs::read(path)?;
        hash.update(&(relative.len() as u64).to_le_bytes());
        hash.update(relative.as_bytes());
        hash.update(&(contents.len() as u64).to_le_bytes());
        hash.update(&contents);
    }
    Ok(())
}

fn managed_build_identity(root: &Path) -> io::Result<String> {
    let mut hash = blake3::Hasher::new();
    hash.update(b"rojo-agent-effective-source-v1\0");
    for path in [
        "Cargo.toml",
        "Cargo.lock",
        "build.rs",
        "plugin.project.json",
        "src",
        "crates",
        "plugin",
        "assets",
        "build",
    ] {
        hash_source_path(root, &root.join(path), &mut hash)?;
    }
    Ok(format!("rojo-agent-v1:{}", hash.finalize().to_hex()))
}

fn main() -> Result<(), anyhow::Error> {
    let out_dir = env::var_os("OUT_DIR").unwrap();

    let root_dir = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let plugin_dir = root_dir.join("plugin");
    let managed_build = managed_build_identity(&root_dir)?;
    println!("cargo:rustc-env=ROJO_AGENT_BUILD={managed_build}");
    let mut plugin_source = snapshot_from_fs_path(&plugin_dir.join("src"))?;
    let VfsSnapshot::Dir { children } = &mut plugin_source else {
        unreachable!()
    };
    children.insert(
        "ManagedBuild.lua".into(),
        VfsSnapshot::file(format!("return {managed_build:?}\n")),
    );
    let templates_dir = root_dir.join("assets").join("project-templates");

    let our_version = Version::parse(env::var_os("CARGO_PKG_VERSION").unwrap().to_str().unwrap())?;
    let plugin_version =
        Version::parse(fs::read_to_string(plugin_dir.join("Version.txt"))?.trim())?;

    assert_eq!(
        our_version, plugin_version,
        "plugin version does not match Cargo version"
    );

    let template_snapshot = snapshot_from_fs_path(&templates_dir)?;

    let plugin_snapshot = VfsSnapshot::dir(hashmap! {
        "default.project.json" => snapshot_from_fs_path(&root_dir.join("plugin.project.json"))?,
        "plugin" => VfsSnapshot::dir(hashmap! {
            "fmt" => snapshot_from_fs_path(&plugin_dir.join("fmt"))?,
            "http" => snapshot_from_fs_path(&plugin_dir.join("http"))?,
            "log" => snapshot_from_fs_path(&plugin_dir.join("log"))?,
            "rbx_dom_lua" => snapshot_from_fs_path(&plugin_dir.join("rbx_dom_lua"))?,
            "src" => plugin_source,
            "Packages" => snapshot_from_fs_path(&plugin_dir.join("Packages"))?,
            "Version.txt" => snapshot_from_fs_path(&plugin_dir.join("Version.txt"))?,
            "UploadDetails.json" => snapshot_from_fs_path(&plugin_dir.join("UploadDetails.json"))?,
        }),
    });

    let template_file = File::create(Path::new(&out_dir).join("templates.bincode"))?;
    let plugin_file = File::create(Path::new(&out_dir).join("plugin.bincode"))?;

    bincode::serialize_into(plugin_file, &plugin_snapshot)?;
    bincode::serialize_into(template_file, &template_snapshot)?;

    println!("cargo:rerun-if-changed=build/windows/rojo-manifest.rc");
    println!("cargo:rerun-if-changed=build/windows/rojo.manifest");
    embed_resource::compile("build/windows/rojo-manifest.rc");

    Ok(())
}
