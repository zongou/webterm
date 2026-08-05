use std::env;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

fn main() -> std::io::Result<()> {
    let web_dir = PathBuf::from("web");
    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());
    let mut asset_paths = Vec::new();
    collect_files(&web_dir, &mut asset_paths)?;

    let mut out_file = fs::File::create(out_dir.join("embedded_assets.rs"))?;
    writeln!(out_file, "pub fn get_asset(path: &str) -> Option<&'static [u8]> {{")?;
    writeln!(out_file, "    match path {{")?;

    for path in asset_paths.iter() {
        let relative = path.strip_prefix(&web_dir).unwrap().to_string_lossy().replace('\\', "/");
        let normalized = if relative == "index.html" { "/".to_string() } else { relative.clone() };
        writeln!(out_file, "        \"{}\" => Some(include_bytes!(concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/web/{}\"))),", normalized, relative)?;
        writeln!(out_file, "        \"/{}\" => Some(include_bytes!(concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/web/{}\"))),", relative, relative)?;
    }

    writeln!(out_file, "        _ => None,")?;
    writeln!(out_file, "    }}")?;
    writeln!(out_file, "}}")?;

    for path in asset_paths.iter() {
        println!("cargo:rerun-if-changed={}", path.display());
    }

    Ok(())
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            collect_files(&path, out)?;
        } else {
            out.push(path);
        }
    }
    Ok(())
}
