use anyhow::{Result, bail};

#[path = "wire_schemas.rs"]
mod wire_schemas;

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [command, slug, version] if command == "emit-server-json" => {
            let server = feno_plugin_sdk::server_json(slug, version)?;
            println!("{}", serde_json::to_string_pretty(&server)?);
            Ok(())
        }
        [command, directory] if command == "emit-wire-schemas" => {
            wire_schemas::write_to(std::path::Path::new(directory))
        }
        _ => bail!(
            "usage: feno-plugin-sdk emit-server-json <slug> <version> | emit-wire-schemas <directory>"
        ),
    }
}
