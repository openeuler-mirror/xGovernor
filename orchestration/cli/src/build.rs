use clap::{CommandFactory, Parser, Subcommand};
use std::{fs::File, io::Write, path::PathBuf};

include!("arguments.rs");

fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=src/arguments.rs");
    println!("cargo:rerun-if-changed=distribution/bash-completion.bash");
    let out = PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    let mut file = File::create(out.join("xg-go.bash"))?;
    clap_complete::generate(
        clap_complete::Shell::Bash,
        &mut Arguments::command(),
        "xg-go",
        &mut file,
    );
    file.write_all(include_bytes!("../distribution/bash-completion.bash"))
}
