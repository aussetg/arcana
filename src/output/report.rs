use std::io::{self, Write};

use anyhow::Result;
use serde::Serialize;

pub const REPORT_VERSION: u32 = 1;

pub fn print_json<T: Serialize>(value: &T) -> Result<()> {
    write_json(io::stdout().lock(), value)
}

pub fn eprint_json<T: Serialize>(value: &T) -> Result<()> {
    write_json(io::stderr().lock(), value)
}

fn write_json(mut writer: impl Write, value: &impl Serialize) -> Result<()> {
    serde_json::to_writer_pretty(&mut writer, value)?;
    writer.write_all(b"\n")?;
    Ok(())
}
