use anyhow::{Context, Result, bail};
use statio_core::{Options, convert};
fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let usage = "statio INPUT OUTPUT [--columns name,...] [--batch-size N] [--version 113..119] [--catalog FILE]";
    let input = args.next().context(usage)?;
    if input == "--help" || input == "-h" {
        println!("{usage}");
        return Ok(());
    }
    let output = args.next().context(usage)?;
    let mut opt = Options::default();
    while let Some(key) = args.next() {
        let value = args.next().context(usage)?;
        match key.as_str() {
            "--columns" => opt.columns = value.split(',').map(str::to_owned).collect(),
            "--batch-size" => opt.batch_size = value.parse()?,
            "--version" => opt.version = value.parse()?,
            "--catalog" => opt.catalog = Some(value.into()),
            _ => bail!("{usage}"),
        }
    }
    convert(input, output, &opt)
}
