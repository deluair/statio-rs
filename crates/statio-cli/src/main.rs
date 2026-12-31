use anyhow::{Context, Result, bail};
use statio_core::{Options, SasCompression, convert};
fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let usage = "statio INPUT OUTPUT [--columns name,...] [--batch-size N] [--version 113..119] [--catalog FILE] [--sas-compression none|rle|rdc]\nstatio ols INPUT Y X1,X2 [--cluster COLUMN] [--hac LAGS] [--bootstrap REPS] [--seed N]";
    let input = args.next().context(usage)?;
    if input == "--help" || input == "-h" {
        println!("{usage}");
        return Ok(());
    }
    if input == "ols" {
        let file = statio_core::Input::open(args.next().context(usage)?)?;
        let y = args.next().context(usage)?;
        let x: Vec<_> = args
            .next()
            .context(usage)?
            .split(',')
            .map(str::to_owned)
            .collect();
        let mut opt = statio_core::ols::Inference::default();
        while let Some(key) = args.next() {
            let v = args.next().context(usage)?;
            match key.as_str() {
                "--cluster" => opt.cluster = Some(v),
                "--hac" => opt.hac = Some(v.parse()?),
                "--bootstrap" => opt.bootstrap = v.parse()?,
                "--seed" => opt.seed = v.parse()?,
                _ => bail!("{usage}"),
            }
        }
        println!(
            "{}",
            serde_json::to_string_pretty(&statio_core::ols::fit(&file, &y, &x, &opt)?)?
        );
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
            "--sas-compression" => {
                opt.sas_compression = match value.as_str() {
                    "none" => SasCompression::None,
                    "rle" => SasCompression::Rle,
                    "rdc" => SasCompression::Rdc,
                    _ => bail!("expected none, rle or rdc"),
                }
            }
            "--catalog" => opt.catalog = Some(value.into()),
            _ => bail!("{usage}"),
        }
    }
    convert(input, output, &opt)
}
