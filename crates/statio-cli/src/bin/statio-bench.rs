use anyhow::{Result, ensure};
use statio_core::{Input, Options, dense_doubles};
use std::{
    hint::black_box,
    io::{BufWriter, Write},
    time::Instant,
};

fn time<T>(mut f: impl FnMut() -> Result<T>) -> Result<T> {
    for _ in 0..3 {
        black_box(f()?);
    }
    let mut last = None;
    for _ in 0..9 {
        drop(last.take());
        let start = Instant::now();
        let result = black_box(f()?);
        println!("{}", start.elapsed().as_nanos());
        last = Some(result);
    }
    Ok(last.unwrap())
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    ensure!(args.len() == 3, "usage: statio-bench INPUT OUTPUT");
    let mut out = BufWriter::new(std::fs::File::create(&args[2])?);
    if !args[1].ends_with(".bin") {
        let batches = time(|| {
            Input::open(&args[1])?
                .scan(&Options::default())?
                .batches
                .collect::<Result<Vec<_>>>()
        })?;
        for i in 0..3 {
            for batch in &batches {
                let data = batch.column(i).to_data();
                ensure!(data.null_count() == 0);
                let start = data.offset() * 8;
                out.write_all(&data.buffers()[0].as_slice()[start..start + 8 * data.len()])?;
            }
        }
    } else {
        let data = std::fs::read(&args[1])?;
        let mut columns: [Vec<f64>; 3] = std::array::from_fn(|_| vec![0.; data.len() / 24]);
        time(|| {
            ensure!(dense_doubles(
                black_box(&data),
                black_box(columns.each_mut().map(Vec::as_mut_slice))
            ));
            black_box(&columns);
            Ok(())
        })?;
        for c in columns {
            for x in c {
                out.write_all(&x.to_le_bytes())?;
            }
        }
    }
    out.flush()?;
    Ok(())
}
