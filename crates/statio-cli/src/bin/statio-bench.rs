use std::{hint::black_box, time::Instant};

fn main() -> anyhow::Result<()> {
    let data = std::fs::read(std::env::args().nth(1).expect("offset file"))?;
    anyhow::ensure!(data.len() % 4 == 0);
    let offsets: Vec<_> = data
        .as_chunks::<4>()
        .0
        .iter()
        .map(|v| i32::from_ne_bytes(*v))
        .collect();
    let run = || black_box(statio_core::max_width(black_box(&offsets)));
    let expected = run();
    for _ in 0..3 {
        assert_eq!(run(), expected);
    }
    for _ in 0..11 {
        let start = Instant::now();
        let checksum = run();
        let ns = start.elapsed().as_nanos();
        assert_eq!(checksum, expected);
        println!("{ns} {checksum}");
    }
    Ok(())
}
