use anyhow::Result;
use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use std::path::Path;
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SasCompression {
    #[default]
    None,
    Rle,
    Rdc,
}

pub struct Options {
    pub sas_compression: SasCompression,
    pub columns: Vec<String>,
    pub batch_size: usize,
    pub version: u8,
    pub catalog: Option<std::path::PathBuf>,
}
pub type Batches<'a> = Box<dyn Iterator<Item = Result<RecordBatch>> + 'a>;
pub struct Source<'a> {
    pub schema: SchemaRef,
    pub batches: Batches<'a>,
    pub rows: Option<usize>,
}
use anyhow::{Context, bail, ensure};
use arrow::{
    array::{Array, Int64Array, StringArray, UInt64Array},
    compute::cast,
    datatypes::{DataType, Schema},
    ipc::writer::FileWriter,
};
use bytes::Bytes;
use memmap2::Mmap;
use parquet::{
    arrow::{
        ArrowWriter, ProjectionMask,
        arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder},
    },
    basic::Compression,
    file::properties::WriterProperties,
};

use std::{
    collections::{HashMap, HashSet},
    fs::File,
    sync::Arc,
};
use tempfile::Builder;

pub mod ols;
mod sas;
mod sas_write;
mod spss;
mod stata;
pub use stata::dense_doubles;
mod text;

impl Default for Options {
    fn default() -> Self {
        Self {
            columns: vec![],
            sas_compression: SasCompression::None,
            batch_size: 65536,
            version: 118,
            catalog: None,
        }
    }
}
const TAG: u64 = 0x7ff8_5354_4154_0000;
pub fn tagged(code: u8) -> f64 {
    f64::from_bits(TAG | code.to_ascii_lowercase() as u64)
}
pub fn tag(value: f64) -> Option<u8> {
    let t = value.to_bits() as u8;
    (value.to_bits() & !255 == TAG && (t.is_ascii_lowercase() || t == b'_')).then_some(t)
}
fn projection(names: &[String], opt: &Options) -> Result<Vec<usize>> {
    let lookup: HashMap<_, _> = names.iter().enumerate().map(|(i, n)| (n, i)).collect();
    ensure!(
        lookup.len() == names.len(),
        "ambiguous duplicate column names"
    );
    if opt.columns.is_empty() {
        return Ok((0..names.len()).collect());
    }
    let mut seen = HashSet::new();
    let mut idx = Vec::new();
    for n in &opt.columns {
        ensure!(seen.insert(n), "duplicate column {n}");
        idx.push(
            *lookup
                .get(n)
                .with_context(|| format!("unknown column {n}"))?,
        );
    }
    idx.sort_unstable();
    Ok(idx)
}
fn indices(s: &Schema, opt: &Options) -> Result<Vec<usize>> {
    projection(
        &s.fields()
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>(),
        opt,
    )
}
fn parquet_source(data: Bytes, opt: &Options) -> Result<Source<'static>> {
    let meta = ArrowReaderMetadata::load(&data, Default::default())?;
    let sel = indices(meta.schema(), opt)?;
    let schema = Arc::new(meta.schema().project(&sel)?);
    let mask = ProjectionMask::roots(meta.parquet_schema(), sel);
    let n = meta.metadata().num_row_groups();
    let rows = Some(meta.metadata().file_metadata().num_rows().try_into()?);
    let size = opt.batch_size;
    // Decode at most four independent row groups concurrently, restoring file order.
    let threads = rayon::current_num_threads().min(4).min(n);
    let mut streams = Vec::new();
    for lane in 0..threads {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        streams.push(rx);
        let (data, meta, mask) = (data.clone(), meta.clone(), mask.clone());
        std::thread::Builder::new().spawn(move || {
            for i in (lane..n).step_by(threads) {
                let result = (|| -> Result<()> {
                    let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
                        data.clone(),
                        meta.clone(),
                    )
                    .with_projection(mask.clone())
                    .with_batch_size(size)
                    .with_row_groups(vec![i])
                    .build()?;
                    for batch in reader {
                        if tx.send(Ok(Some(batch?))).is_err() {
                            return Ok(());
                        }
                    }
                    Ok(())
                })();
                if tx.send(result.map(|_| None)).is_err() {
                    return;
                }
            }
        })?;
    }
    let mut group = 0;
    let batches = std::iter::from_fn(move || {
        while group < n {
            match streams[group % threads].recv() {
                Ok(Ok(Some(batch))) => return Some(Ok(batch)),
                Ok(Ok(None)) => group += 1,
                Ok(Err(e)) => {
                    group = n;
                    return Some(Err(e));
                }
                Err(_) => {
                    group = n;
                    return Some(Err(anyhow::anyhow!("Parquet worker stopped")));
                }
            }
        }
        None
    });
    Ok(Source {
        schema,
        rows,
        batches: Box::new(batches),
    })
}
fn ipc_source<'a>(data: &'a Bytes, opt: &Options) -> Result<Source<'a>> {
    use arrow::{
        buffer::Buffer,
        ipc::{
            Block,
            convert::fb_to_schema,
            reader::{FileDecoder, read_footer_length},
            root_as_footer,
        },
    };
    ensure!(
        data.starts_with(b"ARROW1") && data.len() >= 16,
        "invalid IPC file"
    );
    let end = data.len() - 10;
    let len = read_footer_length(data[end..].try_into()?)?;
    let footer =
        root_as_footer(&data[end.checked_sub(len).context("invalid IPC footer length")?..end])
            .map_err(|e| anyhow::anyhow!("invalid IPC footer: {e}"))?;
    let full = fb_to_schema(footer.schema().context("missing IPC schema")?);
    let sel = indices(&full, opt)?;
    let schema = Arc::new(full.project(&sel)?);
    let mut decoder = FileDecoder::new(Arc::new(full), footer.version()).with_projection(sel);
    let buffer = Buffer::from(data.clone());
    let slice = move |block: &Block| -> Result<Buffer> {
        let offset = usize::try_from(block.offset())?;
        let metadata = usize::try_from(block.metaDataLength())?;
        let size = usize::try_from(block.bodyLength())?
            .checked_add(metadata)
            .context("IPC size overflow")?;
        ensure!(
            metadata >= 4 && offset <= end && size <= end - offset,
            "truncated IPC block"
        );
        Ok(buffer.slice_with_length(offset, size))
    };
    for b in footer.dictionaries().iter().flatten() {
        decoder.read_dictionary(b, &slice(b)?)?;
    }
    let batches = footer
        .recordBatches()
        .context("missing IPC batch index")?
        .into_iter()
        .map(move |b| {
            decoder
                .read_record_batch(b, &slice(b)?)?
                .context("missing IPC batch")
        });
    Ok(Source {
        schema,
        rows: None,
        batches: Box::new(batches),
    })
}

/// A mapped dataset. Keep the input immutable while any derived batches exist.
pub struct Input {
    path: std::path::PathBuf,
    ext: String,
    data: Bytes,
}
impl Input {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_owned();
        let mut ext = extension(&path)?;
        if ext == "gz" {
            ext = extension(Path::new(path.file_stem().context("missing file stem")?))?;
            ensure!(
                matches!(ext.as_str(), "csv" | "json" | "jsonl" | "ndjson"),
                "gzip is supported for text inputs"
            );
            let mut decoded = tempfile::tempfile()?;
            std::io::copy(
                &mut flate2::read::MultiGzDecoder::new(File::open(&path)?),
                &mut decoded,
            )?;
            // A private unlinked file keeps decompression off the heap and supports repeat scans.
            let data = Bytes::from_owner(unsafe { Mmap::map(&decoded)? });
            return Ok(Self { path, ext, data });
        }
        let data = if ext == "sas7bdat" {
            Bytes::new()
        } else {
            // The read-only mapping is owned by Bytes and shared with IPC buffers.
            Bytes::from_owner(unsafe { Mmap::map(&File::open(&path)?)? })
        };
        Ok(Self { path, ext, data })
    }
    pub fn scan(&self, opt: &Options) -> Result<Source<'_>> {
        ensure!(opt.batch_size > 0, "batch size must be positive");
        let data = &self.data;
        match self.ext.as_str() {
            "csv" | "json" | "jsonl" | "ndjson" => text::read(data.clone(), self.ext == "csv", opt),
            "sas7bdat" => sas::read(&self.path, opt),
            "dta" => stata::read(data, opt),
            "sav" | "zsav" => spss::read(data, opt),
            "parquet" => parquet_source(data.clone(), opt),
            "ipc" | "arrow" | "feather" => ipc_source(data, opt),
            ext => bail!("unsupported input extension {ext}"),
        }
    }
}
/// Maximum encoded byte length in an Arrow UTF-8 offset buffer.
pub fn max_width(offsets: &[i32]) -> i32 {
    offsets
        .windows(2)
        .map(|w| w[1].wrapping_sub(w[0]))
        .max()
        .unwrap_or(0)
}
fn normalize<'a>(source: Source<'a>, mut widths: Vec<usize>, rows: usize) -> Result<Source<'a>> {
    let fields = source
        .schema
        .fields()
        .iter()
        .zip(&mut widths)
        .map(|(f, w)| {
            let mut field = f.as_ref().clone();
            match f.data_type() {
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => {
                    let mut m = field.metadata().clone();
                    let orig = m
                        .get("width")
                        .map(|s| s.parse::<usize>())
                        .transpose()?
                        .unwrap_or(1);
                    m.insert("width".into(), orig.max(*w).max(1).to_string());
                    field = field.with_data_type(DataType::Utf8).with_metadata(m);
                }
                dt if dt.is_integer() || dt.is_floating() || dt == &DataType::Boolean => {
                    field = field.with_data_type(DataType::Float64)
                }
                _ => {}
            }
            Ok(field)
        })
        .collect::<Result<Vec<_>>>()?;
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        source.schema.metadata().clone(),
    ));
    let out = schema.clone();
    let batches = source.batches.map(move |b| {
        let b = b?;
        let cols = b
            .columns()
            .iter()
            .zip(out.fields())
            .map(|(a, f)| {
                if a.data_type() == f.data_type() {
                    return Ok(a.clone());
                }
                if let Some(x) = a.as_any().downcast_ref::<Int64Array>() {
                    ensure!(
                        x.iter().flatten().all(|n| (n as f64) as i128 == n as i128),
                        "inexact i64 conversion"
                    );
                }
                if let Some(x) = a.as_any().downcast_ref::<UInt64Array>() {
                    ensure!(
                        x.iter().flatten().all(|n| (n as f64) as u128 == n as u128),
                        "inexact u64 conversion"
                    );
                }
                let c = cast(a, f.data_type())?;
                ensure!(c.null_count() == a.null_count(), "lossy Arrow cast");
                Ok(c)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RecordBatch::try_new(out.clone(), cols)?)
    });
    Ok(Source {
        schema,
        rows: Some(rows),
        batches: Box::new(batches),
    })
}
fn extension(p: &Path) -> Result<String> {
    Ok(p.extension()
        .and_then(|s| s.to_str())
        .context("expected file extension")?
        .to_ascii_lowercase())
}
/// Convert immutable input files. Do not modify or truncate the mapped input during a conversion.
pub fn convert(input: impl AsRef<Path>, output: impl AsRef<Path>, opt: &Options) -> Result<()> {
    let (input, output) = (input.as_ref(), output.as_ref());
    ensure!(opt.batch_size > 0, "batch size must be positive");
    let (from, to) = (extension(input)?, extension(output)?);
    ensure!(
        opt.sas_compression == SasCompression::None || to == "sas7bdat",
        "--sas-compression requires SAS output"
    );
    ensure!(!output.exists(), "output already exists");
    let dir = output.parent().unwrap_or(Path::new("."));
    let tmp = Builder::new().suffix(&format!(".{to}")).tempfile_in(dir)?;
    let dataset = Input::open(input)?;
    let load = || dataset.scan(opt);
    let mut src = load()?;
    let mut companion = None;
    match to.as_str() {
        "ipc" | "arrow" | "feather" => {
            let mut writer = FileWriter::try_new(tmp.as_file(), &src.schema)?;
            for b in src.batches {
                writer.write(&b?)?;
            }
            writer.finish()?;
        }
        "parquet" => {
            let props = WriterProperties::builder()
                .set_compression(Compression::ZSTD(Default::default()))
                .set_max_row_group_size(opt.batch_size)
                .build();
            let mut writer = ArrowWriter::try_new(tmp.as_file(), src.schema.clone(), Some(props))?;
            for b in src.batches {
                writer.write(&b?)?;
            }
            writer.close()?;
        }
        "dta" | "sas7bdat" | "sav" | "zsav" => {
            let mut widths = vec![0; src.schema.fields().len()];
            let mut rows = src.rows.unwrap_or_default();
            if src.rows.is_none()
                || matches!(from.as_str(), "ipc" | "arrow" | "feather" | "parquet")
                // Decoding a legacy encoding can increase byte widths.
                || (matches!(from.as_str(),"dta"|"sav"|"zsav"|"sas7bdat") &&
                    src.schema.fields().iter().any(|f| f.data_type()==&DataType::Utf8))
            {
                rows = 0;
                for b in src.batches {
                    let b = b?;
                    rows += b.num_rows();
                    for (a, w) in b.columns().iter().zip(&mut widths) {
                        if matches!(
                            a.data_type(),
                            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                        ) {
                            let a = cast(a, &DataType::Utf8)?;
                            *w = (*w).max(max_width(
                                a.as_any()
                                    .downcast_ref::<StringArray>()
                                    .unwrap()
                                    .value_offsets(),
                            ) as usize);
                        }
                    }
                }
                src = load()?;
            }
            let src = normalize(src, widths, rows)?;
            match to.as_str() {
                "dta" => stata::write(tmp.path(), src, opt)?,
                "sas7bdat" => {
                    if src
                        .schema
                        .fields()
                        .iter()
                        .any(|f| f.metadata().get("labels").is_some_and(|s| s != "{}"))
                    {
                        let dest = output.with_extension("sas7bcat");
                        ensure!(!dest.exists(), "catalog already exists");
                        companion = Some((Builder::new().tempfile_in(dir)?, dest));
                    }
                    sas_write::write(
                        tmp.path(),
                        src,
                        opt.sas_compression,
                        companion.as_ref().map(|(f, _)| f.path()),
                    )?;
                }
                _ => spss::write(tmp.path(), src, opt)?,
            }
        }
        _ => bail!("unsupported output extension {to}"),
    }
    if let Some((file, dest)) = companion {
        file.persist_noclobber(dest)?;
    }
    tmp.persist_noclobber(output)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::ipc::reader::FileReader;
    use arrow::{
        array::{BinaryArray, Float64Array},
        datatypes::Field,
    };

    #[test]
    fn statistical_missing_alphabets() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let input = dir.path().join("missing.arrow");
        let schema = Schema::new(vec![Field::new("code", DataType::Float64, true)]);
        let values: Vec<_> = (b'a'..=b'z')
            .map(|c| Some(tagged(c)))
            .chain([None])
            .collect();
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![Arc::new(Float64Array::from(values.clone()))],
        )?;
        let mut w = FileWriter::try_new(File::create(&input)?, &schema)?;
        w.write(&batch)?;
        w.finish()?;
        for version in 113..=120 {
            let ext = if version == 120 { "sas7bdat" } else { "dta" };
            let opt = Options {
                version,
                batch_size: 5,
                ..Default::default()
            };
            let legacy = dir.path().join(format!("case{version}.{ext}"));
            let pq = legacy.with_extension("parquet");
            let ipc = legacy.with_extension("ipc");
            convert(&input, &legacy, &opt)?;
            convert(&legacy, &pq, &opt)?;
            convert(&pq, &ipc, &opt)?;
            let mut actual = Vec::new();
            for batch in FileReader::try_new(File::open(ipc)?, None)? {
                actual.extend(
                    batch?
                        .column(0)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .iter()
                        .map(|x| x.map(f64::to_bits)),
                );
            }
            assert_eq!(
                actual,
                values
                    .iter()
                    .map(|x| x.map(f64::to_bits))
                    .collect::<Vec<_>>()
            );
        }
        Ok(())
    }

    #[test]
    fn binary_gso() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let input = dir.path().join("input.arrow");
        let schema = Schema::new(vec![Field::new("source", DataType::Binary, true)]);
        let blob = include_bytes!("stata.rs").as_slice();
        let col = BinaryArray::from(vec![blob]);
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(col)])?;
        let mut w = FileWriter::try_new(File::create(&input)?, &schema)?;
        w.write(&batch)?;
        w.finish()?;
        for version in 117..=119 {
            let opt = Options {
                version,
                ..Default::default()
            };
            let path = dir.path().join(format!("source{version}.dta"));
            convert(&input, &path, &opt)?;
            let bytes = std::fs::read(path)?;
            let back = stata::read(&bytes, &opt)?.batches.next().unwrap()?;
            assert_eq!(
                back.column(0)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap()
                    .value(0),
                blob
            );
        }
        Ok(())
    }
}
