//! SPSS system files. Ambers handles dictionary records, string encodings,
//! temporal conversion and projected Arrow construction.
use crate::{Options, Source, projection};
use ambers::{Compression, MissingSpec, SpssMetadata, Value, constants::*};
use anyhow::{Result, bail, ensure};
use arrow::{
    array::{
        AsArray,
        types::{Date32Type, DurationMicrosecondType, Float64Type, TimestampMicrosecondType},
    },
    compute::cast,
    datatypes::{DataType, Field, Schema, TimeUnit},
    record_batch::RecordBatch,
};
use flate2::write::ZlibEncoder;
use serde_json::{Value as Json, json};
use std::{
    cell::Cell,
    collections::{BTreeMap, HashMap, HashSet},
    fs::File,
    io::{self, BufWriter, Cursor, Read, Seek, SeekFrom, Write},
    path::Path,
    rc::Rc,
    sync::Arc,
};

// Ambers normally copies the entire bytecode section of compressed SAV
// files. Present an uncompressed view instead, expanding slots on demand
// directly into the scanner's batch buffer. ZSAV has its own block reader.
struct Cases<'a> {
    input: Cursor<&'a [u8]>,
    bytecode: bool,
    body: Rc<Cell<bool>>,
    bias: f64,
    codes: [u8; 8],
    next: usize,
    eof: bool,
}

impl Seek for Cases<'_> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.input.seek(pos)
    }
}

impl Read for Cases<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if !self.bytecode {
            return self.input.read(buf);
        }
        if !self.body.get() {
            let start = self.input.position() as usize;
            let n = self.input.read(buf)?;
            for pos in start.max(72)..(start + n).min(76) {
                buf[pos - start] = 0;
            }
            return Ok(n);
        }
        if self.eof {
            return Ok(0);
        }
        let mut count = 0;
        while count < buf.len() {
            if self.next == 8 {
                if self.input.position() == self.input.get_ref().len() as u64 {
                    break;
                }
                self.input.read_exact(&mut self.codes)?;
                self.next = 0;
            }
            let code = self.codes[self.next];
            self.next += 1;
            let slot = buf
                .get_mut(count..count + 8)
                .ok_or_else(|| io::Error::other("unaligned SAV read"))?;
            match code {
                COMPRESS_SKIP => continue,
                COMPRESS_END_OF_FILE => {
                    self.eof = true;
                    break;
                }
                COMPRESS_RAW_FOLLOWS => self.input.read_exact(slot)?,
                COMPRESS_EIGHT_SPACES => slot.fill(b' '),
                COMPRESS_SYSMIS => slot.copy_from_slice(&SYSMIS_BITS.to_le_bytes()),
                n => slot.copy_from_slice(&(n as f64 - self.bias).to_le_bytes()),
            }
            count += 8;
        }
        Ok(count)
    }
}

fn field(f: &Field, meta: &SpssMetadata) -> Result<Field> {
    let name = f.name();
    let mut attrs = HashMap::new();
    if let Some(label) = meta.label(name) {
        attrs.insert("label".into(), label.into());
    }
    if let Some(fmt) = meta.format(name) {
        attrs.insert("format".into(), fmt.into());
    }
    if let Some(labels) = meta.value_labels(name) {
        let pairs = labels
            .iter()
            .map(|(k, v)| {
                let key = match k {
                    Value::Numeric(n) => n.to_string(),
                    Value::String(s) => s.clone(),
                };
                (key, v)
            })
            .collect::<BTreeMap<_, _>>();
        attrs.insert("labels".into(), serde_json::to_string(&pairs)?);
    }
    if let Some(missing) = meta.variable_missing_values.get(name) {
        let specs = missing
            .iter()
            .map(|m| match m {
                MissingSpec::StringValue(s) => json!(s),
                MissingSpec::Value(n) => json!(n),
                MissingSpec::Range { lo, hi } => json!([lo, hi]),
            })
            .collect::<Vec<_>>();
        attrs.insert("spss.missing".into(), serde_json::to_string(&specs)?);
    }
    let ty = if *f.data_type() == DataType::Utf8View {
        let width = meta
            .format(name)
            .and_then(|s| s.strip_prefix('A')?.parse::<usize>().ok())
            .unwrap_or(meta.variable_storage_widths[name]);
        attrs.insert("width".into(), width.to_string());
        DataType::Utf8
    } else {
        f.data_type().clone()
    };
    Ok(Field::new(name, ty, true).with_metadata(attrs))
}

pub fn read<'a>(data: &'a [u8], opt: &Options) -> Result<Source<'a>> {
    ensure!(data.len() >= 176, "truncated SAV header");
    ensure!(data[64] != 0, "big-endian SAV is unsupported");
    let body = Rc::new(Cell::new(false));
    let cases = Cases {
        input: Cursor::new(data),
        bytecode: data[72..76] == 1i32.to_le_bytes(),
        body: body.clone(),
        bias: f64::from_le_bytes(data[84..92].try_into()?),
        codes: [0; 8],
        next: 8,
        eof: false,
    };
    let mut scanner = ambers::scan_sav_from_reader(cases, opt.batch_size)?;
    body.set(true);
    let names = &scanner.metadata().variable_names;
    projection(names, opt)?;
    if !opt.columns.is_empty() {
        scanner.select(&opt.columns.iter().map(String::as_str).collect::<Vec<_>>())?;
    }
    let meta = scanner.metadata();
    let rows = meta.number_rows.and_then(|n| n.try_into().ok());
    let fields = scanner
        .schema()
        .fields()
        .iter()
        .map(|f| field(f, meta))
        .collect::<Result<Vec<_>>>()?;
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        HashMap::from([("spss.file_label".into(), meta.file_label.clone())]),
    ));
    let batch_schema = schema.clone();
    let mut done = false;
    let batches = std::iter::from_fn(move || {
        if done {
            return None;
        }
        match scanner.next_batch() {
            Ok(Some(batch)) => Some((|| {
                let arrays = batch
                    .columns()
                    .iter()
                    .map(|a| {
                        if *a.data_type() == DataType::Utf8View {
                            cast(a, &DataType::Utf8)
                        } else {
                            Ok(a.clone())
                        }
                    })
                    .collect::<arrow::error::Result<Vec<_>>>()?;
                Ok(RecordBatch::try_new(batch_schema.clone(), arrays)?)
            })()),
            Err(e) => {
                done = true;
                Some(Err(e.into()))
            }
            Ok(None) => {
                done = true;
                if rows.is_some_and(|n| scanner.rows_read() != n) {
                    return Some(Err(anyhow::anyhow!("SAV case count differs from header")));
                }
                scanner
                    .metadata()
                    .warnings
                    .iter()
                    .find(|w| w.contains("out of") || w.contains("outside"))
                    .map(|w| Err(anyhow::anyhow!("{w}")))
            }
        }
    });
    Ok(Source {
        schema,
        batches: Box::new(batches),
        rows,
    })
}

fn missing_spec(v: Json) -> Result<MissingSpec> {
    Ok(match v {
        Json::String(s) => MissingSpec::StringValue(s),
        Json::Array(a) if a.len() == 2 => MissingSpec::Range {
            lo: serde_json::from_value(a[0].clone())?,
            hi: serde_json::from_value(a[1].clone())?,
        },
        other => MissingSpec::Value(serde_json::from_value(other)?),
    })
}

fn dictionary(schema: &Schema) -> Result<SpssMetadata> {
    let mut meta = SpssMetadata::from_arrow_schema(schema);
    if let Some(label) = schema.metadata().get("spss.file_label") {
        ensure!(label.len() <= 64, "SAV file label exceeds 64 bytes");
        meta.file_label.clone_from(label);
    }
    let mut used = HashSet::new();
    for f in schema.fields() {
        let name = f.name();
        let canonical = name.to_uppercase();
        ensure!(
            name.len() <= 64
                && name.starts_with(|c: char| c.is_alphabetic() || c == '@')
                && name
                    .chars()
                    .all(|c| !c.is_ascii() || c.is_ascii_alphanumeric() || "@._$#".contains(c))
                && !name.ends_with('.')
                && !matches!(
                    canonical.as_str(),
                    "ALL"
                        | "AND"
                        | "BY"
                        | "EQ"
                        | "GE"
                        | "GT"
                        | "LE"
                        | "LT"
                        | "NE"
                        | "NOT"
                        | "OR"
                        | "TO"
                        | "WITH"
                ),
            "invalid SAV variable name {name}"
        );
        ensure!(used.insert(canonical), "duplicate SAV variable name {name}");
        let attrs = f.metadata();
        let string = *f.data_type() == DataType::Utf8;
        let width = match f.data_type() {
            DataType::Utf8 => {
                let w = attrs
                    .get("width")
                    .map(|s| s.parse::<usize>())
                    .transpose()?
                    .unwrap_or(255)
                    .max(1);
                ensure!(w <= 32767, "{name} exceeds SAV string width");
                meta.variable_storage_widths.insert(name.clone(), w);
                meta.variable_formats.insert(name.clone(), format!("A{w}"));
                w
            }
            DataType::Float64
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond, None)
            | DataType::Duration(TimeUnit::Microsecond) => {
                if let Some(fmt) = attrs.get("format") {
                    let default = SpssFormat::from_string(&meta.variable_formats[name]).unwrap();
                    if let Some(parsed) = SpssFormat::from_string(fmt)
                        && !parsed.format_type.is_string()
                        && default.format_type.temporal_kind() == parsed.format_type.temporal_kind()
                    {
                        meta.variable_formats.insert(name.clone(), fmt.clone());
                    }
                }
                8
            }
            ty => bail!("unsupported SAV type {ty} for {name}"),
        };
        if let Some(label) = attrs.get("label") {
            ensure!(
                label.len() <= 256,
                "SAV variable label exceeds 256 bytes for {name}"
            );
            meta.variable_labels.insert(name.clone(), label.clone());
        }
        if let Some(labels) = attrs.get("labels") {
            let pairs = serde_json::from_str::<BTreeMap<String, String>>(labels)?;
            let dest = meta.variable_value_labels.entry(name.clone()).or_default();
            for (key, label) in pairs {
                ensure!(
                    width > 8 || label.len() <= 120,
                    "{name} has a value label exceeding 120 bytes"
                );
                let value = if string {
                    ensure!(
                        key.len() <= width,
                        "{name} has a label key wider than its field"
                    );
                    Value::String(key)
                } else {
                    Value::Numeric(key.parse()?)
                };
                ensure!(
                    dest.insert(value, label).is_none(),
                    "duplicate value label key for {name}"
                );
            }
        }
        if let Some(specs) = attrs.get("spss.missing") {
            let specs = serde_json::from_str::<Vec<Json>>(specs)?
                .into_iter()
                .map(missing_spec)
                .collect::<Result<_>>()?;
            meta.variable_missing_values.insert(name.clone(), specs);
        }
    }
    Ok(meta)
}

// SPSS bytecode is a sequence of eight control bytes followed by the
// literal slots referenced by those controls. Zlib boundaries do not
// reset the bytecode stream and need not coincide with case boundaries.
const BLOCK: usize = 0x3ff000;

struct Blocks {
    header: u64,
    raw_offset: u64,
    block: Vec<u8>,
    directory: Vec<u8>,
}

impl Blocks {
    fn new(out: &mut BufWriter<File>) -> Result<Self> {
        let header = out.stream_position()?;
        out.write_all(&[0; 24])?;
        Ok(Self {
            header,
            raw_offset: header,
            block: Vec::with_capacity(BLOCK + 72),
            directory: Vec::new(),
        })
    }

    fn flush(&mut self, out: &mut BufWriter<File>) -> Result<()> {
        let n = self.block.len().min(BLOCK);
        let start = out.stream_position()?;
        let mut encoder = ZlibEncoder::new(&mut *out, flate2::Compression::default());
        encoder.write_all(&self.block[..n])?;
        encoder.finish()?;
        let len = u32::try_from(out.stream_position()? - start)?;
        self.directory.extend(self.raw_offset.to_le_bytes());
        self.directory.extend(start.to_le_bytes());
        self.directory.extend((n as u32).to_le_bytes());
        self.directory.extend(len.to_le_bytes());
        self.raw_offset += n as u64;
        self.block.drain(..n);
        Ok(())
    }

    fn append(&mut self, out: &mut BufWriter<File>, raw: &[u8]) -> Result<()> {
        for group in raw.chunks(64) {
            let pos = self.block.len();
            self.block.resize(pos + 8, COMPRESS_SKIP);
            for (i, slot) in group.as_chunks::<8>().0.iter().enumerate() {
                let val = f64::from_le_bytes(*slot);
                let code = (val + DEFAULT_BIAS) as u8;
                self.block[pos + i] = if *slot == [b' '; 8] {
                    COMPRESS_EIGHT_SPACES
                } else if val.to_bits() == SYSMIS_BITS {
                    COMPRESS_SYSMIS
                } else if (1..=251).contains(&code)
                    && (code as f64 - DEFAULT_BIAS).to_bits() == val.to_bits()
                {
                    code
                } else {
                    self.block.extend_from_slice(slot);
                    COMPRESS_RAW_FOLLOWS
                };
            }
            if self.block.len() >= BLOCK {
                self.flush(out)?;
            }
        }
        Ok(())
    }

    fn finish(mut self, out: &mut BufWriter<File>) -> Result<()> {
        self.block
            .extend([COMPRESS_END_OF_FILE, 0, 0, 0, 0, 0, 0, 0]);
        self.flush(out)?;
        let trailer = out.stream_position()?;
        out.write_all(&(-(DEFAULT_BIAS as i64)).to_le_bytes())?;
        out.write_all(&[0; 8])?;
        out.write_all(&(BLOCK as i32).to_le_bytes())?;
        out.write_all(&i32::try_from(self.directory.len() / 24)?.to_le_bytes())?;
        out.write_all(&self.directory)?;
        let length = out.stream_position()? - trailer;
        out.seek(SeekFrom::Start(self.header))?;
        out.write_all(&self.header.to_le_bytes())?;
        out.write_all(&trailer.to_le_bytes())?;
        out.write_all(&length.to_le_bytes())?;
        Ok(())
    }
}

fn pack_numbers(
    raw: &mut [u8],
    stride: usize,
    offset: usize,
    name: &str,
    values: impl Iterator<Item = Option<f64>>,
) -> Result<()> {
    for (row, value) in raw.chunks_exact_mut(stride).zip(values) {
        let bits = if let Some(n) = value {
            ensure!(
                n.is_finite() && n.to_bits() != SYSMIS_BITS,
                "unrepresentable SAV number in {name}"
            );
            n.to_bits()
        } else {
            SYSMIS_BITS
        };
        row[offset..offset + 8].copy_from_slice(&bits.to_le_bytes());
    }
    Ok(())
}

fn pack_cases(
    raw: &mut [u8],
    stride: usize,
    batch: &RecordBatch,
    start: usize,
    meta: &SpssMetadata,
) -> Result<()> {
    let mut offset = 0;
    for (name, col) in meta.variable_names.iter().zip(batch.columns()) {
        match col.data_type() {
            DataType::Float64 => pack_numbers(
                raw,
                stride,
                offset,
                name,
                col.as_primitive::<Float64Type>().iter().skip(start),
            )?,
            DataType::Date32 => pack_numbers(
                raw,
                stride,
                offset,
                name,
                col.as_primitive::<Date32Type>()
                    .iter()
                    .skip(start)
                    .map(|v| {
                        v.map(|d| (i64::from(d) + SPSS_EPOCH_OFFSET_DAYS) as f64 * SECONDS_PER_DAY)
                    }),
            )?,
            DataType::Timestamp(TimeUnit::Microsecond, None) => pack_numbers(
                raw,
                stride,
                offset,
                name,
                col.as_primitive::<TimestampMicrosecondType>()
                    .iter()
                    .skip(start)
                    .map(|v| v.map(|us| us as f64 / MICROS_PER_SECOND + SPSS_EPOCH_OFFSET_SECONDS)),
            )?,
            DataType::Duration(TimeUnit::Microsecond) => pack_numbers(
                raw,
                stride,
                offset,
                name,
                col.as_primitive::<DurationMicrosecondType>()
                    .iter()
                    .skip(start)
                    .map(|v| v.map(|us| us as f64 / MICROS_PER_SECOND)),
            )?,
            DataType::Utf8 => {
                let width = meta.variable_storage_widths[name];
                // Very long strings have a 252-byte logical segment size.
                // Each nonfinal segment stores up to 255 bytes in 32 slots.
                let full = if width > 255 {
                    width.div_ceil(252) - 1
                } else {
                    0
                };
                let size = full * 256 + (width - full * 252).next_multiple_of(8);
                ensure!(offset + size <= stride, "inconsistent SAV string layout");
                for (row, value) in raw
                    .chunks_exact_mut(stride)
                    .zip(col.as_string::<i32>().iter().skip(start))
                {
                    let bytes = value.unwrap_or_default().as_bytes();
                    ensure!(bytes.len() <= width, "value exceeds SAV width for {name}");
                    let field = &mut row[offset..offset + size];
                    field.fill(b' ');
                    for (segment, part) in field.chunks_mut(256).zip(bytes.chunks(255)) {
                        segment[..part.len()].copy_from_slice(part);
                    }
                }
                offset += size;
                continue;
            }
            ty => bail!("unsupported SAV type {ty} for {name}"),
        }
        offset += 8;
    }
    ensure!(offset == stride, "inconsistent SAV case layout");
    Ok(())
}

pub fn write(path: &Path, source: Source<'_>, _opt: &Options) -> Result<()> {
    let meta = dictionary(&source.schema)?;
    let z = path
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("zsav"));
    let mut out = BufWriter::new(File::create(path)?);
    let mut buf = Cursor::new(Vec::new());
    ambers::write_sav_to_writer(
        &mut buf,
        &RecordBatch::new_empty(source.schema.clone()),
        &meta,
        Compression::None,
        None,
    )?;
    let header = buf.get_mut();

    let row_len = u32::from_le_bytes(header[68..72].try_into()?) as usize * 8;
    ensure!(row_len > 0, "cannot write SAV without columns");
    if z {
        header[..4].copy_from_slice(b"$FL3");
        header[72..76].copy_from_slice(&2i32.to_le_bytes());
    }
    out.write_all(header)?;
    let mut blocks = if z {
        Some(Blocks::new(&mut out)?)
    } else {
        None
    };
    let mut rows = 0usize;
    // Bound the temporary row-major view even for wide dictionaries.
    let chunk = ((8 << 20) / row_len).max(1);
    let mut raw = Vec::new();
    for batch in source.batches {
        let batch = batch?;
        ensure!(
            batch.schema().fields() == source.schema.fields(),
            "inconsistent SAV batch schema"
        );
        for i in (0..batch.num_rows()).step_by(chunk) {
            let n = chunk.min(batch.num_rows() - i);
            raw.resize(n * row_len, 0);
            pack_cases(&mut raw, row_len, &batch, i, &meta)?;
            if let Some(zlib) = blocks.as_mut() {
                zlib.append(&mut out, &raw)?;
            } else {
                out.write_all(&raw)?;
            }
        }
        rows += batch.num_rows();
    }
    if let Some(zlib) = blocks {
        zlib.finish(&mut out)?;
    }
    out.seek(SeekFrom::Start(80))?;
    out.write_all(&i32::try_from(rows).unwrap_or(-1).to_le_bytes())?;
    out.flush()?;
    Ok(())
}
