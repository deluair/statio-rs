use crate::{Options, Source, projection, tag, tagged};
use anyhow::{Context, Result, bail, ensure};
use arrow::{
    array::{
        Array, ArrayRef, BinaryArray, BinaryBuilder, Float64Array, Float64Builder, StringArray,
        StringBuilder,
    },
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use dta::stata::{
    dta::{
        byte_order::ByteOrder, dta_reader::DtaReader, dta_writer::DtaWriter, header::Header,
        release::Release, schema::Schema as DtaSchema, variable::Variable,
        variable_type::VariableType as Kind,
    },
    missing_value::MissingValue,
};
use encoding_rs::{Encoding, WINDOWS_1252};
use rayon::prelude::*;
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    fs::File,
    io::{BufWriter, Cursor, Seek, SeekFrom, Write},
    path::Path,
    sync::Arc,
};

fn width(kind: Kind) -> usize {
    match kind {
        Kind::Byte => 1,
        Kind::Int => 2,
        Kind::Long | Kind::Float => 4,
        Kind::Double | Kind::LongString => 8,
        Kind::FixedString(n) => n.into(),
    }
}

fn ref_width(v: u8) -> usize {
    match v {
        117 => 4,
        118 => 2,
        _ => 3,
    }
}

// DTA 118 and 119 include 24, 40 and 48 bit integers in strL references.
fn uint(bytes: &[u8], le: bool) -> u64 {
    let mut buf = [0; 8];
    if le {
        buf[..bytes.len()].copy_from_slice(bytes);
        u64::from_le_bytes(buf)
    } else {
        buf[8 - bytes.len()..].copy_from_slice(bytes);
        u64::from_be_bytes(buf)
    }
}

type Index<'a> = HashMap<(u64, u64), (u8, &'a [u8])>;

fn index_gso(mut rest: &[u8], v: u8, le: bool) -> Result<Index<'_>> {
    let mut index = HashMap::new();
    let end = if v == 117 { 11 } else { 15 };
    while !rest.starts_with(b"</strls>") {
        let head = rest.get(..end + 5).context("short GSO header")?;
        ensure!(head.starts_with(b"GSO"), "invalid GSO marker");
        let key = (uint(&head[3..7], le), uint(&head[7..end], le));
        let kind = head[end];
        ensure!(matches!(kind, 0x81 | 0x82), "invalid GSO type");
        let len = usize::try_from(uint(&head[end + 1..], le))?;
        let (bytes, tail) = rest[end + 5..]
            .split_at_checked(len)
            .context("short GSO payload")?;
        let bytes = if kind == 0x82 {
            bytes.strip_suffix(&[0]).unwrap_or(bytes)
        } else {
            bytes
        };
        ensure!(
            index.insert(key, (kind, bytes)).is_none(),
            "duplicate GSO key"
        );
        rest = tail;
    }
    Ok(index)
}

fn decode_text<'a>(bytes: &'a [u8], encoding: &'static Encoding) -> Result<Cow<'a, str>> {
    encoding
        .decode_without_bom_handling_and_without_replacement(bytes)
        .context("invalid Stata string encoding")
}

fn numeric(raw: &[u8], k: Kind, le: bool) -> Result<Option<f64>> {
    let bits = uint(raw, le);
    let code = match k {
        Kind::Byte => {
            let x = bits as i8;
            if x < 101 {
                return Ok(Some(x.into()));
            }
            MissingValue::try_from(x as u8)?
        }
        Kind::Int => {
            let x = bits as i16;
            if x < 32741 {
                return Ok(Some(x.into()));
            }
            MissingValue::try_from(x as u16)?
        }
        Kind::Long => {
            let x = bits as i32;
            if x < 2147483621 {
                return Ok(Some(x.into()));
            }
            MissingValue::try_from(x as u32)?
        }
        Kind::Float => {
            let x = f32::from_bits(bits as u32);
            if x.abs() < f32::from_bits(0x7f00_0000) {
                return Ok(Some(x.into()));
            }
            MissingValue::try_from(x)?
        }
        Kind::Double => {
            let x = f64::from_bits(bits);
            if x.abs() < f64::from_bits(0x7fe0_0000_0000_0000) {
                return Ok(Some(x));
            }
            MissingValue::try_from(x)?
        }
        _ => unreachable!(),
    };
    Ok((code != MissingValue::System).then(|| tagged(b'a' - 1 + code.code())))
}

/// Transpose a little-endian, all-double DTA body into preallocated columns.
/// Returns false for a shape mismatch or any exceptional value. In that case
/// callers must discard the output and use the missing-aware decoder.
pub fn dense_doubles<const N: usize>(body: &[u8], out: [&mut [f64]; N]) -> bool {
    if N == 0 {
        return false;
    }
    let (cells, tail) = body.as_chunks::<8>();
    let (rows, extra) = cells.as_chunks::<N>();
    if !tail.is_empty() || !extra.is_empty() || out.iter().any(|c| c.len() != rows.len()) {
        return false;
    }
    let mut bad = 0u64;
    // Keep the destination lengths visible to LLVM so it can vectorize
    // deinterleaving loads even when the mapped body is unaligned.
    for (i, row) in rows.iter().enumerate() {
        for j in 0..N {
            let x = u64::from_le_bytes(row[j]);
            bad |= u64::from((x & i64::MAX as u64) >= 0x7fe0_0000_0000_0000);
            out[j][i] = f64::from_bits(x);
        }
    }
    bad == 0
}

fn dense_arrays<const N: usize>(body: &[u8]) -> Option<Vec<ArrayRef>> {
    let rows = body.len() / (8 * N);
    let mut columns: [Vec<f64>; N] = std::array::from_fn(|_| vec![0.; rows]);
    dense_doubles(body, columns.each_mut().map(Vec::as_mut_slice)).then(|| {
        columns
            .into_iter()
            .map(|v| Arc::new(Float64Array::from(v)) as ArrayRef)
            .collect()
    })
}

// Scan wider dense projections in short row tiles, so adjacent columns
// reuse hot cache lines without requiring an intermediate matrix.
fn tiled_doubles(
    body: &[u8],
    stride: usize,
    columns: &[(usize, Kind, &str)],
) -> Option<Vec<ArrayRef>> {
    let rows = body.len() / stride;
    let mut out: Vec<Vec<f64>> = (0..columns.len())
        .map(|_| Vec::with_capacity(rows))
        .collect();
    let tile_rows = ((32 * 1024) / stride).clamp(1, 256);
    for tile in body.chunks(stride * tile_rows) {
        for (dst, &(offset, _, _)) in out.iter_mut().zip(columns) {
            for row in tile.chunks_exact(stride) {
                let x = f64::from_le_bytes(row[offset..offset + 8].try_into().unwrap());
                if x.to_bits() & i64::MAX as u64 >= 0x7fe0_0000_0000_0000 {
                    return None;
                }
                dst.push(x);
            }
        }
    }
    Some(
        out.into_iter()
            .map(|v| Arc::new(Float64Array::from(v)) as ArrayRef)
            .collect(),
    )
}

fn label_key(value: i32) -> String {
    match value {
        2147483621 => ".".into(),
        2147483622..=i32::MAX => format!(".{}", char::from(b'a' + (value - 2147483622) as u8)),
        _ => value.to_string(),
    }
}

struct Layout<'a> {
    le: bool,
    encoding: &'static Encoding,
    variable_bytes: usize,
    stride: usize,
    index: Index<'a>,
}

impl Layout<'_> {
    fn gso(&self, raw: &[u8]) -> Result<(u8, &[u8])> {
        let (var, obs) = raw.split_at(self.variable_bytes);
        let key = (uint(var, self.le), uint(obs, self.le));
        if key == (0, 0) {
            return Ok((0x82, &[]));
        }
        self.index
            .get(&key)
            .copied()
            .context("dangling strL reference")
    }

    fn column(&self, data: &[u8], offset: usize, k: Kind, mode: &str) -> Result<ArrayRef> {
        let cells = data
            .chunks_exact(self.stride)
            .map(|r| &r[offset..offset + width(k)]);
        match k {
            Kind::LongString if mode != "text" => {
                let mut builder = BinaryBuilder::with_capacity(cells.len(), 0);
                for raw in cells {
                    let (kind, bytes) = self.gso(raw)?;
                    // A mixed strL column needs a per-cell discriminator.
                    if mode == "mixed" {
                        builder.write_all(&[kind])?;
                        if kind == 0x82 {
                            builder.append_value(decode_text(bytes, self.encoding)?.as_bytes());
                            continue;
                        }
                    }
                    builder.append_value(bytes);
                }
                Ok(Arc::new(builder.finish()))
            }
            Kind::LongString | Kind::FixedString(_) => {
                let mut builder = StringBuilder::with_capacity(cells.len(), 0);
                for raw in cells {
                    let bytes = if k == Kind::LongString {
                        self.gso(raw)?.1
                    } else {
                        raw.split(|&x| x == 0).next().unwrap()
                    };
                    builder.append_value(decode_text(bytes, self.encoding)?);
                }
                Ok(Arc::new(builder.finish()))
            }
            _ => {
                let mut builder = Float64Builder::with_capacity(cells.len());
                for raw in cells {
                    builder.append_option(numeric(raw, k, self.le)?);
                }
                Ok(Arc::new(builder.finish()))
            }
        }
    }
}

pub fn read<'a>(data: &'a [u8], opt: &Options) -> Result<Source<'a>> {
    let mut cursor = Cursor::new(data);
    let schema_reader = DtaReader::new().from_reader(&mut cursor).read_header()?;
    let h = schema_reader.header().clone();
    let v = h.release() as u8;
    ensure!((113..=119).contains(&v), "unsupported DTA release {v}");
    ensure!(
        h.variable_count() as usize <= data.len() / 32,
        "impossible variable count"
    );
    let le = h.byte_order() == ByteOrder::LittleEndian;
    let rows = usize::try_from(h.observation_count())?;
    let encoding = schema_reader.encoding();
    let mut ch = schema_reader.read_schema()?;
    ch.skip_to_end()?;
    let mut labels = ch.into_record_reader()?.seek_value_labels()?;
    let mut sets = HashMap::new();
    while let Some(s) = labels.read_value_label_set()? {
        let entries: BTreeMap<_, _> = s
            .entries()
            .iter()
            .map(|e| (label_key(e.value()), e.label()))
            .collect();
        ensure!(
            entries.len() == s.entries().len(),
            "duplicate Stata value label"
        );
        ensure!(
            sets.insert(s.name().to_owned(), serde_json::to_string(&entries)?)
                .is_none(),
            "duplicate Stata label set"
        );
    }
    let vars = labels.schema().variables().to_vec();
    labels.seek_records()?;
    let mut rest = data
        .get(usize::try_from(cursor.position())?..)
        .context("bad data offset")?;
    if v >= 117 {
        rest = rest
            .strip_prefix(b"<data>")
            .context("missing data section")?;
    }
    let names = vars.iter().map(|x| x.name().to_owned()).collect::<Vec<_>>();
    let selected = projection(&names, opt)?;
    let mut stride = 0usize;
    let offsets = vars
        .iter()
        .map(|x| {
            let pos = stride;
            stride += width(x.variable_type());
            pos
        })
        .collect::<Vec<_>>();
    ensure!(stride > 0, "empty DTA schema");
    let (records, tail) = rest
        .split_at_checked(rows.checked_mul(stride).context("data length overflow")?)
        .context("truncated DTA records")?;
    if v >= 117 {
        ensure!(
            tail.starts_with(b"</data><strls>"),
            "invalid Stata data section length"
        );
    }
    let index = if selected
        .iter()
        .any(|&i| vars[i].variable_type() == Kind::LongString)
    {
        index_gso(
            tail.strip_prefix(b"</data><strls>")
                .context("missing strL section")?,
            v,
            le,
        )?
    } else {
        HashMap::new()
    };
    let layout = Layout {
        le,
        encoding,
        variable_bytes: ref_width(v),
        stride,
        index,
    };
    let text = layout.index.values().any(|e| e.0 == 0x82);
    let binary = layout.index.values().any(|e| e.0 == 0x81);
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for i in selected {
        let var = &vars[i];
        let k = var.variable_type();
        let mut meta = HashMap::from([
            ("label".into(), var.label().to_owned()),
            ("format".into(), var.format().to_owned()),
        ]);
        if !var.value_label_name().is_empty() {
            meta.insert("stata.label_set".into(), var.value_label_name().to_owned());
            if let Some(set) = sets.get(var.value_label_name()) {
                meta.insert("labels".into(), set.clone());
            }
        }
        let mut mode = "";
        let ty = match k {
            Kind::FixedString(n) => {
                meta.insert("width".into(), n.to_string());
                DataType::Utf8
            }
            Kind::LongString => {
                mode = if text && binary {
                    let mut seen = 0;
                    for r in records.chunks_exact(stride) {
                        let raw = &r[offsets[i]..offsets[i] + 8];
                        if raw != [0; 8] {
                            seen |= layout.gso(raw)?.0 & 3;
                        }
                        if seen == 3 {
                            break;
                        }
                    }
                    match seen {
                        1 => "binary",
                        3 => "mixed",
                        _ => "text",
                    }
                } else if binary {
                    "binary"
                } else {
                    "text"
                };
                meta.insert("stata.strl".into(), mode.into());
                if mode == "text" {
                    DataType::Utf8
                } else {
                    DataType::Binary
                }
            }
            _ => DataType::Float64,
        };
        columns.push((offsets[i], k, mode));
        fields.push(Field::new(var.name(), ty, true).with_metadata(meta));
    }
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        HashMap::from([
            ("stata.version".into(), v.to_string()),
            ("stata.label".into(), h.dataset_label().to_string()),
        ]),
    ));
    let batch_schema = schema.clone();
    // Bound projected Arrow values, including repeated references to the
    // same GSO. CP1252 may expand to three bytes per Unicode scalar.
    let largest = layout
        .index
        .values()
        .map(|x| x.1.len())
        .max()
        .unwrap_or_default();
    let expansion = if v < 118 { 3 } else { 1 };
    let mut row_bytes = 0usize;
    for &(_, kind, _) in &columns {
        let bytes = match kind {
            Kind::FixedString(n) => usize::from(n) * expansion + 4,
            Kind::LongString => largest.saturating_mul(expansion).saturating_add(5),
            _ => 8,
        };
        ensure!(
            bytes <= i32::MAX as usize,
            "strL exceeds Arrow 32-bit offsets"
        );
        row_bytes = row_bytes.saturating_add(bytes);
    }
    let size = opt
        .batch_size
        .max(1)
        .min((64 * 1024 * 1024 / row_bytes.max(1)).max(1));
    let group = size.checked_mul(stride).context("batch size overflow")?;
    let window = group.saturating_mul(rayon::current_num_threads().min(4));
    let doubles = le && columns.iter().all(|c| c.1 == Kind::Double);
    let dense = doubles && stride == columns.len() * 8;
    let batches = records.chunks(window).flat_map(move |part| {
        part.par_chunks(group)
            .map(|slice| -> Result<RecordBatch> {
                if doubles
                    && let Some(arrays) = match (dense, columns.len()) {
                        (true, 1) => dense_arrays::<1>(slice),
                        (true, 2) => dense_arrays::<2>(slice),
                        (true, 3) => dense_arrays::<3>(slice),
                        (true, 4) => dense_arrays::<4>(slice),
                        _ => tiled_doubles(slice, stride, &columns),
                    }
                {
                    return Ok(RecordBatch::try_new(batch_schema.clone(), arrays)?);
                }
                let arrays = columns
                    .iter()
                    .map(|&(offset, k, mode)| layout.column(slice, offset, k, mode))
                    .collect::<Result<Vec<_>>>()?;
                Ok(RecordBatch::try_new(batch_schema.clone(), arrays)?)
            })
            .collect::<Vec<_>>()
    });
    Ok(Source {
        schema,
        batches: Box::new(batches),
        rows: Some(rows),
    })
}

fn encode(s: &str, v: u8) -> Result<Cow<'_, [u8]>> {
    ensure!(!s.as_bytes().contains(&0), "NUL in Stata text");
    if v >= 118 {
        return Ok(Cow::Borrowed(s.as_bytes()));
    }
    let (bytes, _, errors) = WINDOWS_1252.encode(s);
    ensure!(!errors, "text cannot be represented in Windows-1252");
    Ok(bytes)
}

type Sets = BTreeMap<String, BTreeMap<i32, String>>;

fn write_sets(out: &mut impl Write, sets: Sets, v: u8) -> Result<()> {
    for (name, entries) in sets {
        let mut text = Vec::new();
        let mut offsets = Vec::with_capacity(entries.len() * 4);
        for value in entries.values() {
            offsets.extend_from_slice(&i32::try_from(text.len())?.to_le_bytes());
            text.extend_from_slice(&encode(value, v)?);
            text.push(0);
        }
        let n = i32::try_from(entries.len())?;
        let len = i32::try_from(text.len())?;
        let size = i32::try_from(8 + 8 * entries.len() + text.len())?;
        let mut id = encode(&name, v)?.into_owned();
        let max = if v >= 118 { 128 } else { 32 };
        ensure!(id.len() <= max, "Stata label set name too long");
        id.resize(max + 4, 0);
        if v >= 117 {
            out.write_all(b"<lbl>")?;
        }
        out.write_all(&size.to_le_bytes())?;
        out.write_all(&id)?;
        out.write_all(&n.to_le_bytes())?;
        out.write_all(&len.to_le_bytes())?;
        out.write_all(&offsets)?;
        for code in entries.keys() {
            out.write_all(&code.to_le_bytes())?;
        }
        out.write_all(&text)?;
        if v >= 117 {
            out.write_all(b"</lbl>")?;
        }
    }
    Ok(())
}

fn definition(
    f: &Field,
    v: u8,
    sets: &mut Sets,
) -> Result<(Kind, dta::stata::dta::variable::VariableBuilder)> {
    let meta = f.metadata();
    let get = |k: &str| meta.get(k).map(String::as_str).unwrap_or("");
    let kind = match f.data_type() {
        DataType::Float64 => Kind::Double,
        DataType::Binary => Kind::LongString,
        DataType::Utf8 => {
            let n = meta
                .get("width")
                .map(|s| s.parse::<usize>())
                .transpose()?
                .unwrap_or(if v >= 117 { 2046 } else { 244 })
                .max(1);
            if n > 2045 || meta.contains_key("stata.strl") {
                Kind::LongString
            } else {
                ensure!(
                    v >= 117 || n <= 244,
                    "{} exceeds legacy Stata string width",
                    f.name()
                );
                Kind::FixedString(n as u16)
            }
        }
        other => bail!("unsupported Stata type {other}"),
    };
    ensure!(
        v >= 117 || kind != Kind::LongString,
        "strL requires DTA 117 or newer"
    );
    let name = f.name();
    ensure!(
        !name.is_empty()
            && name.chars().count() <= 32
            && name
                .chars()
                .enumerate()
                .all(|(i, c)| c == '_' || c.is_alphabetic() || (i > 0 && c.is_numeric())),
        "invalid Stata name {name}"
    );
    let label = get("label");
    ensure!(
        label.chars().count() <= 80 && !label.contains('\0'),
        "invalid Stata label for {name}"
    );
    let mut set = get("stata.label_set");
    if let Some(json) = meta.get("labels").filter(|s| s.as_str() != "{}") {
        ensure!(
            kind == Kind::Double,
            "Stata requires numeric value-label keys"
        );
        if set.is_empty() {
            set = name;
        }
        let entries = serde_json::from_str::<BTreeMap<String, String>>(json)?;
        let mut map = BTreeMap::new();
        for (key, value) in entries {
            let num = match key.as_bytes() {
                b"." => 2147483621.,
                [b'.', c] if c.is_ascii_alphabetic() => {
                    2147483622. + f64::from(c.to_ascii_lowercase() - b'a')
                }
                _ => key.parse::<f64>()?,
            };
            ensure!(
                num == num as i32 as f64 && map.insert(num as i32, value).is_none(),
                "invalid Stata value label key {key}"
            );
        }
        if let Some(old) = sets.get(set) {
            ensure!(old == &map, "conflicting Stata label set {set}");
        } else {
            sets.insert(set.to_string(), map);
        }
    }
    let format = get("format");
    let fmt = if format.starts_with('%') {
        format.to_string()
    } else {
        match kind {
            Kind::Double => "%10.0g".into(),
            Kind::FixedString(n) => format!("%{}s", n.min(244)),
            _ => "%9s".into(),
        }
    };
    Ok((
        kind,
        Variable::builder(kind, name)
            .format(fmt)
            .label(label)
            .value_label_name(set),
    ))
}

fn double(x: Option<f64>) -> Result<u64> {
    const SYSTEM: u64 = 0x7fe0_0000_0000_0000;
    let Some(x) = x else { return Ok(SYSTEM) };
    if let Some(t) = tag(x) {
        ensure!(t.is_ascii_alphabetic(), "invalid tagged missing in Stata");
        return Ok(SYSTEM + (u64::from(t.to_ascii_lowercase() - b'a' + 1) << 40));
    }
    ensure!(
        x.abs() < f64::from_bits(SYSTEM),
        "number outside Stata double range"
    );
    Ok(x.to_bits())
}

enum Column<'a> {
    Number(&'a Float64Array),
    Text(&'a StringArray),
    Blob(&'a BinaryArray, bool),
}

fn spool(
    out: &mut impl Write,
    v: u8,
    var: u32,
    obs: u64,
    kind: u8,
    bytes: &[u8],
    raw: &mut [u8],
) -> Result<()> {
    if bytes.is_empty() && kind == 0x82 {
        raw.fill(0);
        return Ok(());
    }
    let n = ref_width(v);
    ensure!(obs < (1u64 << (8 * (8 - n))), "strL row index overflow");
    raw[..n].copy_from_slice(&var.to_le_bytes()[..n]);
    raw[n..].copy_from_slice(&obs.to_le_bytes()[..8 - n]);
    out.write_all(b"GSO")?;
    out.write_all(&var.to_le_bytes())?;
    out.write_all(&obs.to_le_bytes()[..if v == 117 { 4 } else { 8 }])?;
    out.write_all(&[kind])?;
    let len = u32::try_from(bytes.len() + usize::from(kind == 0x82))?;
    out.write_all(&len.to_le_bytes())?;
    out.write_all(bytes)?;
    if kind == 0x82 {
        out.write_all(&[0])?;
    }
    Ok(())
}

fn after(bytes: &[u8], marker: &[u8]) -> Result<u64> {
    let i = bytes
        .windows(marker.len())
        .position(|s| s == marker)
        .context("invalid DTA header")?;
    Ok((i + marker.len()) as u64)
}

pub fn write(path: &Path, source: Source<'_>, opt: &Options) -> Result<()> {
    let v = opt.version;
    ensure!((113..=119).contains(&v), "invalid Stata release {v}");
    let release = Release::try_from(v).map_err(|_| anyhow::anyhow!("bad Stata release"))?;
    let xml = v >= 117;
    let fields = source.schema.fields();
    ensure!(
        fields.len() <= if v == 119 { 0xff_ffff } else { 32767 },
        "too many variables for DTA {v}"
    );
    let mut sets = Sets::new();
    let mut vars = Vec::new();
    let mut layout = Vec::new();
    let mut stride = 0;
    for field in fields {
        let (kind, var) = definition(field, v, &mut sets)?;
        vars.push(var);
        layout.push((kind, stride));
        stride += width(kind);
    }
    let schema = DtaSchema::builder().variables(vars).build()?;
    let label = source
        .schema
        .metadata()
        .get("stata.label")
        .map(String::as_str)
        .unwrap_or_default();
    let header = Header::builder(release, ByteOrder::LittleEndian)
        .dataset_label(label)
        .build();
    // The schema writer fills map slots 0..=9. Stream rows and the remaining
    // sections directly so strL payloads never accumulate in a heap table.
    let mut cursor = Cursor::new(Vec::new());
    DtaWriter::new()
        .from_writer(&mut cursor)
        .write_header(header)?
        .write_schema(schema)?
        .into_record_writer()?;
    let prefix = cursor.into_inner();
    let count_pos = if xml { after(&prefix, b"<N>")? } else { 6 };
    let mut out = BufWriter::with_capacity(1 << 20, File::create(path)?);
    out.write_all(&prefix)?;
    if xml {
        out.write_all(b"<data>")?;
    }
    let mut spool_file = if layout.iter().any(|x| x.0 == Kind::LongString) {
        Some(BufWriter::new(tempfile::tempfile()?))
    } else {
        None
    };
    ensure!(stride > 0, "empty DTA schema");
    let mut row = vec![0; stride];
    let mut count = 0u64;
    for batch in source.batches {
        let batch = batch?;
        ensure!(
            batch.num_columns() == fields.len(),
            "schema changed during Stata write"
        );
        let cols = batch
            .columns()
            .iter()
            .zip(fields)
            .map(|(a, f)| -> Result<Column<'_>> {
                ensure!(
                    a.data_type() == f.data_type(),
                    "Stata type changed for {}",
                    f.name()
                );
                let any = a.as_any();
                if let Some(x) = any.downcast_ref::<Float64Array>() {
                    return Ok(Column::Number(x));
                }
                if let Some(x) = any.downcast_ref::<StringArray>() {
                    return Ok(Column::Text(x));
                }
                if let Some(x) = any.downcast_ref::<BinaryArray>() {
                    return Ok(Column::Blob(
                        x,
                        f.metadata().get("stata.strl").is_some_and(|m| m == "mixed"),
                    ));
                }
                bail!("unsupported Stata column {}", f.name())
            })
            .collect::<Result<Vec<_>>>()?;
        for r in 0..batch.num_rows() {
            count += 1;
            for (i, (col, &(kind, start))) in cols.iter().zip(&layout).enumerate() {
                let raw = &mut row[start..start + width(kind)];
                match col {
                    Column::Number(a) => raw
                        .copy_from_slice(&double(a.is_valid(r).then(|| a.value(r)))?.to_le_bytes()),
                    Column::Text(a) => {
                        let bytes = encode(if a.is_null(r) { "" } else { a.value(r) }, v)?;
                        if kind == Kind::LongString {
                            spool(
                                spool_file.as_mut().unwrap(),
                                v,
                                (i + 1) as u32,
                                count,
                                0x82,
                                &bytes,
                                raw,
                            )?;
                        } else {
                            ensure!(
                                bytes.len() <= raw.len(),
                                "Stata string width exceeded for {}",
                                fields[i].name()
                            );
                            raw[..bytes.len()].copy_from_slice(&bytes);
                            raw[bytes.len()..].fill(0);
                        }
                    }
                    Column::Blob(a, mixed) => {
                        if a.is_null(r) {
                            raw.fill(0);
                            continue;
                        }
                        let bytes = a.value(r);
                        let (ty, payload) = if *mixed {
                            let (&ty, payload) = bytes.split_first().context("missing GSO type")?;
                            ensure!(matches!(ty, 0x81 | 0x82), "invalid GSO type");
                            (ty, payload)
                        } else {
                            (0x81, bytes)
                        };
                        let payload = if ty == 0x82 {
                            encode(std::str::from_utf8(payload)?, v)?
                        } else {
                            Cow::Borrowed(payload)
                        };
                        spool(
                            spool_file.as_mut().unwrap(),
                            v,
                            (i + 1) as u32,
                            count,
                            ty,
                            &payload,
                            raw,
                        )?;
                    }
                }
            }
            out.write_all(&row)?;
        }
    }
    if xml {
        out.write_all(b"</data>")?;
        let strls = out.stream_position()?;
        out.write_all(b"<strls>")?;
        if let Some(mut file) = spool_file {
            file.rewind()?;
            std::io::copy(file.get_mut(), &mut out)?;
        }
        out.write_all(b"</strls>")?;
        let labels = out.stream_position()?;
        out.write_all(b"<value_labels>")?;
        write_sets(&mut out, sets, v)?;
        out.write_all(b"</value_labels>")?;
        let close = out.stream_position()?;
        out.write_all(b"</stata_dta>")?;
        let eof = out.stream_position()?;
        out.seek(SeekFrom::Start(after(&prefix, b"</header><map>")? + 10 * 8))?;
        for offset in [strls, labels, close, eof] {
            out.write_all(&offset.to_le_bytes())?;
        }
    } else {
        write_sets(&mut out, sets, v)?;
    }
    out.seek(SeekFrom::Start(count_pos))?;
    if v >= 118 {
        out.write_all(&count.to_le_bytes())?;
    } else {
        out.write_all(&u32::try_from(count)?.to_le_bytes())?;
    }
    out.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dense_shapes_and_exceptions() {
        let mut first = [0.; 2];
        let mut second = [0.; 2];
        let mut data = vec![0xff];
        for x in [1.5f64, -0., 0., -2.] {
            data.extend(x.to_le_bytes());
        }
        assert!(dense_doubles(&data[1..], [&mut first, &mut second]));
        assert_eq!(first, [1.5, 0.]);
        assert_eq!(second[0].to_bits(), (-0f64).to_bits());
        assert!(!dense_doubles(&data, [&mut first, &mut second]));
        assert!(!dense_doubles(&data[1..], [&mut first]));
        for bits in [
            0x7fe0_0000_0000_0000,
            0x7fe0_0100_0000_0000,
            f64::NAN.to_bits(),
            f64::NEG_INFINITY.to_bits(),
        ] {
            data[25..].copy_from_slice(&bits.to_le_bytes());
            assert!(!dense_doubles(&data[1..], [&mut first, &mut second]));
        }
    }
    #[test]
    fn gso_integrity() -> Result<()> {
        let mut section = Vec::new();
        let mut raw = [0; 8];
        spool(&mut section, 119, 65537, 1 << 33, 0x81, b"abc", &mut raw)?;
        let start = section.clone();
        assert!(index_gso(&section[..section.len() - 1], 119, true).is_err());
        section.extend(b"</strls>");
        let layout = Layout {
            index: index_gso(&section, 119, true)?,
            encoding: encoding_rs::UTF_8,
            le: true,
            variable_bytes: 3,
            stride: 8,
        };
        assert_eq!(layout.gso(&raw)?.1, b"abc");
        raw[0] = 2;
        assert!(layout.gso(&raw).is_err());
        assert!(index_gso(&[start, section].concat(), 119, true).is_err());
        Ok(())
    }
}
