use crate::{Options, Source, projection, tagged};
use anyhow::{Context, Result, anyhow, bail, ensure};
use arrow::{
    array::{ArrayRef, BinaryArray, Float64Array, StringArray},
    buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use sas7bdat::{
    BatchHint, ColumnMeta, Dataset, IoBackendPreference, LabelSet, LogicalType, MojibakePolicy,
    OpenOptions, OwnedColumnBuffer, Parallelism, StringDecodeOptions, TemporalDecodeOptions,
    Utf8ValidationMode, ValueKey,
    catalog::{normalize_format_name, parse_catalog},
    special_missing_tag,
};
use std::{
    collections::{BTreeMap, HashMap},
    io::Cursor,
    ops::ControlFlow,
    path::Path,
    sync::{Arc, mpsc},
    thread,
};

fn catalog_labels(path: &Path) -> Result<HashMap<String, LabelSet>> {
    let file = std::fs::File::open(path)?;
    // SAFETY: like the dataset, the input must remain immutable while mapped.
    // A private mapping keeps all normalization local to this read.
    let mut data = unsafe { memmap2::MmapOptions::new().map_copy(&file)? };
    // SAS catalog missing keys are big-endian 00 00 tag FF FF FF FF FF.
    // sas7bdat 0.10 expects the ordinal spelling. Older catalogs also use ASCII.
    for i in 2..data.len().saturating_sub(5) {
        let ordinal = match data[i] {
            b'A'..=b'Z' => data[i] - b'A' + 2,
            b'_' => 0,
            _ => continue,
        };
        if data[i - 2..i] == [0; 2] && data[i + 1..i + 6] == [0xff; 5] {
            data[i] = ordinal;
        }
    }
    let catalog = parse_catalog(&mut Cursor::new(&data[..]))?;
    Ok(catalog
        .label_sets
        .into_iter()
        .map(|s| (normalize_format_name(&s.name), s))
        .collect())
}

fn field(sets: &HashMap<String, LabelSet>, column: &ColumnMeta) -> Result<Field> {
    let mut meta = HashMap::from([("width".into(), column.physical_width.to_string())]);
    if let Some(label) = &column.label {
        meta.insert("label".into(), label.clone());
    }
    if let Some(format) = column.format_spec() {
        meta.insert("format".into(), format);
    }
    if let Some(name) = column.format.as_deref()
        && let Some(set) = sets.get(&normalize_format_name(name))
    {
        let mut labels = BTreeMap::new();
        for item in &set.labels {
            let key = match &item.key {
                ValueKey::Numeric(n) => n.to_string(),
                ValueKey::Integer(n) => n.to_string(),
                ValueKey::String(s) => s.clone(),
                ValueKey::Tagged('.') => ".".into(),
                ValueKey::Tagged(c) => format!(".{c}"),
            };
            ensure!(
                labels.insert(key, &item.label).is_none(),
                "duplicate SAS catalog key in {}",
                set.name
            );
        }
        meta.insert("labels".into(), serde_json::to_string(&labels)?);
        meta.insert("sas.value_labels".into(), serde_json::to_string(set)?);
    }
    let ty = match column.logical_type {
        LogicalType::String => DataType::Utf8,
        LogicalType::Bytes => DataType::Binary,
        _ => DataType::Float64,
    };
    Ok(Field::new(&column.name, ty, true).with_metadata(meta))
}

fn nulls(valid: Option<Vec<u64>>, rows: usize) -> Option<NullBuffer> {
    valid.map(|mut words| {
        for word in &mut words {
            *word = word.to_le();
        }
        NullBuffer::new(BooleanBuffer::new(Buffer::from_vec(words), 0, rows))
    })
}

fn array(column: OwnedColumnBuffer) -> Result<ArrayRef> {
    let text = matches!(column, OwnedColumnBuffer::Utf8 { .. });
    match column {
        OwnedColumnBuffer::F64 {
            mut values,
            mut valid,
        } => {
            // Only visit missing cells. A tagged missing needs a valid NaN payload
            // because Parquet may discard the contents of invalid Arrow slots.
            if let Some(words) = &mut valid {
                for (word, chunk) in words.iter_mut().zip(values.chunks_mut(64)) {
                    let mut missing = !*word & (u64::MAX >> (64 - chunk.len()));
                    while missing != 0 {
                        let bit = missing.trailing_zeros();
                        let slot = &mut chunk[bit as usize];
                        if let Some(tag) = special_missing_tag(slot.to_bits()) {
                            *slot = tagged(tag.to_ascii_lowercase() as u8);
                            *word |= 1 << bit;
                        }
                        missing &= missing - 1;
                    }
                }
            }
            let rows = values.len();
            Ok(Arc::new(Float64Array::new(
                values.into(),
                nulls(valid, rows),
            )))
        }
        OwnedColumnBuffer::Utf8 {
            offsets,
            mut data,
            valid,
        }
        | OwnedColumnBuffer::RawBytes {
            offsets,
            mut data,
            valid,
        } => {
            data.truncate(usize::try_from(offsets.last())?);
            offsets.validate_for_values_len(data.len())?;
            let rows = offsets.len() - 1;
            i32::try_from(offsets.last())
                .context("SAS text batch exceeds Arrow Utf8 limits, reduce batch size")?;
            let offsets: Vec<i32> = offsets.into_inner().into_iter().map(|x| x as i32).collect();
            let offsets = OffsetBuffer::new(offsets.into());
            let bytes = Buffer::from_vec(data);
            let mask = nulls(valid, rows);
            if text {
                Ok(Arc::new(StringArray::try_new(offsets, bytes, mask)?))
            } else {
                Ok(Arc::new(BinaryArray::try_new(offsets, bytes, mask)?))
            }
        }
        _ => bail!("unexpected typed column in raw numeric SAS scan"),
    }
}

pub fn read(path: &Path, opt: &Options) -> Result<Source<'static>> {
    let options = OpenOptions::builder()
        .io_backend(IoBackendPreference::Mmap)
        .build();
    let ds = Dataset::open_with(path, options)?;
    let sets = match &opt.catalog {
        Some(path) => {
            catalog_labels(path).with_context(|| format!("reading {}", path.display()))?
        }
        None => HashMap::new(),
    };
    let meta = ds.metadata();
    let rows = meta
        .row_count
        .checked_sub(meta.deleted_row_count)
        .context("invalid SAS deleted row count")?;
    let names: Vec<_> = ds.columns().iter().map(|c| c.name.clone()).collect();
    let selected = projection(&names, opt)?;
    let fields = selected
        .iter()
        .map(|&i| field(&sets, &ds.columns()[i]))
        .collect::<Result<Vec<_>>>()?;
    let schema = Arc::new(Schema::new(fields));
    let plan = if opt.columns.is_empty() {
        ds.projection().all()
    } else {
        selected
            .into_iter()
            .fold(ds.projection(), |p, i| p.column_idx(i))
    }
    .build()?;

    // Limit read-ahead to one batch and stop the scan if the consumer drops the iterator.
    let (tx, rx) = mpsc::sync_channel(1);
    let size = opt.batch_size;
    let worker = thread::Builder::new().spawn(move || -> Result<()> {
        let scan = ds
            .scan()
            .with_projection(&plan)
            .with_parallelism(Parallelism::Auto)
            .with_batch_hint(BatchHint::Rows(size))
            .with_string_options(
                StringDecodeOptions::builder()
                    .utf8_validation(Utf8ValidationMode::Strict)
                    .mojibake_fix(MojibakePolicy::Off)
                    .build(),
            )
            .with_temporal_options(
                TemporalDecodeOptions::builder()
                    .decode_dates(false)
                    .decode_datetimes(false)
                    .decode_times(false)
                    .build(),
            );
        let stats = scan.visit_owned_batches(|batch| {
            Ok(if tx.send(batch).is_ok() {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            })
        })?;
        ensure!(
            stats.rows_emitted == rows,
            "SAS header declares {rows} live rows but {} decoded",
            stats.rows_emitted
        );
        Ok(())
    })?;
    let batch_schema = schema.clone();
    let batches = rx.into_iter().map(move |batch| {
        let arrays = batch
            .columns
            .into_iter()
            .map(array)
            .collect::<Result<_>>()?;
        Ok(RecordBatch::try_new(batch_schema.clone(), arrays)?)
    });
    let status = std::iter::once_with(move || match worker.join() {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(Err(e)),
        Err(_) => Some(Err(anyhow!("SAS decoder panicked"))),
    })
    .flatten();
    Ok(Source {
        schema,
        batches: Box::new(batches.chain(status)),
        rows: Some(rows.try_into()?),
    })
}
