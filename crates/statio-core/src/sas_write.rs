//! Native writer ABI from vendor/readstat/readstat.h. Opaque handles belong to Writer.
use super::*;
use arrow::array::{Array, Float64Array, StringArray};
use std::{
    ffi::{CStr, CString, c_char, c_long, c_void},
    io::{BufWriter, Write},
};
type Handle = *mut c_void;
type Text = *const c_char;
unsafe extern "C" {
    fn readstat_writer_set_compression(w: Handle, compression: i32) -> i32;
    fn readstat_writer_init() -> Handle;
    fn readstat_writer_free(w: Handle);
    fn readstat_error_message(code: i32) -> Text;
    fn readstat_set_data_writer(
        w: Handle,
        cb: unsafe extern "C" fn(Handle, usize, Handle) -> isize,
    ) -> i32;
    fn readstat_add_variable(w: Handle, name: Text, kind: i32, width: usize) -> Handle;
    fn readstat_variable_set_label(v: Handle, s: Text);
    fn readstat_variable_set_format(v: Handle, s: Text);
    fn readstat_add_label_set(w: Handle, kind: i32, name: Text) -> Handle;
    fn readstat_label_double_value(set: Handle, key: f64, label: Text);
    fn readstat_label_string_value(set: Handle, key: Text, label: Text);
    fn readstat_begin_writing_sas7bdat(w: Handle, out: Handle, n: c_long) -> i32;
    fn readstat_begin_writing_sas7bcat(w: Handle, out: Handle) -> i32;
    fn readstat_begin_row(w: Handle) -> i32;
    fn readstat_insert_double_value(w: Handle, v: Handle, x: f64) -> i32;
    fn readstat_insert_string_value(w: Handle, v: Handle, x: Text) -> i32;
    fn readstat_insert_missing_value(w: Handle, v: Handle) -> i32;
    fn readstat_insert_tagged_missing_value(w: Handle, v: Handle, t: c_char) -> i32;
    fn readstat_end_row(w: Handle) -> i32;
    fn readstat_end_writing(w: Handle) -> i32;
}
struct Writer(Handle);
impl Drop for Writer {
    fn drop(&mut self) {
        unsafe { readstat_writer_free(self.0) }
    }
}
unsafe extern "C" fn emit(p: Handle, n: usize, ctx: Handle) -> isize {
    if n == 0 {
        return 0;
    }
    // The writer calls synchronously with the live BufWriter passed to begin_writing.
    unsafe {
        let out = &mut *ctx.cast::<BufWriter<File>>();
        if out
            .write_all(std::slice::from_raw_parts(p.cast(), n))
            .is_ok()
        {
            n as isize
        } else {
            -1
        }
    }
}
fn check(code: i32) -> Result<()> {
    if code != 0 {
        unsafe {
            bail!(
                "SAS writer: {}",
                CStr::from_ptr(readstat_error_message(code)).to_string_lossy()
            )
        }
    }
    Ok(())
}
fn catalog_key(key: &str) -> Result<f64> {
    // The catalog stores negative values in ones' complement, big-endian order.
    let ordinal = match key.as_bytes() {
        b"._" => 0,
        b"." => 1,
        [b'.', t] if t.is_ascii_alphabetic() => 2 + t.to_ascii_uppercase() - b'A',
        _ => {
            let x = key.parse::<f64>()?;
            ensure!(x.is_finite(), "invalid SAS label key");
            return Ok(x);
        }
    };
    Ok(f64::from_bits(
        0xffff_0000_0000_0000 | (u64::from(!ordinal) << 40),
    ))
}
pub fn write(
    path: &Path,
    source: Source<'_>,
    compression: SasCompression,
    catalog: Option<&Path>,
) -> Result<()> {
    let mut out = BufWriter::new(File::create(path)?);
    let mut vars = Vec::new();
    // All input strings are copied by the ABI. Row buffers live through end_row.
    unsafe {
        let data = Writer(readstat_writer_init());
        let cat = Writer(readstat_writer_init());
        let w = data.0;
        ensure!(!w.is_null() && !cat.0.is_null(), "cannot allocate writer");
        check(readstat_set_data_writer(w, emit))?;
        check(readstat_writer_set_compression(
            w,
            match compression {
                SasCompression::None => 0,
                SasCompression::Rle => 1,
                SasCompression::Rdc => 2,
            },
        ))?;
        for (i, f) in source.schema.fields().iter().enumerate() {
            let string = f.data_type() == &DataType::Utf8;
            ensure!(
                string || f.data_type() == &DataType::Float64,
                "unsupported SAS type {}",
                f.data_type()
            );
            let kind = if string { 0 } else { 5 };
            let width = if string {
                f.metadata()["width"].parse()?
            } else {
                8
            };
            ensure!((1..=32767).contains(&width), "invalid SAS width {width}");
            ensure!(f.name().len() <= 32, "SAS names limited to 32 bytes");
            let v =
                readstat_add_variable(w, CString::new(f.name().as_str())?.as_ptr(), kind, width);
            ensure!(!v.is_null(), "cannot allocate variable");
            vars.push(v);
            if let Some(label) = f.metadata().get("label") {
                ensure!(label.len() <= 256, "SAS label exceeds 256 bytes");
                readstat_variable_set_label(v, CString::new(label.as_str())?.as_ptr());
            }
            if let Some(fmt) = f.metadata().get("format").filter(|_| {
                f.metadata().contains_key("width") && !f.metadata().contains_key("labels")
            }) && !fmt.starts_with('%')
                && !fmt.is_empty()
                && fmt.len() < 32
            {
                readstat_variable_set_format(v, CString::new(fmt.as_str())?.as_ptr());
            }
            if let Some(labels) = f.metadata().get("labels") {
                let map: std::collections::BTreeMap<String, String> = serde_json::from_str(labels)?;
                if map.is_empty() {
                    continue;
                }
                ensure!(catalog.is_some(), "SAS labels require companion catalog");
                let name = CString::new(format!("{}ST{i}F", if string { "$" } else { "" }))?;
                readstat_variable_set_format(v, name.as_ptr());
                let set = readstat_add_label_set(cat.0, kind, name.as_ptr());
                for (key, text) in map {
                    ensure!(text.len() <= 32767, "catalog label too long");
                    let text = CString::new(text)?;
                    if string {
                        ensure!(key.len() <= 32767, "catalog key too long");
                        readstat_label_string_value(
                            set,
                            CString::new(key)?.as_ptr(),
                            text.as_ptr(),
                        );
                    } else {
                        readstat_label_double_value(set, catalog_key(&key)?, text.as_ptr());
                    }
                }
            }
        }
        if let Some(path) = catalog {
            let mut file = BufWriter::new(File::create(path)?);
            check(readstat_set_data_writer(cat.0, emit))?;
            check(readstat_begin_writing_sas7bcat(
                cat.0,
                (&raw mut file).cast(),
            ))?;
            check(readstat_end_writing(cat.0))?;
            file.flush()?;
        }
        let rows = source.rows.context("SAS requires a row count")?;
        check(readstat_begin_writing_sas7bdat(
            w,
            (&raw mut out).cast(),
            rows.try_into()?,
        ))?;
        check(readstat_validate_metadata(w))?;
        let mut buf = Vec::new();
        let mut emitted = 0usize;
        for batch in source.batches {
            let batch = batch?;
            let cols: Vec<_> = batch
                .columns()
                .iter()
                .map(|a| {
                    (
                        a.as_any().downcast_ref::<StringArray>(),
                        a.as_any().downcast_ref::<Float64Array>(),
                    )
                })
                .collect();
            for r in 0..batch.num_rows() {
                check(readstat_begin_row(w))?;
                for ((s, n), &v) in cols.iter().zip(&vars) {
                    check(if let Some(s) = s {
                        if s.is_null(r) {
                            readstat_insert_missing_value(w, v)
                        } else {
                            let bytes = s.value(r).as_bytes();
                            ensure!(!bytes.contains(&0), "embedded NUL in SAS string");
                            buf.clear();
                            buf.extend_from_slice(bytes);
                            buf.push(0);
                            readstat_insert_string_value(w, v, buf.as_ptr().cast())
                        }
                    } else {
                        let n = n.unwrap();
                        let x = n.value(r);
                        if n.is_null(r) {
                            readstat_insert_missing_value(w, v)
                        } else if let Some(t) = tag(x) {
                            readstat_insert_tagged_missing_value(
                                w,
                                v,
                                t.to_ascii_uppercase() as c_char,
                            )
                        } else {
                            ensure!(x.is_finite(), "invalid SAS number");
                            readstat_insert_double_value(w, v, x)
                        }
                    })?;
                }
                check(readstat_end_row(w))?;
                emitted += 1;
            }
        }
        ensure!(emitted == rows, "SAS output row count mismatch");
        check(readstat_end_writing(w))?;
    }
    out.flush()?;
    Ok(())
}
unsafe extern "C" {
    fn readstat_validate_metadata(w: Handle) -> i32;
}
