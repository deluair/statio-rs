//! Two bounded passes. Inspect all records before committing an Arrow schema,
//! then fill only requested arrays. Absent object members are null.
use super::*;
use arrow::array::{ArrayRef, Float64Builder, StringBuilder};
use arrow::datatypes::Field;
use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, SeqAccess, Visitor},
};
use serde_json::Value;
use std::{fmt, sync::mpsc};

enum Cell<'a> {
    Missing,
    Number(f64),
    Text(&'a str),
}

fn classify(raw: &str) -> Cell<'_> {
    let s = raw.trim();
    if s.is_empty()
        || [".", "NA", "N/A", "NaN", "null"]
            .iter()
            .any(|m| s.eq_ignore_ascii_case(m))
    {
        return Cell::Missing;
    }
    if let [b'.', c] = s.as_bytes()
        && (c.is_ascii_alphabetic() || *c == b'_')
    {
        return Cell::Number(tagged(*c));
    }
    let digits = s.trim_start_matches(['-', '+']);
    if digits.bytes().all(|c| c.is_ascii_digit())
        && ((digits.len() > 1 && digits.starts_with('0'))
            || digits.parse::<u64>().map_or(true, |n| n > (1 << 53)))
    {
        return Cell::Text(raw);
    }
    match s.parse::<f64>() {
        Ok(n) if n.is_finite() => Cell::Number(n),
        _ => Cell::Text(raw),
    }
}

#[derive(Default)]
struct Info {
    text: bool,
    width: usize,
}
impl Info {
    fn see(&mut self, s: &str) {
        self.text |= matches!(classify(s), Cell::Text(_));
        self.width = self.width.max(s.len());
    }
}

// Retain key order and reject duplicate keys before a map can discard them.
struct Object(Vec<(String, String)>);
impl<'de> Deserialize<'de> for Object {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Fields;
        impl<'de> Visitor<'de> for Fields {
            type Value = Object;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("flat JSON object")
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Object, A::Error> {
                let mut row = Vec::new();
                let mut seen = HashSet::new();
                while let Some((key, v)) = map.next_entry::<String, Value>()? {
                    if !seen.insert(key.clone()) {
                        return Err(de::Error::custom("duplicate JSON key"));
                    }
                    row.push((
                        key,
                        match v {
                            Value::Null => String::new(),
                            Value::String(s) => s,
                            Value::Number(n) => n.to_string(),
                            Value::Bool(b) => b.to_string(),
                            _ => return Err(de::Error::custom("nested JSON field")),
                        },
                    ));
                }
                Ok(Object(row))
            }
        }
        d.deserialize_map(Fields)
    }
}

fn objects(data: &[u8], mut emit: impl FnMut(Object) -> Result<()>) -> Result<()> {
    struct Rows<F>(F);
    impl<'de, F: FnMut(Object) -> Result<()>> Visitor<'de> for Rows<F> {
        type Value = ();
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("array of records")
        }
        fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> std::result::Result<(), A::Error> {
            while let Some(row) = seq.next_element()? {
                (self.0)(row).map_err(de::Error::custom)?;
            }
            Ok(())
        }
    }
    let mut d = serde_json::Deserializer::from_slice(data);
    if data.iter().find(|c| !c.is_ascii_whitespace()) == Some(&b'[') {
        d.deserialize_seq(Rows(emit))?;
        d.end()?;
    } else {
        for row in d.into_iter::<Object>() {
            emit(row?)?;
        }
    }
    Ok(())
}

enum Column {
    Num(Float64Builder),
    Str(StringBuilder),
}
impl Column {
    fn append(&mut self, s: &str) -> Result<()> {
        match self {
            Self::Num(a) => match classify(s) {
                Cell::Missing => a.append_null(),
                Cell::Number(x) => a.append_value(x),
                Cell::Text(t) => bail!("unexpected text {t:?}"),
            },
            Self::Str(a) => {
                if matches!(classify(s), Cell::Missing) {
                    a.append_null()
                } else {
                    a.append_value(s)
                }
            }
        }
        Ok(())
    }
    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Num(a) => Arc::new(a.finish()),
            Self::Str(a) => Arc::new(a.finish()),
        }
    }
}

pub fn read(data: Bytes, csv: bool, opt: &Options) -> Result<Source<'static>> {
    let mut names = Vec::new();
    let mut info = Vec::new();
    let mut rows = 0;
    if csv {
        let mut r = csv::Reader::from_reader(data.as_ref());
        names.extend(r.headers()?.iter().map(String::from));
        info.resize_with(names.len(), Info::default);
        let mut row = csv::StringRecord::new();
        while r.read_record(&mut row)? {
            for (i, s) in info.iter_mut().zip(&row) {
                i.see(s)
            }
            rows += 1;
        }
    } else {
        let mut index = HashMap::new();
        objects(&data, |row| {
            for (name, s) in row.0 {
                let i = *index.entry(name).or_insert_with_key(|k| {
                    names.push(k.clone());
                    info.push(Info::default());
                    names.len() - 1
                });
                info[i].see(&s)
            }
            rows += 1;
            Ok(())
        })?;
    }
    ensure!(
        !names.is_empty() && names.iter().all(|n| !n.is_empty()),
        "expected named columns"
    );
    let sel = projection(&names, opt)?;
    let mut size = opt.batch_size.min(rows.max(1));
    let mut cols = Vec::new();
    let mut fields = Vec::new();
    for &i in &sel {
        let f = if info[i].text {
            let w = info[i].width.max(1);
            ensure!(
                w <= i32::MAX as usize,
                "text field exceeds Arrow offset range"
            );
            size = size.min(i32::MAX as usize / w);
            cols.push(Column::Str(StringBuilder::new()));
            Field::new(&names[i], DataType::Utf8, true)
                .with_metadata(HashMap::from([("width".into(), w.to_string())]))
        } else {
            cols.push(Column::Num(Float64Builder::new()));
            Field::new(&names[i], DataType::Float64, true)
        };
        fields.push(f);
    }
    let schema = Arc::new(Schema::new(fields));
    let out = schema.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    let worker = std::thread::Builder::new().spawn(move || -> Result<()> {
        let mut n = 0;
        let mut flush = |cols: &mut Vec<Column>, last: bool| -> Result<()> {
            if !last {
                n += 1;
            }
            if n == size || (last && n > 0) {
                let batch = RecordBatch::try_new(
                    out.clone(),
                    cols.iter_mut().map(Column::finish).collect(),
                )?;
                tx.send(batch)
                    .map_err(|_| anyhow::anyhow!("scan cancelled"))?;
                n = 0;
            }
            Ok(())
        };
        if csv {
            let mut r = csv::Reader::from_reader(data.as_ref());
            let mut row = csv::StringRecord::new();
            while r.read_record(&mut row)? {
                for (col, &i) in cols.iter_mut().zip(&sel) {
                    col.append(&row[i])?;
                }
                flush(&mut cols, false)?;
            }
        } else {
            let slots: HashMap<_, _> = sel
                .iter()
                .enumerate()
                .map(|(j, &i)| (names[i].as_str(), j))
                .collect();
            let mut values = vec![String::new(); sel.len()];
            objects(&data, |row| {
                for (k, v) in row.0 {
                    if let Some(&i) = slots.get(k.as_str()) {
                        values[i] = v;
                    }
                }
                for (col, v) in cols.iter_mut().zip(&mut values) {
                    col.append(v)?;
                    v.clear();
                }
                flush(&mut cols, false)
            })?;
        }
        flush(&mut cols, true)
    })?;
    let end = std::iter::once_with(move || {
        worker
            .join()
            .unwrap_or_else(|_| Err(anyhow::anyhow!("text worker panicked")))
            .err()
            .map(Err)
    })
    .flatten();
    Ok(Source {
        schema,
        rows: Some(rows),
        batches: Box::new(rx.into_iter().map(Ok).chain(end)),
    })
}
