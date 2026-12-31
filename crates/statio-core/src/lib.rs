use arrow::{datatypes::SchemaRef,record_batch::RecordBatch};
use anyhow::Result;
use std::path::Path;
pub struct Options {
pub columns: Vec<String>,
pub batch_size: usize,
pub version: u8,
pub catalog: Option<std::path::PathBuf>,
}
pub type Batches<'a> = Box<dyn Iterator<Item=Result<RecordBatch>> + 'a>;
pub struct Source<'a> {pub schema: SchemaRef, pub batches: Batches<'a>, pub rows: Option<usize>}
