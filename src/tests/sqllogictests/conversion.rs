use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, Float16Type, Float32Type, Float64Type};
use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use sqllogictest::ColumnType;

const NULL_STR: &str = "NULL";
const EMPTY_STR: &str = "(empty)";
const FLOAT_SCALE: usize = 12;

/// Column type characters (same set as DataFusion's sqllogictest runner).
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum VolgaColumnType {
    Boolean,
    DateTime,
    Integer,
    Timestamp,
    Float,
    Text,
    Another,
}

impl ColumnType for VolgaColumnType {
    fn from_char(value: char) -> Option<Self> {
        Some(match value {
            'B' => Self::Boolean,
            'D' => Self::DateTime,
            'I' => Self::Integer,
            'P' => Self::Timestamp,
            'R' => Self::Float,
            'T' => Self::Text,
            _ => Self::Another,
        })
    }

    fn to_char(&self) -> char {
        match self {
            Self::Boolean => 'B',
            Self::DateTime => 'D',
            Self::Integer => 'I',
            Self::Timestamp => 'P',
            Self::Float => 'R',
            Self::Text => 'T',
            Self::Another => '?',
        }
    }
}

pub fn column_type(dt: &DataType) -> VolgaColumnType {
    match dt {
        DataType::Boolean => VolgaColumnType::Boolean,
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => VolgaColumnType::Integer,
        DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => VolgaColumnType::Float,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => VolgaColumnType::Text,
        DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_) => {
            VolgaColumnType::DateTime
        }
        DataType::Timestamp(_, _) => VolgaColumnType::Timestamp,
        DataType::Dictionary(_, value) => column_type(value),
        _ => VolgaColumnType::Another,
    }
}

/// Render a float rounded to [`FLOAT_SCALE`] decimals with trailing zeros trimmed.
pub fn float_to_string(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v.is_infinite() {
        return if v > 0.0 { "Infinity" } else { "-Infinity" }.to_string();
    }
    let mut s = format!("{:.*}", FLOAT_SCALE, v);
    if s.contains('.') {
        while s.ends_with('0') {
            s.pop();
        }
        if s.ends_with('.') {
            s.pop();
        }
    }
    if s == "-0" {
        s = "0".to_string();
    }
    s
}

fn cell_to_string(col: &ArrayRef, formatter: &ArrayFormatter<'_>, row: usize) -> String {
    if col.is_null(row) {
        return NULL_STR.to_string();
    }
    match col.data_type() {
        DataType::Float16 => float_to_string(col.as_primitive::<Float16Type>().value(row).to_f64()),
        DataType::Float32 => float_to_string(col.as_primitive::<Float32Type>().value(row) as f64),
        DataType::Float64 => float_to_string(col.as_primitive::<Float64Type>().value(row)),
        _ => {
            let s = formatter.value(row).to_string();
            if s.is_empty() {
                EMPTY_STR.to_string()
            } else {
                s
            }
        }
    }
}

/// Convert collected output batches into sqllogictest column types + text rows.
pub fn convert_batches(
    batches: &[RecordBatch],
) -> anyhow::Result<(Vec<VolgaColumnType>, Vec<Vec<String>>)> {
    let Some(first) = batches.first() else {
        return Ok((Vec::new(), Vec::new()));
    };
    let types = first
        .schema()
        .fields()
        .iter()
        .map(|f| column_type(f.data_type()))
        .collect();

    let options = FormatOptions::default().with_null(NULL_STR);
    let mut rows = Vec::new();
    for batch in batches {
        let formatters = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .zip(&formatters)
                    .map(|(col, fmt)| cell_to_string(col, fmt, row))
                    .collect(),
            );
        }
    }
    Ok((types, rows))
}
