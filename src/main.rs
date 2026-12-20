use std::collections::HashMap;
use std::sync::Arc;

use arrowetl::dimensions::{CachedDimension, SlowlyChangingDimension};
use arrowetl::facts::BulkFactTable;
use arrowetl::merge_join::{MergeJoinSpec, merge_join};
use arrowetl::sinks::{CsvSink, InMemorySink, PostgresConfig, PostgresSink, ThreadedSink};
use arrowetl::traits::{Dimension, DimensionReader, FactTable, Result, SCD2, Sink};
use chrono::{Datelike, NaiveDate};
use datafusion::arrow::array::{
    ArrayRef, Date32Array, Int32Array, RecordBatch, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::prelude::*;
use futures::StreamExt;

#[derive(Clone, Copy)]
struct DateInfo {
    days: i32,
    day: i32,
    month: i32,
    year: i32,
    week: i32,
    weekyear: i32,
}

fn parse_date_info(value: &str) -> Result<DateInfo> {
    let date = NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .map_err(|e| format!("invalid date {value:?}: {e}"))?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid epoch");
    let iso = date.iso_week();

    Ok(DateInfo {
        days: date.signed_duration_since(epoch).num_days() as i32,
        day: date.day() as i32,
        month: date.month() as i32,
        year: date.year(),
        week: iso.week() as i32,
        weekyear: iso.year(),
    })
}

fn date_info(cache: &mut HashMap<String, DateInfo>, value: &str) -> Result<DateInfo> {
    if let Some(&info) = cache.get(value) {
        return Ok(info);
    }
    let info = parse_date_info(value)?;
    cache.insert(value.to_owned(), info);
    Ok(info)
}

fn string_col<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    let array = batch
        .column_by_name(name)
        .ok_or_else(|| format!("missing column {name}"))?;
    array
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| format!("column {name} must be Utf8").into())
}

fn col<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef> {
    batch
        .column_by_name(name)
        .ok_or_else(|| format!("missing column {name}").into())
}

fn normalize_string_columns(batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut columns = Vec::with_capacity(batch.num_columns());
    let mut changed = false;

    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        match field.data_type() {
            DataType::Utf8View | DataType::LargeUtf8 => {
                changed = true;
                fields.push(Arc::new(Field::new(
                    field.name(),
                    DataType::Utf8,
                    field.is_nullable(),
                )));
                columns.push(cast(column.as_ref(), &DataType::Utf8)?);
            }
            _ => {
                fields.push(field.clone());
                columns.push(column.clone());
            }
        }
    }

    if !changed {
        return Ok(batch.clone());
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

fn postgres_config_from_env() -> PostgresConfig {
    let host = std::env::var("DW_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port = std::env::var("DW_PORT").unwrap_or_else(|_| "55433".to_string());
    let database = std::env::var("DW_DATABASE").unwrap_or_else(|_| "pygrametl_dw".to_string());
    let user = std::env::var("USERNAME")
        .or_else(|_| std::env::var("USER"))
        .unwrap_or_else(|_| "postgres".to_string());
    PostgresConfig::new(
        format!("postgresql://{user}@{host}:{port}/{database}"),
        "pygrametlexa",
    )
}

#[tokio::main]
async fn main() -> Result<()> {
    let config =
        SessionConfig::new().set_usize("datafusion.execution.target_partitions", 1);
    let ctx = SessionContext::new_with_config(config);

    ctx.register_parquet(
        "downloadlog",
        "data/downloadlog.parquet",
        ParquetReadOptions::default(),
    )
    .await?;

    ctx.register_parquet(
        "testresults",
        "data/testresults.parquet",
        ParquetReadOptions::default(),
    )
    .await?;

    let sink_kind = std::env::var("ETL_SINK")
        .unwrap_or_else(|_| "memory".to_string())
        .to_ascii_lowercase();
    let (base_sink, prefill_reader): (Arc<dyn Sink>, Option<Arc<dyn DimensionReader>>) =
        match sink_kind.as_str() {
            "memory" | "in-memory" => (Arc::new(InMemorySink::new()), None),
            "csv" => {
                let dir = std::env::var("ETL_OUTPUT_DIR").unwrap_or_else(|_| "output".to_string());
                (Arc::new(CsvSink::new(dir)?), None)
            }
            "postgres" | "postgresql" => {
                let postgres = Arc::new(PostgresSink::connect(postgres_config_from_env())?);
                let sink: Arc<dyn Sink> = postgres.clone();
                let reader: Arc<dyn DimensionReader> = postgres;
                (sink, Some(reader))
            }
            other => {
                return Err(format!(
                    "invalid ETL_SINK={other:?}; expected memory, csv or postgres"
                )
                .into());
            }
        };
    let sink: Arc<dyn Sink> = Arc::new(ThreadedSink::new(base_sink)?);

    let page_schema = Arc::new(Schema::new(vec![
        Field::new("url", DataType::Utf8, false),
        Field::new("size", DataType::Int64, false),
        Field::new("domain", DataType::Utf8, false),
        Field::new("topleveldomain", DataType::Utf8, false),
        Field::new("serverversion", DataType::Utf8, false),
        Field::new("server", DataType::Utf8, false),
        Field::new("validfrom", DataType::Date32, false),
    ]));
    let pagedim = SlowlyChangingDimension::new(
        "page",
        vec!["url".to_string()],
        vec![
            "size".to_string(),
            "domain".to_string(),
            "topleveldomain".to_string(),
            "serverversion".to_string(),
            "server".to_string(),
        ],
        "validfrom",
        "validto",
        "version",
        &page_schema,
        sink.clone(),
        Some("pageid".to_string()),
    )?;

    let date_schema = Arc::new(Schema::new(vec![
        Field::new("date", DataType::Date32, false),
        Field::new("day", DataType::Int32, false),
        Field::new("month", DataType::Int32, false),
        Field::new("year", DataType::Int32, false),
        Field::new("week", DataType::Int32, false),
        Field::new("weekyear", DataType::Int32, false),
    ]));
    let datedim = CachedDimension::new(
        "date",
        vec!["date".to_string()],
        &date_schema,
        sink.clone(),
        None,
        Some("dateid".to_string()),
    )?;

    let test_schema = Arc::new(Schema::new(vec![Field::new(
        "testname",
        DataType::Utf8,
        false,
    )]));
    let testdim = CachedDimension::new(
        "test",
        vec!["testname".to_string()],
        &test_schema,
        sink.clone(),
        Some(-1),
        Some("testid".to_string()),
    )?;

    if let Some(reader) = &prefill_reader {
        datedim.prefill_from(reader.as_ref())?;
        testdim.prefill_from(reader.as_ref())?;
    }

    let fact_schema = Arc::new(Schema::new(vec![
        Field::new("pageid", DataType::Int64, false),
        Field::new("testid", DataType::Int64, false),
        Field::new("dateid", DataType::Int64, false),
        Field::new("errors", DataType::Int64, true),
    ]));
    let facttbl = BulkFactTable::new("testresults", sink.clone(), 250_000);

    let left_df = ctx
        .sql(
            "SELECT d.localfile, d.url, d.serverversion, d.size, \
                    d.downloaddate, d.lastmoddate \
             FROM downloadlog d",
        )
        .await?;
    let right_df = ctx
        .sql(
            "SELECT t.localfile, t.test, t.errors \
             FROM testresults t",
        )
        .await?;
    let left_stream = left_df.execute_stream().await?;
    let right_stream = right_df.execute_stream().await?;
    let mut date_cache: HashMap<String, DateInfo> = HashMap::new();

    let mut process_batch = |batch_ref: &RecordBatch| -> Result<()> {
        let batch = normalize_string_columns(batch_ref)?;
        let batch = batch.project(&[1, 2, 3, 4, 5, 7, 8])?;
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(());
        }

        let url_array = col(&batch, "url")?;
        let url = string_col(&batch, "url")?;
        let serverversion = string_col(&batch, "serverversion")?;
        let downloaddate = string_col(&batch, "downloaddate")?;
        let lastmoddate = string_col(&batch, "lastmoddate")?;
        let test_array = col(&batch, "test")?;
        let size_array = col(&batch, "size")?;
        let errors_array = col(&batch, "errors")?;

        let mut domains = StringBuilder::with_capacity(num_rows, num_rows * 24);
        let mut topleveldomains = StringBuilder::with_capacity(num_rows, num_rows * 4);
        let mut servers = StringBuilder::with_capacity(num_rows, num_rows * 16);

        let mut validfrom_days = Vec::with_capacity(num_rows);
        let mut date_days = Vec::with_capacity(num_rows);
        let mut days = Vec::with_capacity(num_rows);
        let mut months = Vec::with_capacity(num_rows);
        let mut years = Vec::with_capacity(num_rows);
        let mut weeks = Vec::with_capacity(num_rows);
        let mut weekyears = Vec::with_capacity(num_rows);

        for row_idx in 0..num_rows {
            let url_value = url.value(row_idx);
            let domaininfo = url_value.rsplit('/').nth(1).unwrap_or("");
            let topleveldomain = domaininfo.rsplit('.').next().unwrap_or(domaininfo);
            let serverversion_value = serverversion.value(row_idx);
            let server = serverversion_value
                .split('/')
                .next()
                .unwrap_or(serverversion_value);

            domains.append_value(domaininfo);
            topleveldomains.append_value(topleveldomain);
            servers.append_value(server);

            let lastmod = date_info(&mut date_cache, lastmoddate.value(row_idx))?;
            validfrom_days.push(lastmod.days);

            let download = date_info(&mut date_cache, downloaddate.value(row_idx))?;
            date_days.push(download.days);
            days.push(download.day);
            months.push(download.month);
            years.push(download.year);
            weeks.push(download.week);
            weekyears.push(download.weekyear);
        }

        let page_batch = RecordBatch::try_new(
            page_schema.clone(),
            vec![
                url_array.clone(),
                size_array.clone(),
                Arc::new(domains.finish()) as ArrayRef,
                Arc::new(topleveldomains.finish()) as ArrayRef,
                col(&batch, "serverversion")?.clone(),
                Arc::new(servers.finish()) as ArrayRef,
                Arc::new(Date32Array::from(validfrom_days)) as ArrayRef,
            ],
        )?;
        let page_ids = pagedim.ensure(&page_batch)?;

        let date_batch = RecordBatch::try_new(
            date_schema.clone(),
            vec![
                Arc::new(Date32Array::from(date_days)) as ArrayRef,
                Arc::new(Int32Array::from(days)) as ArrayRef,
                Arc::new(Int32Array::from(months)) as ArrayRef,
                Arc::new(Int32Array::from(years)) as ArrayRef,
                Arc::new(Int32Array::from(weeks)) as ArrayRef,
                Arc::new(Int32Array::from(weekyears)) as ArrayRef,
            ],
        )?;
        let date_ids = datedim.ensure(&date_batch)?;

        let test_batch = RecordBatch::try_new(test_schema.clone(), vec![test_array.clone()])?;
        let test_ids = testdim.lookup(&test_batch)?;

        let fact_batch = RecordBatch::try_new(
            fact_schema.clone(),
            vec![
                Arc::new(page_ids) as ArrayRef,
                Arc::new(test_ids) as ArrayRef,
                Arc::new(date_ids) as ArrayRef,
                errors_array.clone(),
            ],
        )?;
        facttbl.insert(fact_batch)?;
        Ok(())
    };

    let join_spec = MergeJoinSpec::inner(["localfile"], ["localfile"]);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut joined = match merge_join(left_stream, right_stream, &join_spec) {
            Ok(joined) => joined,
            Err(error) => {
                let _ = tx.send(Err(error));
                return;
            }
        };
        while let Some(batch) = joined.next().await {
            let failed = batch.is_err();
            if tx.send(batch).is_err() || failed {
                break;
            }
        }
    });
    while let Some(batch) = rx.recv().await {
        let batch = batch?;
        process_batch(&batch)?;
    }

    pagedim.flush()?;
    datedim.flush()?;
    testdim.flush()?;
    facttbl.flush()?;
    sink.commit()?;

    Ok(())
}
