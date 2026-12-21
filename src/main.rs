use std::collections::HashMap;
use std::sync::Arc;

use arrowetl::batch::{BatchBuilder, RecordBatchExt};
use arrowetl::dimensions::{CachedDimension, SlowlyChangingDimension};
use arrowetl::facts::BulkFactTable;
use arrowetl::merge_join::{MergeJoinSpec, merge_join};
use arrowetl::sinks::{CsvSink, InMemorySink, PostgresConfig, PostgresSink, ThreadedSink};
use arrowetl::traits::{Dimension, DimensionReader, FactTable, Result, SCD2, Sink};
use chrono::{Datelike, NaiveDate};
use datafusion::arrow::array::{ArrayRef, RecordBatch};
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
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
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
    let config = SessionConfig::new().set_usize("datafusion.execution.target_partitions", 1);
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

        let url = batch.str_column("url")?;
        let serverversion = batch.str_column("serverversion")?;
        let downloaddate = batch.str_column("downloaddate")?;
        let lastmoddate = batch.str_column("lastmoddate")?;

        let date_rows: Vec<(DateInfo, DateInfo)> = (0..num_rows)
            .map(|row_idx| {
                let lastmod = date_info(&mut date_cache, lastmoddate.value(row_idx))?;
                let download = date_info(&mut date_cache, downloaddate.value(row_idx))?;
                Ok((lastmod, download))
            })
            .collect::<Result<_>>()?;

        let (domains, topleveldomains): (Vec<&str>, Vec<&str>) = url
            .iter()
            .map(|value| {
                let url_value = value.unwrap_or("");
                let domain = url_value.rsplit('/').nth(1).unwrap_or("");
                (domain, domain.rsplit('.').next().unwrap_or(domain))
            })
            .unzip();
        let servers: Vec<&str> = serverversion
            .iter()
            .map(|value| {
                let serverversion_value = value.unwrap_or("");
                serverversion_value
                    .split('/')
                    .next()
                    .unwrap_or(serverversion_value)
            })
            .collect();

        let mut page_builder = BatchBuilder::new(page_schema.clone())?;
        page_builder.set_column("url", batch.array_column("url")?.clone())?;
        page_builder.set_column("size", batch.array_column("size")?.clone())?;
        page_builder.set_str_values("domain", domains)?;
        page_builder.set_str_values("topleveldomain", topleveldomains)?;
        page_builder.set_column(
            "serverversion",
            batch.array_column("serverversion")?.clone(),
        )?;
        page_builder.set_str_values("server", servers)?;
        page_builder.set_date32_values(
            "validfrom",
            date_rows.iter().map(|(lastmod, _)| lastmod.days),
        )?;
        let page_ids = pagedim.ensure(&page_builder.finish()?)?;

        let mut date_builder = BatchBuilder::new(date_schema.clone())?;
        date_builder
            .set_date32_values("date", date_rows.iter().map(|(_, download)| download.days))?;
        date_builder.set_i32_values("day", date_rows.iter().map(|(_, download)| download.day))?;
        date_builder.set_i32_values(
            "month",
            date_rows.iter().map(|(_, download)| download.month),
        )?;
        date_builder.set_i32_values("year", date_rows.iter().map(|(_, download)| download.year))?;
        date_builder.set_i32_values("week", date_rows.iter().map(|(_, download)| download.week))?;
        date_builder.set_i32_values(
            "weekyear",
            date_rows.iter().map(|(_, download)| download.weekyear),
        )?;
        let date_ids = datedim.ensure(&date_builder.finish()?)?;

        let mut test_builder = BatchBuilder::new(test_schema.clone())?;
        test_builder.set_column("testname", batch.array_column("test")?.clone())?;
        let test_ids = testdim.lookup(&test_builder.finish()?)?;

        let mut fact_builder = BatchBuilder::new(fact_schema.clone())?;
        fact_builder.set_column("pageid", Arc::new(page_ids) as ArrayRef)?;
        fact_builder.set_column("testid", Arc::new(test_ids) as ArrayRef)?;
        fact_builder.set_column("dateid", Arc::new(date_ids) as ArrayRef)?;
        fact_builder.set_column("errors", batch.array_column("errors")?.clone())?;
        facttbl.insert(fact_builder.finish()?)?;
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
