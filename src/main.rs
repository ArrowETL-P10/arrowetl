mod traits;

use datafusion::prelude::*;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ctx = SessionContext::new();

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

    let df = ctx
        .sql(
            "SELECT d.localfile, d.url, d.serverversion, d.size, d.downloaddate, d.lastmoddate, \
                    t.test, t.errors \
             FROM downloadlog d \
             JOIN testresults t ON d.localfile = t.localfile",
        )
        .await?;

    let batches = df.collect().await?;

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    println!("Got {} batch(es), {} total rows", batches.len(), total_rows);

    if let Some(first) = batches.first() {
        println!("{:?}", first.slice(0, first.num_rows().min(5)));
    }

    Ok(())
}
