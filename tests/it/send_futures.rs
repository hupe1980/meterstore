//! Every future a request handler or a spawned task awaits is `Send`.
//!
//! An Axum handler and `tokio::spawn` both require it, and the compiler proves
//! it only at the caller: a future that holds a borrowing iterator across an
//! await (rustc cannot prove `Send` through a closure's higher-ranked lifetime)
//! builds cleanly here and fails in the adopter's crate. Each function below is
//! a compile check; a regression is a build error naming the method. They
//! are written out rather than as `async fn`, whose signature promises no
//! `Send` and so would check nothing.
#![allow(clippy::manual_async_fn)]

use std::future::Future;

use jiff::Timestamp;
use meterstore::encode::{StoredReadings, StoredSeries};
use meterstore::session::{Maintenance, MeterCatalog};
use meterstore::{ApplicationStatement, MeterStore, Result};

fn append<'a>(
    s: &'a MeterStore,
    rows: &'a [StoredSeries],
) -> impl Future<Output = Result<()>> + Send + 'a {
    async move { s.append(rows).await.map(drop) }
}

fn append_with<'a>(
    s: &'a MeterStore,
    rows: &'a [StoredSeries],
    sql: &'a [ApplicationStatement],
) -> impl Future<Output = Result<()>> + Send + 'a {
    async move { s.append_with(rows, sql).await.map(drop) }
}

fn append_readings<'a>(
    s: &'a MeterStore,
    rows: &'a [StoredReadings],
) -> impl Future<Output = Result<()>> + Send + 'a {
    async move { s.append_readings(rows).await.map(drop) }
}

fn append_readings_with<'a>(
    s: &'a MeterStore,
    rows: &'a [StoredReadings],
    sql: &'a [ApplicationStatement],
) -> impl Future<Output = Result<()>> + Send + 'a {
    async move { s.append_readings_with(rows, sql).await.map(drop) }
}

fn correct_if_current_with<'a>(
    s: &'a MeterStore,
    rows: &'a [StoredSeries],
    sql: &'a [ApplicationStatement],
) -> impl Future<Output = Result<()>> + Send + 'a {
    async move {
        s.correct_if_current(rows).await?;
        s.correct_if_current_with(rows, sql).await.map(drop)
    }
}

fn hot_writer<'a>(
    s: &'a MeterStore,
    rows: &'a [StoredSeries],
) -> impl Future<Output = Result<()>> + Send + 'a {
    async move { s.hot_writer().await?.append(rows).await.map(drop) }
}

fn read<'a>(s: &'a MeterStore, sql: &'a str) -> impl Future<Output = Result<()>> + Send + 'a {
    async move {
        s.watermark().await?;
        s.query(sql).await?;
        s.stream(sql).await?;
        s.sql(sql).await?;
        s.scoped("tenant", "a").await?.query(sql).await.map(drop)
    }
}

fn operate<'a>(s: &'a MeterStore, now: Timestamp) -> impl Future<Output = Result<()>> + Send + 'a {
    async move {
        s.resolve_intents().await?;
        s.admin().archive(now, 1).await?;
        s.admin().status(now).await.map(drop)
    }
}

fn catalog<'a>(c: &'a MeterCatalog, sql: &'a str) -> impl Future<Output = Result<()>> + Send + 'a {
    async move {
        c.query(sql).await?;
        c.stream(sql).await.map(drop)
    }
}

fn maintenance<'a>(
    m: &'a Maintenance,
    now: Timestamp,
) -> impl Future<Output = Result<()>> + Send + 'a {
    async move { m.run_once(now).await.map(drop) }
}

/// Referenced so the checks above are compiled, not dead code.
#[test]
fn every_handler_future_is_send() {
    let _ = (
        append,
        append_with,
        append_readings,
        append_readings_with,
        correct_if_current_with,
        hot_writer,
        read,
        operate,
        catalog,
        maintenance,
    );
}
