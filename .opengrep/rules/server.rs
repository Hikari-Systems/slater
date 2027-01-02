async fn run(ctx: &Ctx, query: String) -> Result<()> {
    // ruleid: parse-on-the-reactor
    let ast = parser::parse_statement(&query)?;
    // ok: parse-on-the-reactor
    let ast = parse_off_reactor(ctx, query, parser::parse_statement).await?;
    Ok(())
}

fn locks(pool: &RwLock<Pool>) {
    // ruleid: poisoned-lock-stops-serving
    let p = pool.read().unwrap();
    // ok: poisoned-lock-stops-serving
    let p = read_pool(pool);

    // ruleid: cache-size-can-wrap
    p.bytes -= size;
    // ok: cache-size-can-wrap
    sub_bytes(&mut p.bytes, size);
}

fn records(query: &str, params: &Params, span: &Span) {
    // ruleid: query-parameters-recorded
    tracing::info!(query, params = ?params, "query executed");
    // ruleid: query-parameters-recorded
    span.record("db.query.parameters", format!("{:?}", params));
    // ok: query-parameters-recorded
    tracing::info!(query, params = params.len(), "query executed");
}

fn classify(e: &anyhow::Error) -> Result<()> {
    // ruleid: error-told-apart-by-its-text
    if e.to_string().contains("read-only") {}
    // ok: error-told-apart-by-its-text
    if e.downcast_ref::<WriteClauseRejected>().is_some() {}
    bail!(
        // ruleid: message-lost-its-continuation
        "the builder was not found at {path:?};
                 set SLATER_BUILD_BIN"
    );
    // ruleid: message-lost-its-continuation
    bail!("the builder was not found at {path:?};              set SLATER_BUILD_BIN");
    bail!(
        // ok: message-lost-its-continuation
        "the builder was not found at {path:?}; \
         set SLATER_BUILD_BIN"
    );
}
