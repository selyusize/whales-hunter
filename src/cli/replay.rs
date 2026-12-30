use crate::{
    Error,
    observation::command::replay::{
        command::{Command, DEDUP_LIMIT, ReplayInput, ReplayReport},
        handler::Handler,
    },
};

pub fn replay(input: ReplayInput, handler: &Handler<'_>) -> Result<ReplayReport, Error> {
    handler.handle(Command {
        input,
        export: None,
    })
}

pub fn ndjson(input: ReplayInput, handler: &Handler<'_>) -> Result<(), Error> {
    use std::io::{BufWriter, Write};

    let mut out = BufWriter::new(std::io::stdout().lock());
    let report = handler.handle(Command {
        input,
        export: Some(&mut |entry| {
            serde_json::to_writer(&mut out, entry)?;
            out.write_all(b"\n")?;
            Ok(())
        }),
    })?;
    let summary = serde_json::json!({
        "kind": "summary",
        "dedup_limit_per_stream": DEDUP_LIMIT,
        "duplicate_trades": report.duplicate_trades,
        "conflicting_trades": report.conflicting_trades,
    });
    serde_json::to_writer(&mut out, &summary)?;
    out.write_all(b"\n")?;
    out.flush()?;
    Ok(())
}
