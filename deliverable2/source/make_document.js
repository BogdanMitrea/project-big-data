// Builds Deliverable2_Architecture_Review.docx (run from deliverable2/; needs `npm install docx`)
// Based on the team draft (Deliverable2_Architecture_Review_Draft.docx), corrected to match the implementation.
const fs = require('fs');
const { Document, Packer, Paragraph, TextRun, HeadingLevel, Table, TableRow, TableCell, WidthType, ShadingType,
  AlignmentType, ImageRun, LevelFormat, BorderStyle, Footer, PageNumber } = require('docx');

const W = 9921; // A4, 1.75 cm margins
const border = { style: BorderStyle.SINGLE, size: 4, color: "BFBFBF" };
const borders = { top: border, bottom: border, left: border, right: border };
const p = (text, o = {}) => new Paragraph({ spacing: { after: 80 }, ...o,
  children: Array.isArray(text) ? text : [new TextRun(text)] });
const b = (t) => new TextRun({ text: t, bold: true });
const t = (s) => new TextRun(s);
const h1 = (s) => new Paragraph({ heading: HeadingLevel.HEADING_1, children: [new TextRun(s)] });
const h2 = (s) => new Paragraph({ heading: HeadingLevel.HEADING_2, children: [new TextRun(s)] });
const bullet = (parts) => new Paragraph({ numbering: { reference: "bul", level: 0 }, spacing: { after: 40 },
  children: Array.isArray(parts) ? parts : [new TextRun(parts)] });

function table(widths, header, rows) {
  const cell = (content, w, head) => new TableCell({ borders, width: { size: w, type: WidthType.DXA },
    shading: head ? { fill: "E8EEF7", type: ShadingType.CLEAR, color: "auto" } : undefined,
    margins: { top: 45, bottom: 45, left: 80, right: 80 },
    children: [new Paragraph({ spacing: { after: 0 }, children: [new TextRun({ text: content, bold: head, size: 17 })] })] });
  return new Table({ width: { size: W, type: WidthType.DXA }, columnWidths: widths,
    rows: [new TableRow({ tableHeader: true, children: header.map((s, i) => cell(s, widths[i], true)) }),
      ...rows.map(r => new TableRow({ cantSplit: true, children: r.map((s, i) => cell(s, widths[i], false)) }))] });
}

const img = fs.readFileSync('core_architecture.png');
const imgW = 630, imgH = Math.round(imgW * img.readUInt32BE(20) / img.readUInt32BE(16));

const doc = new Document({
  creator: "Team", title: "Deliverable 2 - Architecture Review",
  styles: { default: { document: { run: { font: "Arial", size: 19 } } },
    paragraphStyles: [
      { id: "Heading1", name: "Heading 1", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { size: 24, bold: true, font: "Arial", color: "1F4E8C" }, paragraph: { spacing: { before: 180, after: 70 }, outlineLevel: 0, keepNext: true } },
      { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { size: 20, bold: true, font: "Arial" }, paragraph: { spacing: { before: 110, after: 50 }, outlineLevel: 1, keepNext: true } }] },
  numbering: { config: [{ reference: "bul", levels: [{ level: 0, format: LevelFormat.BULLET, text: "•",
    alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 360, hanging: 220 } } } }] }] },
  sections: [{
    properties: { page: { size: { width: 11906, height: 16838 }, margin: { top: 992, bottom: 992, left: 992, right: 992, footer: 450 } } },
    footers: { default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.CENTER,
      children: [new TextRun({ text: "Big Data Processing and Applications 2026-2027 – Deliverable 2 – page ", size: 16, color: "777777" }),
        new TextRun({ children: [PageNumber.CURRENT], size: 16, color: "777777" })] })] }) },
    children: [
      new Paragraph({ spacing: { after: 20 }, children: [new TextRun({ text: "Deliverable 2: Architecture Review", size: 32, bold: true, color: "1F4E8C" })] }),
      new Paragraph({ spacing: { after: 20 }, children: [new TextRun({ text: "Financial Market Intelligence: A Real-Time and Historical Big Data Analytics Platform", size: 20, bold: true })] }),
      new Paragraph({ spacing: { after: 100 }, border: { bottom: { style: BorderStyle.SINGLE, size: 8, color: "1F4E8C", space: 4 } },
        children: [new TextRun({ text: "Big Data Processing and Applications  |  Semester 2026-2027", size: 16, color: "444444" })] }),

      // ---------------------------------------------------------------- 1
      h1("1. Project context and design objectives"),
      p("Financial markets generate historical price and volume records as well as continuously arriving observations. Our platform integrates both, showing historical risk analytics next to near-real-time market activity; the goal is a reproducible end-to-end Big Data system, not price prediction. The demonstration uses five years of daily OHLCV bars for ten US large-cap stocks and ETFs (AAPL, MSFT, GOOGL, AMZN, NVDA, META, TSLA, JPM, XOM, SPY; 12,540 rows), downloaded once with yfinance and saved as Parquet, and replayed to Kafka at a configurable rate. This stream is labelled as replayed historical data, not a live exchange feed."),
      p("Design priorities: (1) separate batch and speed paths; (2) durable raw storage; (3) one definition per metric; (4) visible event and processing times; (5) measurable throughput, latency and recovery; (6) local deployment with free tools."),

      // ---------------------------------------------------------------- 2
      h1("2. Refined architecture"),
      h2("2.1 Component diagram"),
      p("Figure 1 refines the Deliverable 1 diagram for the core scope. Blue: batch path; orange: streaming path. Optional sources are described in 2.2."),
      new Paragraph({ alignment: AlignmentType.CENTER, spacing: { before: 40, after: 20 }, keepNext: true, children: [new ImageRun({ type: "png", data: img,
        transformation: { width: imgW, height: imgH }, altText: { title: "Architecture", description: "Core-scope architecture diagram", name: "core" } })] }),
      new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 60 }, children: [new TextRun({ text: "Figure 1. Logical architecture (core scope; optional sources omitted).", italics: true, size: 16, color: "555555" })] }),

      h2("2.2 Data sources and ingestion"),
      table([2300, 3800, 3821], ["Source", "Properties", "Role"], [
        ["Historical OHLCV", "Yahoo Finance via yfinance; 10 assets, 5 years, daily bars; saved locally as Parquet", "Input of the replay producer; works offline after the first download"],
        ["Market replay stream", "Python producer; configurable events per second; original market timestamps preserved", "Required (simulated) streaming source → Kafka market-events"],
        ["Delayed 1-minute feed (optional)", "Yahoo intraday bars polled every 60 s; unofficial, about 15 minutes delayed", "Own topic, streaming instance and Redis database; never mixed with daily bars"],
        ["SEC EDGAR (optional)", "Company financials; rate limits and User-Agent respected", "Enrichment only after the core pipeline works"]]),
      p("The download normalises column names, converts timestamps to UTC (daily bars at 21:00 UTC, after the US close) and drops invalid or duplicate rows. The producer replays the snapshot in a deterministic order. The archiver (a Kafka consumer group) and the streaming job (offsets in its own checkpoint) read market-events independently, so both receive every event.", { spacing: { before: 80, after: 80 } }),

      h2("2.3 Canonical event contract"),
      table([2100, 1700, 6121], ["Field", "Type", "Meaning / check"], [
        ["event_id", "string", "Stable ID per observation (e.g. hist-AAPL-20260109T210000Z); used for de-duplication"],
        ["symbol", "string", "Non-empty ticker; also the Kafka message key"],
        ["event_timestamp", "ISO-8601, UTC", "Original market observation time; used for windows"],
        ["ingestion_timestamp", "ISO-8601, UTC", "When the producer published the event; used for latency, never for windows"],
        ["source / event_type", "string", "historical_replay, synthetic_replay (offline sample) or yahoo_intraday_delayed / price_bar (an OHLCV bar, not a trade)"],
        ["price / volume", "number", "Close price, positive and finite / bar volume, zero or positive; open, high, low kept in the archive"]]),
      p("Bars of different intervals are separated by topic and source, and the JSON Schema is versioned in the repository. Validation checks required fields and types, UTC timestamps, a positive price and a non-negative volume; invalid events are counted, logged and sent to the dead-letter topic with the reasons.", { spacing: { before: 80, after: 80 } }),

      h2("2.4 Kafka, storage and consumer boundaries"),
      table([2600, 7321], ["Component / dataset", "Implementation detail"], [
        ["Kafka market-events", "Daily replay events; key = symbol; 3 partitions; replication factor 1 (single local broker); 7-day retention"],
        ["Kafka market-events-invalid", "Dead-letter records: original payload and rejection reasons"],
        ["Kafka market-events-live (optional)", "Delayed 1-minute bars, with their own dead-letter topic and streaming instance"],
        ["Local snapshot", "data/input/historical_daily.parquet: the reproducible input of every replay"],
        ["MinIO raw/", "Immutable archive of consumed events, Parquet partitioned by event_date; file names include the archiver session and offset range, so files are never overwritten"],
        ["MinIO processed/", "Batch outputs per run under dataset=<name>/run_id=<id>/; _latest.json, written last, points readers to the newest complete run"],
        ["Redis", "DB 0 (replay) and DB 1 (delayed feed): latest metrics and alerts per symbol (24 h expiry), recent price series, heartbeat and counters"],
        ["Checkpoints", "Persistent volume holding Kafka offsets and per-symbol state for each streaming instance"]]),
      p("Delivery is at-least-once, with duplicates handled explicitly: the producer uses acks=all with retries; the archiver commits offsets only after a file is written and the batch job removes remaining duplicates by event_id; the streaming job restores offsets and state together from its checkpoint, ignores events at or before a symbol’s last processed time and writes idempotently to Redis.", { spacing: { before: 80, after: 80 } }),

      h2("2.5 Batch, streaming and dashboard outputs"),
      table([1900, 4900, 3121], ["Path", "Processing", "Output / consumer"], [
        ["Batch (PySpark)", "De-duplication; daily close per symbol; daily returns; rolling volatility; maximum drawdown; pairwise Pearson correlations; per-asset risk summary", "Versioned Parquet in MinIO processed/; historical tab"],
        ["Streaming (Spark Structured Streaming)", "Parse and validate; per-symbol event-time windows (price change, volume, bar count); volume-anomaly rule", "Latest metrics, series and alerts in Redis; live tab"],
        ["Monitoring", "Producer and processing rates; invalid-message count; ingestion-to-Redis latency; heartbeat age", "Redis health data; dashboard status panel; experiment logs"]]),
      p([b("Batch definitions. "), t("Daily return rₜ = closeₜ / closeₜ₋₁ − 1, only between consecutive observed trading days (nothing is forward-filled; invalid prices are excluded). Rolling volatility = sample standard deviation of the last 20 daily returns, reported once at least 10 exist; the risk summary also gives annualised volatility = standard deviation of all daily returns × √252. Drawdown = closeₜ / running maximum − 1; maximum drawdown is its minimum. Correlations use returns on shared dates and need at least 20 overlapping observations.")], { spacing: { before: 80, after: 80 } }),
      p([b("Stream semantics. "), t("Records are keyed by symbol and windowed by the original event_timestamp: 7-day tumbling windows for daily bars, 30-minute windows for 1-minute bars. A bar is anomalous when its volume exceeds 3× the mean of the previous 20 bars of the same symbol (current bar excluded), once at least 10 baseline bars exist. Instead of a watermark, the per-symbol state ignores events older than the last processed one; Kafka keying keeps each symbol in order. The dashboard\u2019s two labelled views (Redis \u201cLive metrics\u201d with a replay/delayed-feed selector, and \u201cHistorical analytics\u201d from processed Parquet) show the original event time and the latest pipeline update.")]),

      // ---------------------------------------------------------------- 3
      h1("3. Technology selection and justification"),
      table([2300, 4000, 3621], ["Technology", "Justification", "Trade-off / alternative"], [
        ["Apache Kafka 3.8.1 (KRaft)", "Partitioned event transport; decouples producer, archiver and stream processor; repeatable replay through retained offsets", "Extra infrastructure for a small dataset; a Python queue would not show replay or decoupling"],
        ["MinIO + Parquet", "Local S3-compatible object store; durable raw and processed datasets; columnar files suit analytical scans", "Not for fast per-symbol lookups (Redis); official images discontinued, a legacy build is pinned"],
        ["Apache Spark 3.5.3 (PySpark)", "DataFrame and window operations for the batch metrics; scales out by adding executors", "Higher start-up overhead than pandas on this small dataset"],
        ["Spark Structured Streaming", "Kafka integration, event-time processing and checkpoints; same engine and language as the batch layer", "Stateful streaming adds complexity; Flink or Kafka Streams would add a second engine"],
        ["Redis 7.4", "Low-latency lookups for latest metrics, alerts and monitoring values", "Not the system of record; its contents can be rebuilt from Kafka and MinIO"],
        ["Streamlit", "Interactive Python charts and status panels without a separate front end", "Less flexible than a custom web app; sufficient here"],
        ["Docker Compose (on Colima)", "Reproducible laptop setup: health checks, persistent volumes, one start command", "A single machine cannot show multi-node fault tolerance"]]),
      p("All tools are free and open source; versions are pinned (Spark 3.5.3 / Scala 2.12 with spark-sql-kafka-0-10_2.12:3.5.3 and hadoop-aws 3.3.4) and start-up and teardown are documented.", { spacing: { before: 80, after: 80 } }),

      // ---------------------------------------------------------------- 4
      h1("4. Implementation plan"),
      p("Owners use the Deliverable 1 roles: Infra (infrastructure and ingestion), Batch (data lake and batch), Stream (streaming and speed layer), Analytics (analytics and dashboard), Docs (documentation and coordination)."),
      h2("4.1 Milestones and dependencies"),
      table([1300, 6400, 2221], ["Period", "Deliverable / acceptance outcome", "Responsible"], [
        ["Weeks 5–6", "Freeze the architecture, event contract, topic names, metric definitions, dashboard mock-up and risk register", "All; Docs coordinates"],
        ["Weeks 6–7", "Docker Compose services with health checks; historical snapshot; Kafka topics; replay producer with validation and dead-letter routing", "Infra"],
        ["Weeks 7–8", "Raw archive in MinIO; PySpark batch analytics tested against hand-computed values", "Batch, Analytics"],
        ["Weeks 8–10", "Streaming job with checkpoints; Redis storage; dashboard reading both paths", "Stream, Analytics"],
        ["Weeks 10–11", "Integration, malformed-event tests, restart recovery, first measurements; optional delayed feed", "Infra, Batch, Stream"],
        ["Weeks 11–12", "Progress demonstration: implemented components, current functionality, preliminary analytics", "All"],
        ["Weeks 13–14", "Final tests, repeated experiments, deployment guide, report, repository and presentation", "Docs; all"]]),
      h2("4.2 Minimum acceptance checks"),
      p("Cold start from the documented commands without any paid account; a replay reaches both the archive and the streaming job, and malformed events appear only in the dead-letter topic; hand-calculated returns, rolling volatility and drawdown match the Spark outputs within a documented tolerance; both dashboard views show data origin and update time; a restarted streaming job resumes without lost results; throughput and latency are measured at several replay rates."),

      // ---------------------------------------------------------------- 5
      h1("5. Project risks and mitigation"),
      table([3600, 1500, 4821], ["Risk", "Likelihood / impact", "Mitigation (owner)"], [
        ["Memory and CPU pressure from all services on one laptop", "High / high", "Fixed VM size, Spark in local mode, bounded replay rate, measured resource use (Infra, Stream)"],
        ["yfinance changes or rate limits", "Medium / high", "Downloaded snapshot reused offline; synthetic sample; pinned yfinance version (Infra, Analytics)"],
        ["Confusing historical event time with processing time", "High / high", "Separate event and ingestion timestamps, labelled views, UTC everywhere (Stream, Analytics)"],
        ["Duplicates, bad payloads or schema mismatches", "Medium / high", "Stable event_id, JSON Schema validation, dead-letter topic, de-duplication tests (Infra, Batch)"],
        ["Incorrect or inconsistent financial indicators", "Medium / high", "One shared definition per metric, hand-computed test fixtures (Analytics, Batch)"],
        ["Integration or recovery faults", "Medium / high", "Contracts fixed early, checkpoints on a persistent volume, end-to-end and restart tests (Infra, Stream)"],
        ["A pinned image disappears (MinIO stopped publishing official images)", "Medium / medium", "Pinned versions; only the S3 API is used, so another S3-compatible store needs only configuration (Infra)"],
        ["Weak scalability evidence with 12.5k records", "High / medium", "Adjustable replay rates and repeated load tests; report measurements, not scale claims (Stream)"]]),

      // ---------------------------------------------------------------- 6
    ] }],
});
Packer.toBuffer(doc).then(buf => { fs.writeFileSync('Deliverable2_Architecture_Review.docx', buf); console.log('ok'); });
