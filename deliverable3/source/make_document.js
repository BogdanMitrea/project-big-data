// Builds Deliverable3_Progress_Demonstration.docx (run from deliverable3/; needs `npm install docx`)
const fs = require('fs');
const { Document, Packer, Paragraph, TextRun, HeadingLevel, Table, TableRow, TableCell, WidthType, ShadingType,
  AlignmentType, ImageRun, LevelFormat, BorderStyle, Footer, PageNumber } = require('docx');

const W = 9638;
const border = { style: BorderStyle.SINGLE, size: 4, color: "BFBFBF" };
const borders = { top: border, bottom: border, left: border, right: border };
const p = (text, o = {}) => new Paragraph({ spacing: { after: 120 }, ...o,
  children: Array.isArray(text) ? text : [new TextRun(text)] });
const b = (s) => new TextRun({ text: s, bold: true });
const t = (s) => new TextRun(s);
const code = (s) => new TextRun({ text: s, font: "Courier New", size: 19 });
const h1 = (s, o = {}) => new Paragraph({ heading: HeadingLevel.HEADING_1, ...o, children: [new TextRun(s)] });
const h2 = (s) => new Paragraph({ heading: HeadingLevel.HEADING_2, children: [new TextRun(s)] });
const bullet = (parts) => new Paragraph({ numbering: { reference: "bul", level: 0 }, spacing: { after: 60 },
  children: Array.isArray(parts) ? parts : [new TextRun(parts)] });
const step = (parts) => new Paragraph({ numbering: { reference: "num", level: 0 }, spacing: { after: 60 },
  children: Array.isArray(parts) ? parts : [new TextRun(parts)] });
const gap = () => p("", { spacing: { after: 40 } });

function table(widths, header, rows, shadeCol = -1, align = []) {
  const shade = { "Done": "E3F1E7", "Partly done": "FCF1DC", "In progress": "FCF1DC", "Not started": "F3F3F3", "Planned": "F3F3F3" };
  const cell = (content, w, head, ci) => new TableCell({ borders, width: { size: w, type: WidthType.DXA },
    shading: head ? { fill: "E8EEF7", type: ShadingType.CLEAR, color: "auto" }
      : (ci === shadeCol && shade[content] ? { fill: shade[content], type: ShadingType.CLEAR, color: "auto" } : undefined),
    margins: { top: 60, bottom: 60, left: 90, right: 90 },
    children: (Array.isArray(content) ? content : [content]).map(c => new Paragraph({ spacing: { after: 30 },
      alignment: !head && align[ci] === "r" ? AlignmentType.RIGHT : AlignmentType.LEFT,
      children: [new TextRun({ text: c, bold: head, size: 19 })] })) });
  return new Table({ width: { size: W, type: WidthType.DXA }, columnWidths: widths,
    rows: [new TableRow({ tableHeader: true, children: header.map((s, i) => cell(s, widths[i], true, i)) }),
      ...rows.map(r => new TableRow({ cantSplit: true, children: r.map((s, i) => cell(s, widths[i], false, i)) }))] });
}

function figure(file, caption, width = 620) {
  const buf = fs.readFileSync(file);
  const w = buf.readUInt32BE(16), h = buf.readUInt32BE(20); // PNG header
  return [new Paragraph({ alignment: AlignmentType.CENTER, spacing: { before: 80, after: 40 }, keepNext: true,
      children: [new ImageRun({ type: "png", data: buf, transformation: { width, height: Math.round(width * h / w) },
        altText: { title: caption, description: caption, name: file } })] }),
    new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 160 },
      children: [new TextRun({ text: caption, italics: true, size: 18, color: "555555" })] })];
}

const DATE = "7 December 2026";

const doc = new Document({
  creator: "Team 5", title: "Deliverable 3 - Progress Demonstration",
  styles: { default: { document: { run: { font: "Arial", size: 21 } } },
    paragraphStyles: [
      { id: "Heading1", name: "Heading 1", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { size: 30, bold: true, font: "Arial", color: "1F4E8C" }, paragraph: { spacing: { before: 260, after: 120 }, outlineLevel: 0, keepNext: true } },
      { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { size: 23, bold: true, font: "Arial" }, paragraph: { spacing: { before: 160, after: 80 }, outlineLevel: 1, keepNext: true } } ] },
  numbering: { config: [
    { reference: "bul", levels: [{ level: 0, format: LevelFormat.BULLET, text: "•", alignment: AlignmentType.LEFT,
      style: { paragraph: { indent: { left: 540, hanging: 270 } } } }] },
    { reference: "num", levels: [{ level: 0, format: LevelFormat.DECIMAL, text: "%1.", alignment: AlignmentType.LEFT,
      style: { paragraph: { indent: { left: 540, hanging: 360 } } } }] }] },
  sections: [{
    properties: { page: { size: { width: 11906, height: 16838 }, margin: { top: 1134, bottom: 1134, left: 1134, right: 1134 } } },
    footers: { default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.CENTER,
      children: [new TextRun({ text: "Big Data Processing and Applications 2026-2027 – Deliverable 3 – page ", size: 18, color: "777777" }),
        new TextRun({ children: [PageNumber.CURRENT], size: 18, color: "777777" })] })] }) },
    children: [
      new Paragraph({ spacing: { after: 60 }, children: [new TextRun({ text: "Big Data Processing and Applications – Semester Project 2026-2027", size: 22, color: "666666" })] }),
      new Paragraph({ spacing: { after: 60 }, children: [new TextRun({ text: "Deliverable 3: Progress Demonstration", size: 40, bold: true, color: "1F4E8C" })] }),
      new Paragraph({ spacing: { after: 60 }, children: [new TextRun({ text: "Financial Market Intelligence: A Real-Time and Historical Big Data Analytics Platform", size: 22, bold: true })] }),
      new Paragraph({ spacing: { after: 220 }, border: { bottom: { style: BorderStyle.SINGLE, size: 8, color: "1F4E8C", space: 6 } },
        children: [new TextRun({ text: `Team 5  |  Members: Mitrea Bogdan, Sim Robert Gabriel, Pop Alexandru, Pop Mira Iulia, Dincă Mădălina  |  ${DATE}`, size: 20, color: "444444" })] }),
      p(`This document accompanies the live demonstration. It lists what runs today, shows what the system produces, and compares progress with the plan from Deliverable 2. All screenshots, numbers and test results come from the running system on ${DATE}.`),
      p([b("Since the first progress check (29 October): "), t("a third data source (SEC EDGAR company filings), a redesigned dashboard from which the whole pipeline is operated, automatic loading and recomputation, support for Windows next to macOS and Linux, and a data-correctness fix in the batch job (section 5).")]),

      // ---------------------------------------------------------------- 1
      h1("1. Implemented pipeline components"),
      p([t("Every layer required by the brief is implemented. One command ("), code("make up"), t(", or "), code("py dev.py up"), t(" on Windows) starts everything; after that the pipeline loads its data by itself.")]),
      table([1850, 4500, 3288], ["Layer / component", "What is implemented", "Verified by"], [
        ["Data sources", ["(1) Yahoo Finance daily bars, downloaded once and saved: 10 symbols, 12 Oct 2021 – 9 Oct 2026, 12,540 bars, replayed as a stream.",
          "(2) Delayed Yahoo 1-minute bars, polled every 60 s (on/off switch in the dashboard).",
          "(3) SEC EDGAR annual 10-K figures: 54 fiscal years for 9 companies (SPY is an ETF and files none).",
          "Deterministic synthetic sample for offline use."],
          "Normalisation and validation unit tests (SEC parsing tested on sample SEC responses); live run on 4 Dec (1,200 one-minute bars)"],
        ["Ingestion: Kafka", "Replay producer with configurable rate and stable event IDs; live poller; JSON Schema validation; dead-letter topics; messages keyed by symbol. Company filings are low-volume reference data: validated against the company schema and written straight to the lake, not through Kafka", "Integration tests against a real broker"],
        ["Batch storage: MinIO", "Raw archive: Kafka consumer writing Parquet partitioned by event date, offsets committed only after a successful write. reference/ for company data; processed/ for versioned batch runs with a pointer to the latest", "Integration test; 101,370 archived rows for 12,540 distinct events (repeated replays, removed by de-duplication)"],
        ["Batch processing: PySpark", "De-duplication, daily returns, rolling volatility, maximum drawdown, pairwise correlations; company metrics: revenue growth, net margin, return on equity, P/E from the latest close. Each run versioned", "Tests against independently computed values; cross-check with pandas on the real data (equal to 6 decimals)"],
        ["Real-time: Structured Streaming", "Event-time windows, volume-anomaly rule, checkpointed state; one instance for the replay and one for the delayed feed. Can reset itself on request (clears checkpoint and results)", "Streaming integration test including restart; kill-and-restart recovery experiment"],
        ["Speed storage: Redis", "Latest metrics, recent price series, alerts and a heartbeat; idempotent writes. Also holds the job queue between dashboard and workers", "Repository and job-queue unit tests; test against real Redis"],
        ["Orchestration (new)", "Two workers run jobs requested through Redis: an ops worker (replays, SEC loads, Yahoo feed) and a batch worker (Spark). An autopilot in the ops worker loads missing company data, replays the history when the live results are empty, and reruns the batch job when new data arrives", "7 autopilot unit tests; fresh-start run on 7 Dec: reset, replay (13 s) and batch run (113 s) with no manual step"],
        ["Serving: Streamlit", "Status bar for 7 services; Live (replay or delayed feed), History and Company financials tabs; pipeline panel showing what runs; clear messages when a service is down", "Data-access tests, automated rendering, screenshots in section 2"],
        ["Deployment", "Docker Compose with 10 services, health checks and persistent volumes; one Python task runner for macOS, Linux and Windows (make is a thin wrapper)", "End-to-end acceptance test from a clean environment"]]),
      gap(),
      p([b(`Test status (${DATE}): `), t("91 tests passed on the host (2 Spark-only tests are skipped there), 100 passed inside the Spark image, and the end-to-end acceptance test passed from a clean environment in about 60 s.")]),

      // ---------------------------------------------------------------- 2
      h1("2. Current functionality"),
      p("The dashboard keeps the two layers apart: the Live tab reads only Redis (speed layer); History and Company financials read only batch results in MinIO (batch layer). Each view states its data source, units and time zone. The left panel shows what the pipeline is doing; the only decision left to the user is whether to switch on the delayed Yahoo feed."),
      ...figure("figures/live_replay.png", "Figure 1. Pipeline panel (left: company data loaded, history streamed, batch run finished), service status bar and the Live tab for the replayed daily bars."),
      ...figure("figures/live_yahoo_charts.png", "Figure 2. Delayed Yahoo feed, last two hours of the 4 December session: price and volume of one symbol (red dots mark unusual volume) and the latest alerts.", 560),
      ...figure("figures/history_performance.png", "Figure 3. History tab: summary of the latest batch run and five-year performance of selected symbols, indexed to 100 at the start.", 580),
      p("Other behaviour shown in the demonstration:"),
      bullet("Starting from empty storage, the system loads the SEC data, streams the five-year history and computes the batch analytics without any command; the History tab switches to a new run as soon as it completes."),
      bullet("Manual controls (collapsed by default) replay from scratch at a chosen rate, recompute, or reload the SEC data; original event times are kept separate from ingestion times."),
      bullet("Killing the streaming job and restarting it: it resumes from its checkpoint without losing results."),
      bullet("Records that fail schema validation in the producer go to a dead-letter topic; malformed messages that reach the stream are counted and skipped."),

      // ---------------------------------------------------------------- 3
      h1("3. Preliminary analytics"),
      h2("3.1 Five-year risk profile (batch layer)"),
      p("Computed by the Spark batch job from 1,254 trading days per symbol (12 October 2021 to 9 October 2026). Volatility is annualised from daily returns."),
      table([1500, 2000, 2200, 2000, 1938], ["Symbol", "Total return", "Annualised volatility", "Max drawdown", "Trading days"], [
        ["AAPL", "+143.9%", "28.0%", "−33.4%", "1,254"], ["AMZN", "+61.6%", "36.5%", "−55.7%", "1,254"],
        ["GOOGL", "+160.2%", "32.2%", "−44.3%", "1,254"], ["JPM", "+128.0%", "24.3%", "−38.8%", "1,254"],
        ["META", "+124.1%", "45.3%", "−74.4%", "1,254"], ["MSFT", "+90.4%", "28.2%", "−37.1%", "1,254"],
        ["NVDA", "+1,014.1%", "51.9%", "−66.3%", "1,254"], ["SPY", "+92.0%", "17.2%", "−24.5%", "1,254"],
        ["TSLA", "+42.5%", "60.0%", "−73.6%", "1,254"], ["XOM", "+228.7%", "26.5%", "−20.5%", "1,254"]], -1, ["", "r", "r", "r", "r"]),
      gap(),
      bullet([b("Return and risk go together. "), t("NVDA has by far the highest return (+1,014%) but also high volatility (51.9%) and a −66% drawdown. TSLA is the most volatile (60.0%) with a modest return.")]),
      bullet([b("Diversification shows in the index. "), t("SPY, an ETF tracking the whole market, has the lowest volatility (17.2%). XOM had the shallowest drawdown (−20.5%).")]),
      bullet([b("Correlation. "), t("Every stock except XOM is most correlated with SPY (0.59 to 0.71). XOM is almost uncorrelated with the technology stocks (0.02 to 0.07), which makes it a diversifier in this set (Figure 4).")]),
      ...figure("figures/history_correlation.png", "Figure 4. Pearson correlation of daily returns (batch layer).", 560),

      h2("3.2 Company fundamentals (batch layer, SEC EDGAR)"),
      p("Latest annual report per company, joined with the price data by the batch job. Fiscal years end in different months (Apple in September, Microsoft in June, NVIDIA in January). P/E divides the last close in the price data (9 October 2026) by the latest diluted earnings per share."),
      table([1100, 1150, 1550, 1700, 1400, 1500, 1238], ["Symbol", "Fiscal year", "Revenue ($ bn)", "Revenue growth", "Net margin", "Return on equity", "P/E"], [
        ["AAPL", "2026", "478.8", "+15.1%", "27.6%", "117.9%", "37.5"], ["AMZN", "2025", "716.9", "+12.4%", "10.8%", "18.9%", "36.6"],
        ["GOOGL", "2025", "402.8", "+15.1%", "32.8%", "31.8%", "32.5"], ["JPM", "2025", "182.4", "+2.8%", "31.3%", "15.7%", "16.6"],
        ["META", "2025", "201.0", "+22.2%", "30.1%", "27.8%", "30.6"], ["MSFT", "2026", "331.8", "+17.8%", "40.3%", "30.2%", "29.8"],
        ["NVDA", "2026", "215.9", "+65.5%", "55.6%", "76.3%", "46.8"], ["TSLA", "2025", "94.8", "−2.9%", "4.0%", "4.6%", "354.4"],
        ["XOM", "2025", "332.2", "−5.0%", "8.7%", "11.1%", "25.2"]], -1, ["", "r", "r", "r", "r", "r", "r"]),
      gap(),
      bullet([b("Price follows earnings for NVDA. "), t("Its 1,014% five-year return is backed by the fastest revenue growth (+65.5%) and the highest net margin (55.6%) in the set.")]),
      bullet([b("TSLA is priced on expectations. "), t("Revenue fell 2.9% and the net margin is 4.0%, so its P/E of 354 is about ten times that of the other technology stocks.")]),
      bullet([b("Ratios need context. "), t("Apple’s 117.9% return on equity reflects a small equity base after large share buybacks, not unusual profitability; JPM, a bank, has the lowest P/E (16.6).")]),
      ...figure("figures/company_charts.png", "Figure 5. Company financials tab: revenue and net margin over six fiscal years for the selected companies.", 560),

      h2("3.3 Live anomaly snapshots (speed layer)"),
      p("The volume rule flags a one-minute bar whose volume exceeds three times the average of the previous 20 bars of the same symbol."),
      bullet([b("29 October: "), t("2,090 one-minute bars (16:30 to 19:58 UTC), 43 alerts, 23 of them in the last hour before the US close; largest 19 times the baseline.")]),
      bullet([b("4 December: "), t("the last two hours of the session (19:00 to 20:59 UTC), 1,200 bars, 38 alerts, 30 of them in the final hour; largest 28 times the baseline (TSLA, 19:35 UTC). In the final 30-minute window every symbol was flagged.")]),
      p("Both sessions show the same pattern: the alerts mostly measure the normal end-of-day volume surge, because a trailing 20-bar average ignores time of day. A time-of-day aware baseline is still open (section 6)."),

      h2("3.4 First performance measurements"),
      p("Measured on 12 October 2026 on a 4-vCPU, 10 GB virtual machine (Apple M5 Pro host), 3 repeats each; to be repeated on the final version:"),
      bullet("Up to about 2,000 events/s the streaming job keeps up, with a median ingestion-to-Redis latency of about 0.5 s; beyond that it saturates at about 3,500 events/s and the backlog grows."),
      bullet("Adding Kafka partitions did not raise throughput on one machine (1, 3, 6 partitions: 3,326, 3,545 and 3,180 events/s)."),
      bullet("The batch job processed 1.3 million rows in 12.2 s; 2,600 rows took 4.1 s, mostly Spark start-up. A full run now takes about 2 minutes because it also reads the company data and the archive has grown to 101,370 rows."),
      bullet("After the streaming job was killed (SIGKILL) and restarted, all results were visible again within about 7 s, with no missing results, in all three runs."),

      // ---------------------------------------------------------------- 4
      h1("4. Progress against the project plan"),
      table([1000, 3800, 1500, 3338], ["Weeks", "Work package (Deliverable 2)", "Status", "Notes"], [
        ["5–6", "Repository, configuration, schemas, Docker environment, data download, offline sample", "Done", ""],
        ["7", "Kafka topics, replay producer, validation, dead-letter routing", "Done", ""],
        ["8", "Raw archive in MinIO and PySpark batch analytics", "Done", "Results verified against independent calculations; de-duplication corrected (section 5)"],
        ["9", "Streaming job, anomaly rule, checkpoints, Redis", "Done", "Recovery tested by killing the job"],
        ["10", "Streamlit dashboard", "Done", "Redesigned in weeks 11–12: pipeline operated from the dashboard"],
        ["11–12", "Integration, end-to-end test, delayed live feed, progress demonstration", "Done", "This deliverable"],
        ["11–12", "Optional in the plan: SEC EDGAR company data", "Done", "Third data source, batch metrics and its own tab"],
        ["11–12", "Not in the plan: automatic operation; Windows support", "Done", "Windows support not yet tried on a Windows PC"],
        ["13", "Experiments: throughput, latency, partitions, batch scaling, recovery", "Partly done", "First results available; to be repeated on the final version"],
        ["13–14", "Report, documentation, slides, demo rehearsal", "In progress", "Architecture, deployment, data dictionary and limitations documents updated; report, slides and rehearsal not started"],
        ["Ongoing", "Every member runs the system from a clean start and presents one stage", "Planned", "Now one command on each member’s own laptop"]], 2),
      gap(),

      // ---------------------------------------------------------------- 5
      h1("5. Issues found and fixed since 29 October"),
      bullet([b("Stale copies could win de-duplication. "), t("The batch job kept the copy of an event with the lowest Kafka offset. Offsets restart when a topic is recreated, so an old copy of an NVDA bar from an earlier test beat the current one and NVDA’s volatility showed as 218%. The newest ingestion now wins (offset only breaks ties), with a regression test; NVDA is back to 51.9%.")]),
      bullet([b("Events could be skipped after a stream reset. "), t("A reset restarts the query at the end of the topic, and events published before the new query had fixed its starting point were lost. The reset is now confirmed only after the restarted query’s first progress report.")]),
      bullet([b("Running the demo needed many terminal commands. "), t("Replays, batch runs and the live feed are now requested from the dashboard. The dashboard does not get access to Docker (a security risk); it writes requests to Redis and the two workers carry them out.")]),
      bullet([b("macOS-only tooling. "), t("Shell scripts and make were replaced by one Python task runner; line endings and file encodings are now fixed explicitly so the same repository works on Windows.")]),
      bullet([b("Empty status cards after a restart. "), t("After the stack restarted, the Live tab showed results but no latest-bar time until new events arrived. It now falls back to the newest bar among the results.")]),

      h1("6. Next steps towards the final submission"),
      bullet("Make the volume-anomaly baseline time-of-day aware (compare with the same minute of previous sessions)."),
      bullet("Repeat all experiments on the final version and report them with their configuration."),
      bullet("Run the system once on a Windows PC from a clean start."),
      bullet("Write the technical report and slides; rehearse the demonstration with every member presenting one stage."),
      bullet("Optional, if time allows: compaction of small archive files."),

      // ---------------------------------------------------------------- 7
      h1("7. Demonstration script (about 10 minutes)"),
      step([t("Start from empty storage ("), code("make reset"), t(", then "), code("make up"), t("). Show the status bar turning green and the pipeline panel loading the SEC data, streaming the history and running the batch job, with no further command.")]),
      step("Live tab, replay source: per-symbol 7-day windows and volume alerts; explain event time versus ingestion time."),
      step("Switch on the Yahoo feed and select the delayed source: current-session bars, 30-minute windows and alerts (US trading hours, 16:30–23:00 Romanian time)."),
      step("Manual controls: replay from scratch at 300 events/s and watch the live tab fill; the History tab switches to the new batch run when it finishes."),
      step("History tab: performance, risk over time, correlation, and the risk table with P/E and net margin. Company financials tab: SEC figures by fiscal year."),
      step("Open the MinIO console (localhost:9001) to show raw/ partitioned by date, reference/ and the versioned runs in processed/."),
      step([t("Kill the streaming job ("), code("docker kill market-streaming-job-1"), t("); Docker restarts it and the results come back with nothing lost.")]),
      step([t("Run the test suite ("), code("make test"), t(", about 30 s).")]),
    ] }],
});
Packer.toBuffer(doc)
  .then(buf => { fs.writeFileSync('Deliverable3_Progress_Demonstration.docx', buf); console.log('ok'); });
