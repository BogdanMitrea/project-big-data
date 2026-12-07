const fs = require('fs');
const { Document, Packer, Paragraph, TextRun, HeadingLevel, Table, TableRow, TableCell, WidthType, ShadingType,
  AlignmentType, ImageRun, LevelFormat, BorderStyle, Footer, PageNumber } = require('docx');

const W = 9638; // A4 with 2cm margins (11906 - 2*1134 = 9638)
const border = { style: BorderStyle.SINGLE, size: 4, color: "BFBFBF" };
const borders = { top: border, bottom: border, left: border, right: border };
const p = (text, o = {}) => new Paragraph({ spacing: { after: 120 }, ...o,
  children: Array.isArray(text) ? text : [new TextRun(text)] });
const t = (s) => new TextRun(s);
const b = (t) => new TextRun({ text: t, bold: true });
const h1 = (t) => new Paragraph({ heading: HeadingLevel.HEADING_1, children: [new TextRun(t)] });
const h2 = (t) => new Paragraph({ heading: HeadingLevel.HEADING_2, children: [new TextRun(t)] });
const bullet = (parts) => new Paragraph({ numbering: { reference: "bul", level: 0 }, spacing: { after: 60 },
  children: Array.isArray(parts) ? parts : [new TextRun(parts)] });

function table(widths, header, rows) {
  const cell = (content, w, head) => new TableCell({ borders, width: { size: w, type: WidthType.DXA },
    shading: head ? { fill: "E8EEF7", type: ShadingType.CLEAR, color: "auto" } : undefined,
    margins: { top: 70, bottom: 70, left: 100, right: 100 },
    children: (Array.isArray(content) ? content : [content]).map(c => new Paragraph({ spacing: { after: 40 },
      children: [new TextRun({ text: c, bold: head, size: 19 })] })) });
  return new Table({ width: { size: W, type: WidthType.DXA }, columnWidths: widths,
    rows: [new TableRow({ tableHeader: true, children: header.map((t, i) => cell(t, widths[i], true)) }),
      ...rows.map(r => new TableRow({ cantSplit: true, children: r.map((t, i) => cell(t, widths[i], false)) }))] });
}

const img = fs.readFileSync('architecture_diagram.png');
const imgW = 640, imgH = Math.round(560 * img.readUInt32BE(20) / img.readUInt32BE(16));

const doc = new Document({
  creator: "Team", title: "Deliverable 1 - Project Proposal",
  styles: { default: { document: { run: { font: "Arial", size: 22 } } },
    paragraphStyles: [
      { id: "Heading1", name: "Heading 1", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { size: 30, bold: true, font: "Arial", color: "1F4E8C" }, paragraph: { spacing: { before: 280, after: 120 }, outlineLevel: 0, keepNext: true } },
      { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { size: 24, bold: true, font: "Arial" }, paragraph: { spacing: { before: 180, after: 80 }, outlineLevel: 1 } } ] },
  numbering: { config: [{ reference: "bul", levels: [{ level: 0, format: LevelFormat.BULLET, text: "•",
    alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 540, hanging: 270 } } } }] }] },
  sections: [{
    properties: { page: { size: { width: 11906, height: 16838 }, margin: { top: 1134, bottom: 1134, left: 1134, right: 1134 } } },
    footers: { default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.CENTER,
      children: [new TextRun({ text: "Big Data Processing and Applications 2026-2027 – Deliverable 1 – page ", size: 18, color: "777777" }),
        new TextRun({ children: [PageNumber.CURRENT], size: 18, color: "777777" })] })] }) },
    children: [
      new Paragraph({ spacing: { after: 60 }, children: [new TextRun({ text: "Big Data Processing and Applications \u2013 Semester Project 2026-2027", size: 22, color: "666666" })] }),
      new Paragraph({ spacing: { after: 200 }, border: { bottom: { style: BorderStyle.SINGLE, size: 8, color: "1F4E8C", space: 6 } },
        children: [new TextRun({ text: "Deliverable 1: Project Proposal", size: 40, bold: true, color: "1F4E8C" })] }),

      h1("1. Project title"),
      p([b("Financial Market Intelligence: A Real-Time and Historical Big Data Analytics Platform")]),

      h1("2. Problem statement"),
      p("Financial markets produce large historical archives of prices and volumes and, at the same time, a continuous stream of new observations. Analysts need both: history answers how risky an asset has been and which assets move together; fresh data answers whether something unusual is happening now. These needs are usually served by separate tools, which leads to inconsistent metric definitions, results that cannot be reproduced and dashboards that do not show how fresh their numbers are. We will build one platform that collects market data from heterogeneous sources, stores it durably, processes history in batch and new events in near real time, and shows both, clearly separated and time-stamped, in one dashboard. The goal is a coherent end-to-end Big Data architecture, not a prediction model."),

      h1("3. Motivation and expected impact"),
      p("Market data combines continuous, high-velocity events with an ever-growing archive, and the two need different treatment: the live view needs low-latency reads, the historical analysis needs full scans. We therefore use a batch path and a speed path over partitioned, scalable components (Kafka, Parquet in a data lake, Spark). The demonstration dataset is deliberately small (about 12,500 daily bars for 10 symbols) so results stay reproducible; we will measure how the pipeline behaves as the workload grows rather than assert it. The expected result is a documented reference pipeline that runs on one laptop with free tools, with consistent analytics shared by batch and streaming code and measured evidence of throughput, latency and recovery."),

      h1("4. Data sources"),
      p("Two required heterogeneous sources (one streaming) and two optional ones; none needs a paid subscription or account."),
      table([2100, 3300, 4238],
        ["Source", "Type / access", "Content and role"],
        [["Historical market data", "Public data via the yfinance library (Yahoo Finance); downloaded once, saved as Parquet", "Daily OHLCV for 10 US large-cap stocks and ETFs over 5 years; batch source and input of the replay"],
         ["Market event stream", "Streaming, realistically simulated: historical bars replayed to Kafka at a configurable rate", "Canonical JSON events; original event time kept separate from ingestion time; not presented as live data"],
         ["Delayed live data (optional)", "Streaming, real: Yahoo Finance 1-minute bars polled every 60 s (~15 min delay)", "Real data for the demo during US trading hours, on its own topic and streaming instance"],
         ["Company data (optional)", "Public API (SEC EDGAR)", "Revenue, net income, total assets per fiscal period; added only after the core pipeline works"]]),
      p("Every event is validated; invalid records are counted, logged and sent to a dead-letter topic.", { spacing: { before: 80, after: 120 } }),

      h1("5. Preliminary architecture"),
      new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 40 }, keepNext: true, children: [new ImageRun({ type: "png", data: img,
        transformation: { width: imgW, height: imgH }, altText: { title: "Architecture", description: "Preliminary architecture diagram", name: "architecture" } })] }),
      new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 120 }, children: [new TextRun({ text: "Figure 1. Preliminary architecture: shared ingestion, then independent batch (blue) and speed (orange) paths merged in the dashboard.", italics: true, size: 18, color: "555555" })] }),
      p("Layers: Apache Kafka (ingestion), MinIO with Parquet (batch storage), Redis (speed storage), Apache Spark / PySpark (batch processing), Spark Structured Streaming (real-time processing) and Streamlit (serving and visualisation), all run locally with Docker Compose. The archive consumer and the streaming job read the same topic independently."),
      p([b("Analytics. "), t("Batch: daily returns, rolling volatility, maximum drawdown and pairwise return correlations. Streaming: price change and volume per event-time window, and a configurable volume-anomaly rule that compares each bar with the same symbol\u2019s recent baseline. Monitoring: throughput, latency and data freshness on the dashboard. Machine learning is out of scope.")]),

      h1("6. Team composition and responsibilities"),
      p("The team has five members, each leading one area of the system; every member works hands-on with the data and code of their area:"),
      table([2700, 6938],
        ["Role", "Responsibilities"],
        [["Infrastructure and ingestion lead", "Docker Compose environment, configuration and health checks; Kafka topics and replay producer; delayed live feed; dead-letter routing"],
         ["Data lake and batch lead", "Raw archive in MinIO (Parquet, partitioning); PySpark batch analytics; versioned batch outputs; batch scaling experiments"],
         ["Streaming and speed-layer lead", "Spark Structured Streaming job (event-time windows, anomaly rule); checkpoints and restart recovery; Redis storage; throughput, latency and recovery experiments"],
         ["Analytics and dashboard lead", "Metric definitions and thresholds; test cases with hand-computed expected values; Streamlit dashboard (live and historical views); interpretation of results"],
         ["Data quality and documentation lead", "Historical data download, cleaning and the saved snapshot; event validation rules and data-quality checks on archived and processed data; data dictionary and deployment guide; project plan, report and slides"]]),
    ] }],
});
Packer.toBuffer(doc).then(buf => { fs.writeFileSync('Deliverable1_Project_Proposal.docx', buf); console.log('ok'); });
