//! File logging for long runs: an interval CSV and a human-readable event log,
//! both rotated at UTC midnight and flushed after every line so a crash or
//! power cut loses at most the line being written.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;

use chrono::{NaiveDate, SecondsFormat, Utc};

use crate::report::{CSV_HEADER, IntervalRow};

struct RotatingFile {
    dir: PathBuf,
    stem: String,
    ext: &'static str,
    header: Option<&'static str>,
    date: Option<NaiveDate>,
    file: Option<BufWriter<File>>,
}

impl RotatingFile {
    fn write_line(&mut self, line: &str) -> io::Result<()> {
        let today = Utc::now().date_naive();
        if self.date != Some(today) || self.file.is_none() {
            let path = self.dir.join(format!("{}-{}.{}", self.stem, today.format("%Y-%m-%d"), self.ext));
            let f = OpenOptions::new().create(true).append(true).open(&path)?;
            let empty = f.metadata()?.len() == 0;
            let mut w = BufWriter::new(f);
            if empty && let Some(h) = self.header {
                writeln!(w, "{h}")?;
            }
            self.file = Some(w);
            self.date = Some(today);
        }
        let w = self.file.as_mut().unwrap();
        writeln!(w, "{line}")?;
        w.flush()
    }
}

pub struct Logger {
    intervals: Option<RotatingFile>,
    events: Option<RotatingFile>,
    warned: bool,
}

pub fn now_utc() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

impl Logger {
    /// `role` ends up in the file names, e.g. "server" or "client".
    pub fn new(dir: Option<PathBuf>, role: &str) -> io::Result<Self> {
        let Some(dir) = dir else {
            return Ok(Self { intervals: None, events: None, warned: false });
        };
        fs::create_dir_all(&dir)?;
        let mk = |kind: &str, ext, header| RotatingFile {
            dir: dir.clone(),
            stem: format!("rustydropper-{role}-{kind}"),
            ext,
            header,
            date: None,
            file: None,
        };
        Ok(Self {
            intervals: Some(mk("intervals", "csv", Some(CSV_HEADER))),
            events: Some(mk("events", "log", None)),
            warned: false,
        })
    }

    fn report_err(&mut self, e: io::Error) {
        // Don't spam: a full disk would otherwise print every interval.
        if !self.warned {
            eprintln!("warning: log write failed: {e} (further errors suppressed)");
            self.warned = true;
        }
    }

    /// Print an event to stderr and append it to the event log.
    pub fn event(&mut self, msg: &str) {
        let line = format!("{} {msg}", now_utc());
        eprintln!("{line}");
        if let Some(f) = self.events.as_mut()
            && let Err(e) = f.write_line(&line)
        {
            self.report_err(e);
        }
    }

    /// Append a multi-line block (e.g. the summary) to the event log only.
    pub fn note_block(&mut self, text: &str) {
        let ts = now_utc();
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            if let Some(f) = self.events.as_mut()
                && let Err(e) = f.write_line(&format!("{ts} {line}"))
            {
                self.report_err(e);
                return;
            }
        }
    }

    pub fn interval(&mut self, session: u32, peer: &str, row: &IntervalRow) {
        if let Some(f) = self.intervals.as_mut()
            && let Err(e) = f.write_line(&row.csv(&now_utc(), session, peer))
        {
            self.report_err(e);
        }
    }
}
