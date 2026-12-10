// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Run-results exporter.
//!
//! [`Exporter::new`] takes a user-given `output_dir`, creates it if needed, and owns
//! the file-layout convention for everything written there:
//!
//! - `<output_dir>/`[`TRACING_LOG_FILE`] — suite-wide tracing log; the path is
//!   surfaced via [`Exporter::tracing_log_path`] so the tracing subscriber can be
//!   pointed at it.
//! - `<output_dir>/<run>/`[`CONFIG_FILE`] — run config (serde_yaml).
//! - `<output_dir>/<run>/`[`META_FILE`] — `{ outcome, duration_secs, kind, timestamp_unix }`.
//! - `<output_dir>/<run>/metrics-{authority}.prom` — one file per replica
//!   (e.g. `metrics-A.prom`, `metrics-B.prom`). Each file is a self-contained
//!   Prometheus text exposition; consumers can `promtool check metrics` per
//!   file or merge them into their analysis layer.
//! - `<output_dir>/<run>/`[`SAMPLES_DIR`]`/<t>s/metrics-{authority}.prom` — in-run
//!   snapshots, `t` seconds into the run, in the same per-replica layout. Only written
//!   when the run was sampled (the simulator's `sample_interval_secs`).
//! - `<output_dir>/<run>/`[`DAG_FILE`] — opt-in committed sub-DAG dump (one JSON
//!   line per commit, `{"authority": …, "commit": …}`). Written by
//!   [`Exporter::write_commit_log`] from the storages embedded in [`RunResult`].
//! - `<output_dir>/<run>/`[`EVENTS_FILE`] — every replica's events (blocks built and
//!   admitted, slots decided), one JSON line each, in the order recorded. Written when the
//!   simulator's `record_events` is set.
//!
//! `<run>` is the per-run subdirectory: in single-run invocations it collapses to
//! `output_dir` itself; in multi-run suites it's the run's `name` (sanitised) or its
//! 1-based index.
//!
//! Per-file writes go through `NamedTempFile` + `persist`, so a mid-write crash leaves
//! the destination either intact (previous content / absent) or fully updated — never
//! half-written.

use std::{
    fs::File,
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use dag::{
    authority::Authority,
    events::Event,
    metrics::MetricsSnapshot,
    storage::{CommitData, Storage},
};
use eyre::{Result, WrapErr};
use replica::result::{Outcome, RunKind, RunResult};
use serde::Serialize;
use tempfile::NamedTempFile;

/// File-layout convention for `<output_dir>/<run>/`. Kept private — every artefact
/// is exposed through a dedicated accessor on [`Exporter`].
const CONFIG_FILE: &str = "config.yaml";
const META_FILE: &str = "meta.yaml";
const DAG_FILE: &str = "dag.ndjson";
const EVENTS_FILE: &str = "events.ndjson";
const SAMPLES_DIR: &str = "samples";
const TRACING_LOG_FILE: &str = "tracing.log";

#[derive(Serialize)]
struct Meta {
    outcome: Outcome,
    duration_secs: u64,
    kind: RunKind,
    /// Unix epoch seconds at the time of export. Downstream consumers render as RFC3339
    /// on their end (e.g. Python `datetime.fromtimestamp(ts, tz=timezone.utc)`).
    timestamp_unix: u64,
}

/// One NDJSON line of [`DAG_FILE`]. Field order here is the on-disk order.
#[derive(Serialize)]
struct DagRecord<'a> {
    authority: Authority,
    commit: &'a CommitData,
}

#[derive(Clone)]
pub struct Exporter {
    output_dir: PathBuf,
}

impl Exporter {
    /// Construct the exporter and ensure `output_dir` exists. Surfaces filesystem
    /// errors (e.g. permission denied) before the simulation starts.
    pub fn new(output_dir: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&output_dir)
            .wrap_err_with(|| format!("creating {}", output_dir.display()))?;
        Ok(Self { output_dir })
    }

    /// Path to the suite-wide tracing log inside the output dir.
    pub fn tracing_log_path(&self) -> PathBuf {
        self.output_dir.join(TRACING_LOG_FILE)
    }

    /// Path to the per-run committed-sub-DAG dump. Creates the per-run dir if needed.
    pub fn dag_path(&self, index: usize, total: usize, name: Option<&str>) -> Result<PathBuf> {
        Ok(self.create_run_dir(index, total, name)?.join(DAG_FILE))
    }

    /// Per-run subdirectory under `output_dir`. Single-run invocations (`total == 1`)
    /// return `output_dir` verbatim; multi-run suites return `<output_dir>/<slug>`,
    /// where the slug is `name` (sanitised) when set, else the 1-based `index`. The
    /// directory is created if it doesn't already exist.
    pub fn create_run_dir(
        &self,
        index: usize,
        total: usize,
        name: Option<&str>,
    ) -> Result<PathBuf> {
        let dir = if total == 1 {
            self.output_dir.clone()
        } else {
            let slug = name
                .map(|n| {
                    n.chars()
                        .map(|c| {
                            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                                c
                            } else {
                                '-'
                            }
                        })
                        .collect::<String>()
                })
                .unwrap_or_else(|| index.to_string());
            self.output_dir.join(slug)
        };
        std::fs::create_dir_all(&dir).wrap_err_with(|| format!("creating {}", dir.display()))?;
        Ok(dir)
    }

    /// Per-replica metrics filename inside the per-run dir. Single source of
    /// truth for the `metrics-{authority}.prom` layout — change here when the
    /// convention moves.
    fn metrics_filename(authority: Authority) -> String {
        format!("metrics-{authority}.prom")
    }

    /// Write `config.yaml`, `meta.yaml`, and one `metrics-{authority}.prom`
    /// per replica into the per-run dir resolved via
    /// [`create_run_dir`](Self::create_run_dir).
    pub fn write_run_result<C: Serialize>(
        &self,
        result: &RunResult<C>,
        index: usize,
        total: usize,
        name: Option<&str>,
    ) -> Result<()> {
        let dir = self.create_run_dir(index, total, name)?;

        Self::write_atomic(&dir, CONFIG_FILE, |writer| {
            serde_yaml::to_writer(writer, &result.config)
                .map_err(|e| std::io::Error::other(e.to_string()))
        })?;

        let meta = Meta {
            outcome: result.outcome,
            duration_secs: result.duration.as_secs(),
            kind: result.kind,
            timestamp_unix: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
        };
        Self::write_atomic(&dir, META_FILE, |writer| {
            serde_yaml::to_writer(writer, &meta).map_err(|e| std::io::Error::other(e.to_string()))
        })?;

        Self::write_metrics(&dir, &result.metrics)?;
        // A re-run replaces the whole samples tree, so no snapshot of an earlier run lingers.
        let samples_dir = dir.join(SAMPLES_DIR);
        if samples_dir.exists() {
            std::fs::remove_dir_all(&samples_dir)
                .wrap_err_with(|| format!("removing {}", samples_dir.display()))?;
        }
        for sample in &result.samples {
            let sample_dir = samples_dir.join(format!("{}s", sample.time.as_secs()));
            std::fs::create_dir_all(&sample_dir)
                .wrap_err_with(|| format!("creating {}", sample_dir.display()))?;
            Self::write_metrics(&sample_dir, &sample.metrics)?;
        }
        Ok(())
    }

    /// Write one `metrics-{authority}.prom` per replica into `dir`.
    fn write_metrics(dir: &Path, snapshots: &[MetricsSnapshot]) -> Result<()> {
        // One file per replica: each is self-contained valid Prometheus text. Combining
        // into a single file would duplicate `# HELP` / `# TYPE` blocks and yield
        // exposition that `promtool` rejects.
        for (i, snapshot) in snapshots.iter().enumerate() {
            let filename = Self::metrics_filename(Authority::from(i));
            Self::write_atomic(dir, &filename, |writer| {
                writer.write_all(snapshot.to_prometheus_text().as_bytes())
            })?;
        }
        Ok(())
    }

    /// Stream every committed sub-DAG to `<output_dir>/<run>/dag.ndjson`, one
    /// `{"authority": …, "commit": …}` line per commit. Storages are scanned end-to-end
    /// — potentially heavy on long runs, hence opt-in via `--export-dag` at the CLI.
    pub fn write_commit_log(
        &self,
        storages: &[Storage],
        index: usize,
        total: usize,
        name: Option<&str>,
    ) -> Result<()> {
        let dir = self.create_run_dir(index, total, name)?;
        Self::write_atomic(&dir, DAG_FILE, |writer| {
            for (i, storage) in storages.iter().enumerate() {
                let authority = Authority::from(i);
                for commit in storage.iter_commits() {
                    let record = DagRecord {
                        authority,
                        commit: &commit,
                    };
                    serde_json::to_writer(&mut *writer, &record).map_err(std::io::Error::other)?;
                    writeln!(writer)?;
                }
            }
            Ok(())
        })
    }

    /// Write `events`, one JSON line each, to `<output_dir>/<run>/events.ndjson`.
    pub fn write_events(
        &self,
        events: &[Event],
        index: usize,
        total: usize,
        name: Option<&str>,
    ) -> Result<()> {
        let dir = self.create_run_dir(index, total, name)?;
        Self::write_atomic(&dir, EVENTS_FILE, |writer| {
            for event in events {
                serde_json::to_writer(&mut *writer, event).map_err(std::io::Error::other)?;
                writeln!(writer)?;
            }
            Ok(())
        })
    }

    /// Write benchmark result YAML to `measurements-{key}.yaml` using the same
    /// atomic write-rename pattern as other artefacts. `key` is typically
    /// `format!("{parameters:?}")` at the call site.
    pub fn write_benchmark_result(&self, yaml: &str, key: &str) -> Result<()> {
        Self::write_atomic(&self.output_dir, &format!("measurements-{key}.yaml"), |w| {
            w.write_all(yaml.as_bytes())
        })
    }

    /// Stage `write` into a `NamedTempFile` in `dir`, then atomically rename to
    /// `dir/file_name`. A mid-write crash leaves the destination intact-or-absent —
    /// never half-written.
    fn write_atomic(
        dir: &Path,
        file_name: &str,
        write: impl FnOnce(&mut BufWriter<&File>) -> std::io::Result<()>,
    ) -> Result<()> {
        let temp = NamedTempFile::new_in(dir)
            .wrap_err_with(|| format!("creating temp file in {}", dir.display()))?;
        {
            let mut writer = BufWriter::new(temp.as_file());
            write(&mut writer).wrap_err_with(|| format!("writing {file_name}"))?;
            writer
                .flush()
                .wrap_err_with(|| format!("flushing {file_name}"))?;
        }
        let path = dir.join(file_name);
        temp.persist(&path)
            .map_err(|e| eyre::eyre!("persisting {}: {}", path.display(), e.error))?;
        Ok(())
    }
}
