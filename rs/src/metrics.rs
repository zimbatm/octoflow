//! Counters, gauges and histograms in the Prometheus text format. The
//! names are those of the Go services where the meaning is the same, so
//! one query compares the two by the `job` label of the scrape.

use anyhow::Result;
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::{Mutex, OnceLock};

type Labels = Vec<(&'static str, String)>;

#[derive(Default)]
struct Histogram {
    buckets: Vec<(f64, u64)>,
    sum: f64,
    count: u64,
}

#[derive(Default)]
struct Registry {
    counters: BTreeMap<(&'static str, Labels), f64>,
    gauges: BTreeMap<(&'static str, Labels), f64>,
    histograms: BTreeMap<(&'static str, Labels), Histogram>,
}

type Collector = Box<dyn Fn() + Send + Sync>;

static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
static COLLECTORS: Mutex<Vec<Collector>> = Mutex::new(Vec::new());

fn registry() -> std::sync::MutexGuard<'static, Registry> {
    REGISTRY.get_or_init(Mutex::default).lock().unwrap()
}

fn owned(labels: &[(&'static str, &str)]) -> Labels {
    labels.iter().map(|(k, v)| (*k, v.to_string())).collect()
}

pub const SECONDS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];
pub const BYTES: &[f64] = &[100.0, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8];

pub fn add(name: &'static str, labels: &[(&'static str, &str)], by: f64) {
    *registry()
        .counters
        .entry((name, owned(labels)))
        .or_default() += by;
}

pub fn inc(name: &'static str, labels: &[(&'static str, &str)]) {
    add(name, labels, 1.0);
}

pub fn set(name: &'static str, labels: &[(&'static str, &str)], value: f64) {
    registry().gauges.insert((name, owned(labels)), value);
}

pub fn observe(name: &'static str, labels: &[(&'static str, &str)], bounds: &[f64], value: f64) {
    let mut r = registry();
    let h = r
        .histograms
        .entry((name, owned(labels)))
        .or_insert_with(|| Histogram {
            buckets: bounds.iter().map(|b| (*b, 0)).collect(),
            ..Default::default()
        });
    for (bound, n) in &mut h.buckets {
        if value <= *bound {
            *n += 1;
        }
    }
    h.sum += value;
    h.count += 1;
}

/// Runs before each scrape, to set the gauges that are read from a state
/// and not counted.
pub fn collect(f: impl Fn() + Send + Sync + 'static) {
    COLLECTORS.lock().unwrap().push(Box::new(f));
}

fn series(out: &mut String, name: &str, labels: &Labels, extra: Option<(&str, &str)>, value: f64) {
    out.push_str(name);
    let all: Vec<(&str, &str)> = labels
        .iter()
        .map(|(k, v)| (*k, v.as_str()))
        .chain(extra)
        .collect();
    if !all.is_empty() {
        out.push('{');
        for (i, (k, v)) in all.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let v = v
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n");
            let _ = write!(out, "{k}=\"{v}\"");
        }
        out.push('}');
    }
    let _ = writeln!(out, " {value}");
}

/// The memory and CPU of this process, under the names that the Go
/// client library gives them, so one panel shows every unit.
fn process() {
    let field = |text: &str, n: usize| {
        text.split_whitespace()
            .nth(n)
            .and_then(|v| v.parse::<f64>().ok())
    };
    if let Some(pages) = std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|t| field(&t, 1))
    {
        set("process_resident_memory_bytes", &[], pages * 4096.0);
    }
    // after the command name, which may hold spaces: user and system time
    // are the 12th and 13th fields from there, in ticks of 1/100 s
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    if let Some(rest) = stat.rsplit_once(')').map(|p| p.1) {
        if let (Some(user), Some(system)) = (field(rest, 11), field(rest, 12)) {
            set("process_cpu_seconds_total", &[], (user + system) / 100.0);
        }
    }
}

pub fn render() -> String {
    process();
    for collector in COLLECTORS.lock().unwrap().iter() {
        collector();
    }
    let r = registry();
    let mut out = String::new();
    let kind = |out: &mut String, last: &mut &str, name: &'static str, kind: &str| {
        if *last != name {
            let _ = writeln!(out, "# TYPE {name} {kind}");
            *last = name;
        }
    };
    let mut last = "";
    for ((name, labels), value) in &r.counters {
        kind(&mut out, &mut last, name, "counter");
        series(&mut out, name, labels, None, *value);
    }
    for ((name, labels), value) in &r.gauges {
        kind(&mut out, &mut last, name, "gauge");
        series(&mut out, name, labels, None, *value);
    }
    for ((name, labels), h) in &r.histograms {
        kind(&mut out, &mut last, name, "histogram");
        for (bound, n) in &h.buckets {
            series(
                &mut out,
                &format!("{name}_bucket"),
                labels,
                Some(("le", &bound.to_string())),
                *n as f64,
            );
        }
        series(
            &mut out,
            &format!("{name}_bucket"),
            labels,
            Some(("le", "+Inf")),
            h.count as f64,
        );
        series(&mut out, &format!("{name}_sum"), labels, None, h.sum);
        series(
            &mut out,
            &format!("{name}_count"),
            labels,
            None,
            h.count as f64,
        );
    }
    out
}

/// Serves /metrics and /healthz on `addr`, apart from the public routes.
/// An empty address serves nothing.
pub async fn serve(addr: String) -> Result<()> {
    use axum::routing::get;
    if addr.is_empty() {
        return Ok(());
    }
    let app = axum::Router::new()
        .route("/metrics", get(|| async { render() }))
        .route("/healthz", get(|| async { "ok" }));
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    eprintln!("metrics: listening on {addr}");
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, app).await {
            eprintln!("metrics: {e}");
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_text_has_one_type_line_per_name_and_cumulative_buckets() {
        inc("t_requests_total", &[("status", "ok")]);
        inc("t_requests_total", &[("status", "ok")]);
        inc("t_requests_total", &[("status", "bad \"x\"")]);
        set("t_clients", &[], 3.0);
        observe("t_seconds", &[], &[0.1, 1.0], 0.05);
        observe("t_seconds", &[], &[0.1, 1.0], 0.5);
        observe("t_seconds", &[], &[0.1, 1.0], 5.0);
        let text = render();
        assert_eq!(text.matches("# TYPE t_requests_total counter").count(), 1);
        assert!(text.contains("t_requests_total{status=\"ok\"} 2\n"));
        assert!(text.contains("t_requests_total{status=\"bad \\\"x\\\"\"} 1\n"));
        assert!(text.contains("t_clients 3\n"));
        assert!(text.contains("t_seconds_bucket{le=\"0.1\"} 1\n"));
        assert!(text.contains("t_seconds_bucket{le=\"1\"} 2\n"));
        assert!(text.contains("t_seconds_bucket{le=\"+Inf\"} 3\n"));
        assert!(text.contains("t_seconds_count 3\n"));
        let rss = text
            .lines()
            .find_map(|l| l.strip_prefix("process_resident_memory_bytes "));
        assert!(rss.unwrap().parse::<f64>().unwrap() > 1e6, "{rss:?}");
        assert!(text.contains("process_cpu_seconds_total "));
    }
}
