//! In-memory Prometheus registry synchronized on every observation.
//!
//! Design notes:
//! * One private [`Registry`] per process (never the global default) so tests
//!   and embedding apps stay isolated.
//! * [`std::sync::RwLock`] guards only collector **creation**; steady-state
//!   updates are lock-free atomics inside the `prometheus` crate. The read
//!   guard is dropped before observing.
//! * Same-name / different-label-keys is rejected with a `tracing::warn!`
//!   (Prometheus requires consistent label names per metric). Label *order*
//!   may differ between call sites.
//! * Nothing here panics on bad input: an unusable sample is dropped.

#[cfg(feature = "prometheus-exporter")]
use std::collections::HashMap;
#[cfg(feature = "prometheus-exporter")]
use std::sync::RwLock;

#[cfg(feature = "prometheus-exporter")]
use prometheus::{
    Counter, CounterVec, Encoder, GaugeVec, HistogramOpts, HistogramVec, Opts, Registry,
    TextEncoder,
    core::{Collector, MetricVec, MetricVecBuilder},
};

#[cfg(feature = "prometheus-exporter")]
use crate::{
    error::{Error, Result},
    types::MetricEntry,
};

/// A registered collector plus the label names it was created with.
#[cfg(feature = "prometheus-exporter")]
#[derive(Debug, Clone)]
struct Registered<V> {
    vec: V,
    label_names: std::sync::Arc<[String]>,
}

#[cfg(feature = "prometheus-exporter")]
type Collectors<V> = RwLock<HashMap<String, Registered<V>>>;

/// Thread-safe Prometheus registry wrapper.
#[cfg(feature = "prometheus-exporter")]
#[derive(Debug)]
pub struct PromRegistry {
    registry: Registry,
    counters: Collectors<CounterVec>,
    gauges: Collectors<GaugeVec>,
    histograms: Collectors<HistogramVec>,
    dropped_total: Counter,
    default_buckets: Vec<f64>,
}

#[cfg(feature = "prometheus-exporter")]
impl PromRegistry {
    /// Create a registry with the given default histogram buckets.
    pub fn new(default_buckets: Vec<f64>) -> Result<Self> {
        let registry = Registry::new();
        let dropped_opts = Opts::new(
            "tonggeret_dropped_total",
            "Total metric samples dropped because the Fjall channel was full",
        );
        let dropped_total =
            Counter::with_opts(dropped_opts).map_err(|e| Error::Prometheus(e.to_string()))?;
        registry
            .register(Box::new(dropped_total.clone()))
            .map_err(|e| Error::Prometheus(e.to_string()))?;
        Ok(Self {
            registry,
            counters: RwLock::new(HashMap::new()),
            gauges: RwLock::new(HashMap::new()),
            histograms: RwLock::new(HashMap::new()),
            dropped_total,
            default_buckets,
        })
    }

    /// Record one observation into the matching collector (creating it lazily).
    pub fn update(&self, entry: &MetricEntry) {
        match entry.metric_type {
            crate::types::MetricType::Counter => self.observe_counter(entry),
            crate::types::MetricType::Gauge => self.observe_gauge(entry),
            crate::types::MetricType::Histogram => self.observe_histogram(entry),
        }
    }

    /// Increment the internal drop counter (channel full / closed).
    pub fn inc_dropped(&self) {
        self.dropped_total.inc();
    }

    /// Render the registry in Prometheus text exposition format.
    pub fn gather_text(&self) -> Result<String> {
        let families = self.registry.gather();
        let encoder = TextEncoder::new();
        let mut buf = Vec::new();
        encoder
            .encode(&families, &mut buf)
            .map_err(|e| Error::Prometheus(e.to_string()))?;
        String::from_utf8(buf).map_err(|e| Error::Prometheus(e.to_string()))
    }

    /// Expose the underlying registry for advanced users (custom collectors).
    #[must_use]
    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    // -- internals ---------------------------------------------------------

    fn observe_counter(&self, entry: &MetricEntry) {
        // The `prometheus` crate asserts on negative increments, and a
        // NaN/infinite one would corrupt the total for good.
        if !entry.value.is_finite() || entry.value < 0.0 {
            tracing::warn!(
                metric = entry.name,
                value = entry.value,
                "counter increment must be finite and non-negative; sample dropped"
            );
            return;
        }
        let metric = self.metric(&self.counters, entry, |opts, names| {
            CounterVec::new(opts, names)
        });
        if let Some(m) = metric {
            m.inc_by(entry.value);
        }
    }

    fn observe_gauge(&self, entry: &MetricEntry) {
        let metric = self.metric(&self.gauges, entry, |opts, names| {
            GaugeVec::new(opts, names)
        });
        if let Some(m) = metric {
            m.set(entry.value);
        }
    }

    fn observe_histogram(&self, entry: &MetricEntry) {
        let metric = self.metric(&self.histograms, entry, |opts, names| {
            let opts = HistogramOpts::from(opts).buckets(self.default_buckets.clone());
            HistogramVec::new(opts, names)
        });
        if let Some(m) = metric {
            m.observe(entry.value);
        }
    }

    /// Resolve the child metric for `entry`, registering the collector on
    /// first use. `None` (after a warning) when the sample cannot be recorded.
    fn metric<B>(
        &self,
        collectors: &Collectors<MetricVec<B>>,
        entry: &MetricEntry,
        create: impl FnOnce(Opts, &[&str]) -> prometheus::Result<MetricVec<B>>,
    ) -> Option<B::M>
    where
        B: MetricVecBuilder,
        MetricVec<B>: Collector + Clone + 'static,
    {
        let name = entry.name.as_str();
        // Fast path: read lock only, released before observing.
        let existing = collectors.read().ok()?.get(name).cloned();
        let registered = match existing {
            Some(r) => r,
            None => self.register(collectors, entry, create)?,
        };
        let Some(values) = values_in_order(&registered.label_names, &entry.labels) else {
            tracing::warn!(
                metric = name,
                expected = ?registered.label_names,
                "label key mismatch; sample dropped (use the same keys at every call site)"
            );
            return None;
        };
        registered
            .vec
            .get_metric_with_label_values(&values)
            .map_err(|e| tracing::warn!(metric = name, error = %e, "sample dropped"))
            .ok()
    }

    /// Create + register a collector named after `entry`, unless another
    /// thread got there first.
    fn register<V: Collector + Clone + 'static>(
        &self,
        collectors: &Collectors<V>,
        entry: &MetricEntry,
        create: impl FnOnce(Opts, &[&str]) -> prometheus::Result<V>,
    ) -> Option<Registered<V>> {
        let name = entry.name.as_str();
        let mut map = collectors.write().ok()?;
        if let Some(r) = map.get(name) {
            return Some(r.clone());
        }
        let names: Vec<&str> = entry.labels.iter().map(|(k, _)| k.as_str()).collect();
        let opts = Opts::new(name, format!("tonggeret {} {name}", entry.metric_type));
        let vec = create(opts, &names)
            .and_then(|v| self.registry.register(Box::new(v.clone())).map(|()| v))
            .map_err(|e| tracing::warn!(metric = name, error = %e, "metric registration failed"))
            .ok()?;
        let registered = Registered {
            vec,
            label_names: names.into_iter().map(str::to_owned).collect(),
        };
        map.insert(name.to_owned(), registered.clone());
        Some(registered)
    }
}

/// Label values arranged in the registered name order, or `None` when the
/// keys differ.
#[cfg(feature = "prometheus-exporter")]
fn values_in_order<'a>(names: &[String], labels: &'a [(String, String)]) -> Option<Vec<&'a str>> {
    if names.len() != labels.len() {
        return None;
    }
    names
        .iter()
        .map(|name| {
            labels
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        })
        .collect()
}

#[cfg(all(test, feature = "prometheus-exporter"))]
mod tests {
    use super::*;
    use crate::types::MetricType;

    #[test]
    fn counter_gauge_histogram_roundtrip() {
        let reg = PromRegistry::new(vec![1.0, 5.0, 10.0]).unwrap();
        reg.update(&MetricEntry::new(
            "test_counter_total",
            2.0,
            MetricType::Counter,
            vec![],
        ));
        reg.update(&MetricEntry::new(
            "test_gauge",
            7.5,
            MetricType::Gauge,
            vec![("role".to_string(), "web".to_string())],
        ));
        reg.update(&MetricEntry::new(
            "test_hist",
            3.0,
            MetricType::Histogram,
            vec![],
        ));
        let text = reg.gather_text().unwrap();
        assert!(text.contains("test_counter_total"));
        assert!(text.contains("test_gauge"));
        assert!(text.contains("test_hist"));
    }

    fn labels(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn mismatched_labels_are_dropped_without_panicking() {
        for kind in [
            MetricType::Counter,
            MetricType::Gauge,
            MetricType::Histogram,
        ] {
            let reg = PromRegistry::new(vec![1.0]).unwrap();
            reg.update(&MetricEntry::new("m", 1.0, kind, labels(&[("a", "first")])));
            reg.update(&MetricEntry::new("m", 1.0, kind, vec![]));
            reg.update(&MetricEntry::new("m", 1.0, kind, labels(&[("b", "wrong")])));
            let text = reg.gather_text().unwrap();
            assert!(text.contains(r#"a="first""#), "{text}");
            assert!(!text.contains("wrong"), "{text}");
        }
    }

    #[test]
    fn label_order_does_not_matter() {
        let reg = PromRegistry::new(vec![1.0]).unwrap();
        for pairs in [[("a", "1"), ("b", "2")], [("b", "2"), ("a", "1")]] {
            reg.update(&MetricEntry::new(
                "m",
                1.0,
                MetricType::Counter,
                labels(&pairs),
            ));
        }
        let text = reg.gather_text().unwrap();
        assert!(text.contains(r#"m{a="1",b="2"} 2"#), "{text}");
    }

    #[test]
    fn invalid_counter_increments_are_dropped() {
        let reg = PromRegistry::new(vec![1.0]).unwrap();
        for value in [2.0, -1.0, f64::NAN, f64::INFINITY] {
            reg.update(&MetricEntry::new("m", value, MetricType::Counter, vec![]));
        }
        assert!(reg.gather_text().unwrap().contains("\nm 2\n"));
    }
}
