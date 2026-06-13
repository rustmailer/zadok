#![allow(dead_code)]
//! # Prometheus metrics
//!
//! Exposes `/metrics` endpoint for Prometheus scraping.

use std::sync::LazyLock as Lazy;
use prometheus::{
    self, CounterVec, Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, Opts,
    Registry, TextEncoder,
};

fn reg<T: prometheus::core::Collector + Clone + 'static>(c: T) -> T {
    REGISTRY.register(Box::new(c.clone())).expect("register metric");
    c
}

pub static REGISTRY: Lazy<Registry> =
    Lazy::new(|| Registry::new_custom(Some("zadok".into()), None).unwrap());

// ── Counters ──────────────────────────────────────────────────────────────

pub static NOTIFICATIONS_RECEIVED: Lazy<CounterVec> = Lazy::new(|| {
    reg(CounterVec::new(
        Opts::new("notifications_received_total", "Inbound webhook notifications"),
        &["provider"],
    )
    .unwrap())
});

pub static MESSAGES_FETCHED: Lazy<CounterVec> = Lazy::new(|| {
    reg(CounterVec::new(
        Opts::new("messages_fetched_total", "Messages fetched from provider API"),
        &["provider"],
    )
    .unwrap())
});

pub static DISPATCHES: Lazy<IntCounterVec> = Lazy::new(|| {
    reg(IntCounterVec::new(
        Opts::new("dispatches_total", "Webhook deliveries"),
        &["provider", "status"],
    )
    .unwrap())
});

pub static DUPLICATES_SKIPPED: Lazy<CounterVec> = Lazy::new(|| {
    reg(CounterVec::new(
        Opts::new("duplicates_skipped_total", "Duplicate notifications skipped"),
        &["provider"],
    )
    .unwrap())
});

pub static TOKEN_REFRESHES: Lazy<IntCounterVec> = Lazy::new(|| {
    reg(IntCounterVec::new(
        Opts::new("token_refreshes_total", "OAuth token refresh calls"),
        &["provider", "status"],
    )
    .unwrap())
});

pub static SUBSCRIPTION_RENEWALS: Lazy<IntCounterVec> = Lazy::new(|| {
    reg(IntCounterVec::new(
        Opts::new("subscription_renewals_total", "Watch subscription renewal calls"),
        &["provider", "status"],
    )
    .unwrap())
});

pub static ERRORS: Lazy<CounterVec> = Lazy::new(|| {
    reg(CounterVec::new(
        Opts::new("errors_total", "Errors by category"),
        &["kind"],
    )
    .unwrap())
});

// ── Latency histograms ──────────────────────────────────────────────────────

pub static NOTIFICATION_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    reg(HistogramVec::new(
        HistogramOpts::new(
            "notification_duration_seconds",
            "End-to-end notification processing latency",
        )
        .buckets(vec![0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]),
        &["provider"],
    )
    .unwrap())
});

pub static FETCH_MESSAGE_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    reg(HistogramVec::new(
        HistogramOpts::new(
            "fetch_message_duration_seconds",
            "Provider API fetch latency",
        )
        .buckets(vec![0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0]),
        &["provider"],
    )
    .unwrap())
});

pub static DISPATCH_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    reg(HistogramVec::new(
        HistogramOpts::new("dispatch_duration_seconds", "Target URL delivery latency")
            .buckets(vec![0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0]),
        &["status"],
    )
    .unwrap())
});

pub static TOKEN_REFRESH_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    reg(HistogramVec::new(
        HistogramOpts::new("token_refresh_duration_seconds", "OAuth token refresh latency")
            .buckets(vec![0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0]),
        &["provider"],
    )
    .unwrap())
});

// ── Gauges ──────────────────────────────────────────────────────────────

pub static DISPATCH_QUEUE_DEPTH: Lazy<IntGauge> = Lazy::new(|| {
    reg(IntGauge::new(
        "dispatch_queue_depth",
        "Current dispatch queue depth",
    )
    .unwrap())
});

pub static ACTIVE_SUBSCRIPTIONS: Lazy<IntGauge> = Lazy::new(|| {
    reg(IntGauge::new(
        "active_subscriptions",
        "Active subscription configs",
    )
    .unwrap())
});

pub static SEEN_MESSAGES_COUNT: Lazy<IntGauge> = Lazy::new(|| {
    reg(IntGauge::new(
        "seen_messages_count",
        "Entries in dedup set",
    )
    .unwrap())
});

pub static PENDING_WAL_ENTRIES: Lazy<IntGauge> = Lazy::new(|| {
    reg(IntGauge::new(
        "pending_wal_entries",
        "Buffered WAL entries not yet fsynced",
    )
    .unwrap())
});

/// Export Prometheus text format
pub fn export() -> Vec<u8> {
    let mut buf = vec![];
    TextEncoder::new()
        .encode(&REGISTRY.gather(), &mut buf)
        .unwrap();
    buf
}
