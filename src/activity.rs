//! What the splitter did, for the panel: its own log events from INFO up
//! (the radio connecting and lost, apps coming and going, resyncs, packets
//! refused, panel commands...), the last ones kept in memory whatever
//! `--log-level` the console has. Only in a build with the panel.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::sync::{LazyLock, Mutex};

use serde::Serialize;
use tokio::sync::broadcast;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::Context;
use utoipa::ToSchema;

/// Entries kept.
pub const KEPT: usize = 1000;

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Entry {
    /// Its place: grows by one with every entry.
    pub seq: u64,
    /// Unix time in milliseconds.
    pub at: i64,
    /// `info`, `warn` or `error`.
    pub level: String,
    pub message: String,
    /// What came with it, in the order it was said.
    pub fields: Vec<KeyValue>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct KeyValue {
    pub key: String,
    pub value: String,
}

#[derive(Default)]
struct Ring {
    seq: u64,
    entries: VecDeque<Entry>,
}

pub struct Activity {
    ring: Mutex<Ring>,
    /// Says the `seq` of each new entry; nobody listens without a panel open.
    news: broadcast::Sender<u64>,
}

impl Default for Activity {
    fn default() -> Self {
        Self {
            ring: Mutex::default(),
            news: broadcast::channel(64).0,
        }
    }
}

impl Activity {
    /// The one the logging feeds and the panel reads.
    pub fn global() -> &'static Activity {
        static ACTIVITY: LazyLock<Activity> = LazyLock::new(Activity::default);
        &ACTIVITY
    }

    fn push(&self, level: &Level, message: String, fields: Vec<KeyValue>) {
        let Ok(mut ring) = self.ring.lock() else {
            return;
        };
        ring.seq += 1;
        let seq = ring.seq;
        if ring.entries.len() == KEPT {
            ring.entries.pop_front();
        }
        ring.entries.push_back(Entry {
            seq,
            at: chrono::Utc::now().timestamp_millis(),
            level: level.as_str().to_ascii_lowercase(),
            message,
            fields,
        });
        drop(ring);
        let _ = self.news.send(seq);
    }

    /// Newest first: those after `after` and before `before`, warnings
    /// and errors only if `warnings`, `limit` at most.
    pub fn entries(
        &self,
        after: Option<u64>,
        before: Option<u64>,
        warnings: bool,
        limit: usize,
    ) -> Vec<Entry> {
        let Ok(ring) = self.ring.lock() else {
            return Vec::new();
        };
        ring.entries
            .iter()
            .rev()
            .filter(|e| after.is_none_or(|a| e.seq > a))
            .filter(|e| before.is_none_or(|b| e.seq < b))
            .filter(|e| !warnings || e.level != "info")
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<u64> {
        self.news.subscribe()
    }
}

/// Feeds an `Activity` from the log.
pub struct Layer(pub &'static Activity);

#[derive(Default)]
struct Collect {
    message: String,
    fields: Vec<KeyValue>,
}

impl Visit for Collect {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_owned();
        } else {
            self.fields.push(KeyValue {
                key: field.name().to_owned(),
                value: value.to_owned(),
            });
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let mut text = String::new();
        let _ = write!(text, "{value:?}");
        if field.name() == "message" {
            self.message = text;
        } else {
            self.fields.push(KeyValue {
                key: field.name().to_owned(),
                value: text,
            });
        }
    }
}

impl<S: Subscriber> tracing_subscriber::Layer<S> for Layer {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut collect = Collect::default();
        event.record(&mut collect);
        self.0
            .push(event.metadata().level(), collect.message, collect.fields);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::prelude::*;

    #[test]
    fn the_log_lands_in_the_ring_newest_first() {
        let activity: &'static Activity = Box::leak(Box::default());
        let subscriber = tracing_subscriber::registry().with(Layer(activity));
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(client = 3, port = 4403, "client connected");
            tracing::warn!(error = %"refused", "radio lost");
        });
        let all = activity.entries(None, None, false, 10);
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].message, "radio lost");
        assert_eq!(all[0].level, "warn");
        assert_eq!(all[1].fields[1].key, "port");
        assert_eq!(all[1].fields[1].value, "4403");
        assert_eq!(activity.entries(None, None, true, 10).len(), 1);
        assert_eq!(activity.entries(Some(1), None, false, 10).len(), 1);
    }

    #[test]
    fn it_keeps_the_last_only() {
        let activity: &'static Activity = Box::leak(Box::default());
        for i in 0..(KEPT + 5) {
            activity.push(&Level::INFO, format!("{i}"), Vec::new());
        }
        let all = activity.entries(None, None, false, usize::MAX);
        assert_eq!(all.len(), KEPT);
        assert_eq!(all[0].seq, (KEPT + 5) as u64);
    }
}
