use tracing_subscriber::filter::EnvFilter;
use tracing_subscriber::fmt;
use tracing_subscriber::prelude::*;

pub fn init(log_level: &str, json: bool) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        let level = match log_level {
            "off" => "error",
            "error" => "error",
            "warn" => "warn",
            "info" => "info",
            "debug" => "debug",
            "verbose" => "debug",
            _ => "info",
        };
        EnvFilter::new(format!("coresplitter={level}"))
    });

    // Each layer filters on its own: the panel's activity log keeps what
    // happened from INFO up whatever the console shows, but not each
    // frame, which the panel shows in its traffic view.
    let fmt_layer = if json {
        fmt::layer()
            .json()
            .with_target(true)
            .with_level(true)
            .with_filter(filter)
            .boxed()
    } else {
        fmt::layer()
            .with_target(false)
            .with_level(true)
            .compact()
            .with_filter(filter)
            .boxed()
    };
    let registry = tracing_subscriber::registry().with(fmt_layer);
    #[cfg(feature = "panel")]
    let registry = registry.with(
        crate::activity::Layer(crate::activity::Activity::global()).with_filter(EnvFilter::new(
            format!("coresplitter=info,{}=off", crate::core::FRAMES),
        )),
    );
    registry.init();
}
