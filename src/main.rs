#[cfg(feature = "panel")]
mod activity;
mod backend;
mod cli;
mod core;
mod frontend;
mod logging;
#[cfg(feature = "mqtt")]
mod mqtt;
mod node;
#[cfg(feature = "panel")]
mod panel;
mod protocol;
mod traffic;

use clap::Parser;
use tokio::signal;
use tokio::sync::watch;

async fn wait_for_shutdown() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    let terminate = async {
        let mut sig = signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler");
        sig.recv().await;
    };

    tokio::select! {
        _ = ctrl_c => tracing::info!("received SIGINT"),
        _ = terminate => tracing::info!("received SIGTERM"),
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = cli::Cli::parse();
    logging::init(&cli.log_level, cli.json);

    std::fs::create_dir_all(&cli.data_dir)?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    tokio::spawn(async move {
        wait_for_shutdown().await;
        let _ = shutdown_tx.send(true);
    });

    #[cfg(feature = "panel")]
    let panel = cli.panel_config();
    #[cfg(feature = "mqtt")]
    let mqtt = cli.mqtt_config()?;
    let config = cli.into_config();
    #[cfg(feature = "panel")]
    let ports = config.tcp_frontend_ports.clone();
    let mut core = core::Core::new(config, shutdown_rx.clone()).await?;

    #[cfg(feature = "mqtt")]
    let uplink = mqtt.map(|mqtt| {
        mqtt::start(
            mqtt,
            core.queries(),
            &core.pushes(),
            &core.events(),
            shutdown_rx.clone(),
        )
    });

    #[cfg(feature = "panel")]
    if let Some(panel) = panel {
        panel::start(
            panel,
            core.queries(),
            core.events(),
            core.state(),
            ports,
            #[cfg(feature = "mqtt")]
            uplink.as_ref().map(|u| u.brokers.clone()),
            #[cfg(not(feature = "mqtt"))]
            (),
            shutdown_rx,
        )
        .await?;
    }
    #[cfg(not(feature = "panel"))]
    drop(shutdown_rx);

    let ran = core.run().await;
    #[cfg(feature = "mqtt")]
    if let Some(uplink) = uplink {
        uplink.stopped().await;
    }
    ran
}
