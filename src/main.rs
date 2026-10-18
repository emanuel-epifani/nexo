use std::sync::Arc;
use tokio::net::TcpListener;

use nexo::config::Config;
use nexo::transport::tcp::connection::handle_connection;
use nexo::transport::tcp::session::SessionRegistry;
use nexo::NexoEngine;

// ========================================
// MAIN ENTRY POINT
// ========================================

#[tokio::main]
async fn main() {
    let config = Config::global();

    // Init Tracing (logging)
    tracing_subscriber::fmt()
        .with_env_filter(&config.server.log_level)
        .compact()
        .with_target(false)
        .init();

    tracing::debug!("--- CONFIGURATION LOADED ---");
    tracing::debug!("{:#?}", config);
    tracing::debug!("----------------------------");

    let engine = NexoEngine::new(config).await;
    let sessions = Arc::new(SessionRegistry::default());

    let addr = format!("{}:{}", config.server.host, config.server.port);
    let listener = TcpListener::bind(&addr)
        .await
        .expect("Failed to bind TCP listener");

    tracing::info!(
        host = %config.server.host,
        port = config.server.port,
        "Nexo ready"
    );

    let server_config = config.server.clone();
    loop {
        tokio::select! {
            accept = listener.accept() => {
                match accept {
                    Ok((socket, _)) => {
                        let engine = engine.clone();
                        let sessions = Arc::clone(&sessions);
                        let config = server_config.clone();
                        tokio::spawn(async move {
                            if let Err(error) =
                                handle_connection(socket, engine, sessions, config).await
                            {
                                tracing::debug!("Connection closed: {error}");
                            }
                        });
                    }
                    Err(error) => {
                        tracing::error!("Failed to accept connection: {error}");
                    }
                }
            }
            _ = shutdown_signal() => break,
        }
    }

    tracing::info!("Shutdown signal received, gracefully stopping...");
    engine.shutdown().await;
    tracing::info!("Nexo stopped gracefully");
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("Failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
