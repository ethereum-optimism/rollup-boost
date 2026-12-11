use crate::client::ClientConnection;
use crate::metrics::Metrics;
use axum::extract::ws::Message;
use futures::stream::StreamExt;
use futures::SinkExt;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::broadcast::Sender;
use tokio::time::{interval, timeout, Duration};
use tracing::{debug, info, trace, warn};

/// Every client ping queues a pong in the write buffer, which only drains if the client reads,
/// so pings are rate limited to stop a non-reading client from growing the buffer.
pub const DEFAULT_MAX_CLIENT_PINGS_PER_SECOND: u32 = 10;
const PING_RATE_WINDOW: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub struct Registry {
    sender: Sender<Message>,
    metrics: Arc<Metrics>,
    ping_enabled: bool,
    pong_timeout_ms: u64,
    write_timeout: Duration,
    max_client_pings_per_second: u32,
}

impl Registry {
    pub fn new(
        sender: Sender<Message>,
        metrics: Arc<Metrics>,
        ping_enabled: bool,
        pong_timeout_ms: u64,
        write_timeout_ms: u64,
    ) -> Self {
        Self {
            sender,
            metrics,
            ping_enabled,
            pong_timeout_ms,
            write_timeout: Duration::from_millis(write_timeout_ms),
            max_client_pings_per_second: DEFAULT_MAX_CLIENT_PINGS_PER_SECOND,
        }
    }

    /// `0` disables the limit.
    pub fn with_max_client_pings_per_second(mut self, max_client_pings_per_second: u32) -> Self {
        self.max_client_pings_per_second = max_client_pings_per_second;
        self
    }

    pub async fn subscribe(&self, client: ClientConnection) {
        info!(message = "subscribing client", client = client.id());

        let mut receiver = self.sender.subscribe();
        let metrics = self.metrics.clone();
        metrics.new_connections.increment(1);

        let client_id = client.id();
        let (mut ws_sender, ws_receiver) = client.websocket.split();

        let (disconnect_client_tx, mut disconnect_client_rx) = tokio::sync::oneshot::channel();
        let client_reader = self.start_reader(ws_receiver, client_id.clone(), disconnect_client_tx);

        loop {
            tokio::select! {
                broadcast_result = receiver.recv() => {
                    match broadcast_result {
                        Ok(msg) => {
                            match timeout(self.write_timeout, ws_sender.send(msg.clone())).await {
                                Ok(Ok(())) => {}
                                Ok(Err(e)) => {
                                    warn!(
                                        message = "failed to send data to client",
                                        client = client_id,
                                        error = e.to_string()
                                    );
                                    metrics.failed_messages.increment(1);
                                    break;
                                }
                                Err(_) => {
                                    debug!(
                                        message = "client write timed out, disconnecting",
                                        client = client_id
                                    );
                                    metrics.client_write_timeout_disconnects.increment(1);
                                    break;
                                }
                            }
                            trace!(message = "message sent to client", client = client_id);
                            metrics.record_message_sent(&msg);
                        }
                        Err(RecvError::Closed) => {
                            info!(message = "upstream connection closed", client = client_id);
                            break;
                        }
                        Err(RecvError::Lagged(_)) => {
                            info!(message = "client is lagging", client = client_id);
                            metrics.lagged_connections.increment(1);
                            break;
                        }
                    }
                }

                _ = &mut disconnect_client_rx => {
                    debug!(message = "client reader signaled disconnect", client = client_id);
                    break;
                }
            }
        }

        client_reader.abort();
        metrics.closed_connections.increment(1);

        info!(message = "client disconnected", client = client_id);
    }

    fn start_reader(
        &self,
        ws_receiver: futures::stream::SplitStream<axum::extract::ws::WebSocket>,
        client_id: String,
        disconnect_client_tx: tokio::sync::oneshot::Sender<()>,
    ) -> tokio::task::JoinHandle<()> {
        let ping_enabled = self.ping_enabled;
        let pong_timeout_ms = self.pong_timeout_ms;
        let max_client_pings_per_second = self.max_client_pings_per_second;
        let metrics = self.metrics.clone();

        tokio::spawn(async move {
            let mut ws_receiver = ws_receiver;
            let mut last_pong = Instant::now();
            let mut ping_window_start = Instant::now();
            let mut pings_in_window = 0u32;
            let mut timeout_checker = interval(Duration::from_millis(pong_timeout_ms / 4));
            let pong_timeout = Duration::from_millis(pong_timeout_ms);

            loop {
                tokio::select! {
                    msg = ws_receiver.next() => {
                        match msg {
                            Some(Ok(Message::Pong(_))) => {
                                if ping_enabled {
                                    trace!(message = "received pong from client", client = client_id);
                                    last_pong = Instant::now();
                                }
                            }
                            Some(Ok(Message::Close(_))) => {
                                trace!(message = "received close from client", client = client_id);
                                let _ = disconnect_client_tx.send(());
                                return;
                            }
                            Some(Ok(Message::Ping(_))) => {
                                if ping_window_start.elapsed() >= PING_RATE_WINDOW {
                                    ping_window_start = Instant::now();
                                    pings_in_window = 0;
                                }
                                pings_in_window += 1;
                                if max_client_pings_per_second > 0
                                    && pings_in_window > max_client_pings_per_second
                                {
                                    debug!(
                                        message = "client exceeded ping rate limit, disconnecting",
                                        client = client_id
                                    );
                                    metrics.client_ping_rate_disconnects.increment(1);
                                    let _ = disconnect_client_tx.send(());
                                    return;
                                }
                            }
                            Some(Ok(Message::Text(_) | Message::Binary(_))) => {
                                trace!(message = "ignoring data frame from client", client = client_id);
                                metrics.client_data_frames_ignored.increment(1);
                            }
                            Some(Err(e)) => {
                                trace!(
                                    message = "error receiving from client",
                                    client = client_id,
                                    error = e.to_string()
                                );
                                let _ = disconnect_client_tx.send(());
                                return;
                            }
                            None => {
                                trace!(message = "client connection closed", client = client_id);
                                let _ = disconnect_client_tx.send(());
                                return;
                            }
                        }
                    }

                    _ = timeout_checker.tick() => {
                        if ping_enabled && last_pong.elapsed() > pong_timeout  {
                            debug!(
                                message = "client pong timeout, disconnecting",
                                client = client_id,
                                elapsed_ms = last_pong.elapsed().as_millis()
                            );
                            metrics.client_pong_disconnects.increment(1);
                            let _ = disconnect_client_tx.send(());
                            return;
                        }
                    }
                }
            }
        })
    }
}
