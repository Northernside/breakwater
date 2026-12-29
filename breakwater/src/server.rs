use std::{
    cmp::min,
    collections::{HashMap, hash_map::Entry},
    fmt::{Debug, Display},
    future::Future,
    io,
    net::IpAddr,
    sync::Arc,
    time::Duration,
};

use breakwater_parser::{
    FrameBuffer, OriginalParser, OriginalParserFrameBuffer, Parser, ParserImplementation,
    RefactoredParser, SimdParser,
};
use color_eyre::eyre::{self, Context};
use futures::{StreamExt, stream::SelectAll};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream, ToSocketAddrs},
    sync::mpsc,
    time::Instant,
};
use tokio_stream::wrappers::TcpListenerStream;
use tracing::instrument;

use crate::{
    connection_buffer::ConnectionBuffer,
    statistics::{STATISTICS_SEND_ERR, StatisticsEvent},
};

pub trait ConnectionStream: AsyncWriteExt + Send + Unpin {
    fn wait_readable(&mut self) -> impl Future<Output = io::Result<()>> + Send;
    fn try_read_buf(&mut self, buf: &mut [u8]) -> io::Result<usize>;
}

impl ConnectionStream for TcpStream {
    fn wait_readable(&mut self) -> impl Future<Output = io::Result<()>> + Send {
        self.readable()
    }

    fn try_read_buf(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.try_read(buf)
    }
}

impl<T: ConnectionStream + ?Sized> ConnectionStream for &mut T {
    fn wait_readable(&mut self) -> impl Future<Output = io::Result<()>> + Send {
        (**self).wait_readable()
    }

    fn try_read_buf(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (**self).try_read_buf(buf)
    }
}

const CONNECTION_DENIED_TEXT: &[u8] = b"Connection denied as connection limit is reached";

// Every client connection spawns a new thread, so we need to limit the number of stat events we send
const STATISTICS_REPORT_INTERVAL: Duration = Duration::from_millis(250);

pub struct Server<FB: FrameBuffer> {
    incoming_connections: SelectAll<TcpListenerStream>,
    fb: Arc<FB>,
    statistics_tx: mpsc::Sender<StatisticsEvent>,
    network_buffer_size: usize,
    connections_per_ip: HashMap<IpAddr, u64>,
    max_connections_per_ip: Option<u64>,
    parser: ParserImplementation,
}

impl<FB: OriginalParserFrameBuffer + Send + Sync + 'static> Server<FB> {
    #[instrument(skip(fb, statistics_tx), err)]
    pub async fn new(
        listen_addresses: &[impl ToSocketAddrs + Debug + Display],
        fb: Arc<FB>,
        statistics_tx: mpsc::Sender<StatisticsEvent>,
        network_buffer_size: usize,
        max_connections_per_ip: Option<u64>,
        parser: ParserImplementation,
    ) -> eyre::Result<Self> {
        parser.check_supported()?;

        let mut listener_streams = Vec::with_capacity(listen_addresses.len());
        for addr in listen_addresses {
            let listener = TcpListener::bind(addr)
                .await
                .with_context(|| format!("failed to bind to {addr}"))?;
            let listener_stream = TcpListenerStream::new(listener);
            listener_streams.push(listener_stream);
        }

        let incoming_connections = futures::stream::select_all(listener_streams);

        tracing::info!("started Pixelflut server");

        Ok(Self {
            incoming_connections,
            fb,
            statistics_tx,
            network_buffer_size,
            connections_per_ip: HashMap::new(),
            max_connections_per_ip,
            parser,
        })
    }

    pub async fn start(&mut self) -> eyre::Result<()> {
        let (connection_dropped_tx, mut connection_dropped_rx) =
            mpsc::unbounded_channel::<IpAddr>();
        let connection_dropped_tx = self.max_connections_per_ip.map(|_| connection_dropped_tx);

        while let Some(connection) = self.incoming_connections.next().await {
            let mut stream = match connection {
                Ok(connection) => connection,
                Err(err) => {
                    tracing::error!(?err, "failed to accept new client connection");
                    continue;
                }
            };

            // If connections are unlimited, will execute one try_recv per new connection
            while let Ok(ip) = connection_dropped_rx.try_recv() {
                if let Entry::Occupied(mut o) = self.connections_per_ip.entry(ip) {
                    let connections = o.get_mut();
                    *connections -= 1;
                    if *connections == 0 {
                        o.remove_entry();
                    }
                }
            }

            let ip = match stream.peer_addr() {
                // If you connect via IPv4 you often show up as embedded inside an IPv6 address
                // Extracting the embedded information here, so we get the real (TM) address
                Ok(addr) => addr.ip().to_canonical(),
                // E.g. the client already reset the connection. There is nothing left to shut down, and
                // dropping `stream` closes the socket.
                Err(err) => {
                    tracing::error!(
                        ?err,
                        "failed to get peer ip of new client connection, dropping it"
                    );
                    continue;
                }
            };

            if let Some(limit) = self.max_connections_per_ip {
                let current_connections = self.connections_per_ip.entry(ip).or_default();
                if *current_connections < limit {
                    *current_connections += 1;
                } else {
                    self.statistics_tx
                        .send(StatisticsEvent::ConnectionDenied { ip })
                        .await
                        .context(STATISTICS_SEND_ERR)?;

                    // Only best effort, it's ok if this message get's missed
                    let _ = stream.write_all(CONNECTION_DENIED_TEXT).await;
                    // This can error if a connection is dropped prematurely, which is totally fine
                    let _ = stream.shutdown().await;
                    continue;
                }
            }

            let fb = Arc::clone(&self.fb);
            let statistics_tx = self.statistics_tx.clone();
            let network_buffer_size = self.network_buffer_size;
            let connection_dropped_tx = connection_dropped_tx.clone();
            // Every parser gets its own task type, so its connection loop is compiled on its own,
            // exactly as if the parser was hardcoded. No dynamic dispatch and no code of the other
            // parser in the same function.
            match self.parser {
                ParserImplementation::Original => spawn_connection(
                    stream,
                    ip,
                    OriginalParser::new(fb),
                    statistics_tx,
                    network_buffer_size,
                    connection_dropped_tx,
                ),
                ParserImplementation::Refactored => spawn_connection(
                    stream,
                    ip,
                    RefactoredParser::new(fb),
                    statistics_tx,
                    network_buffer_size,
                    connection_dropped_tx,
                ),
                ParserImplementation::Simd => spawn_connection(
                    stream,
                    ip,
                    SimdParser::new(fb),
                    statistics_tx,
                    network_buffer_size,
                    connection_dropped_tx,
                ),
            }
        }

        Ok(())
    }
}

fn spawn_connection(
    stream: TcpStream,
    ip: IpAddr,
    parser: impl Parser + Send + 'static,
    statistics_tx: mpsc::Sender<StatisticsEvent>,
    network_buffer_size: usize,
    connection_dropped_tx: Option<mpsc::UnboundedSender<IpAddr>>,
) {
    tokio::spawn(async move {
        if let Err(error) = handle_connection(
            stream,
            ip,
            parser,
            statistics_tx,
            network_buffer_size,
            connection_dropped_tx,
        )
        .await
        {
            tracing::error!(?error, %ip, "failed to handle connection");
        }
    });
}

#[instrument(
    skip(stream, parser, statistics_tx, connection_dropped_tx),
    err(level = "debug")
)]
pub async fn handle_connection(
    mut stream: impl ConnectionStream,
    ip: IpAddr,
    mut parser: impl Parser,
    statistics_tx: mpsc::Sender<StatisticsEvent>,
    network_buffer_size: usize,
    connection_dropped_tx: Option<mpsc::UnboundedSender<IpAddr>>,
) -> eyre::Result<()> {
    enum ReadResult {
        WouldBlock,
        Eof,
        Error,
        Read(usize),
    }

    tracing::debug!("handling new connection");

    statistics_tx
        .send(StatisticsEvent::ConnectionCreated { ip })
        .await
        .context(STATISTICS_SEND_ERR)?;

    let mut response_buf = Vec::new();

    let parser_lookahead = parser.parser_lookahead();
    let mut leftover_buf = vec![0u8; parser_lookahead];
    let mut leftover_bytes_in_buffer = 0;

    // If we send e.g. an StatisticsEvent::BytesRead for every time we read something from the socket the statistics thread would go crazy.
    // Instead we bulk the statistics and send them pre-aggregated.
    let mut last_statistics = Instant::now();
    let mut statistics_bytes_read: u64 = 0;

    while stream.wait_readable().await.is_ok() {
        let read_result = ConnectionBuffer::with_thread_local(network_buffer_size, |buffer| {
            if leftover_bytes_in_buffer > 0 {
                buffer[..leftover_bytes_in_buffer]
                    .copy_from_slice(&leftover_buf[..leftover_bytes_in_buffer]);
            }

            let bytes_read = match stream.try_read_buf(
                &mut buffer[leftover_bytes_in_buffer..network_buffer_size - parser_lookahead],
            ) {
                Ok(bytes_read) => bytes_read,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    return ReadResult::WouldBlock;
                }
                Err(_) => return ReadResult::Error,
            };

            let data_end = leftover_bytes_in_buffer + bytes_read;
            if bytes_read == 0 {
                if leftover_bytes_in_buffer == 0 {
                    // We read no data and the previous loop did consume all data
                    // Nothing to do here, closing connection
                    return ReadResult::Eof;
                }

                // No new data from socket, read to the end and everything should be fine
                leftover_bytes_in_buffer = 0;
                return ReadResult::Read(0);
            }

            // We need to zero the PARSER_LOOKAHEAD bytes, so the parser does not detect any command left over from a previous loop iteration
            buffer[data_end..data_end + parser_lookahead].fill(0);

            let last_byte_parsed =
                parser.parse(&buffer[..data_end + parser_lookahead], &mut response_buf);

            // IMPORTANT: We have to subtract 1 here, as e.g. we have "PX 0 0\n" data_end is 7 and parser_state.last_byte_parsed is 6.
            // This happens, because last_byte_parsed is an index starting at 0, so index 6 is from an array of length 7
            leftover_bytes_in_buffer = data_end.saturating_sub(last_byte_parsed).saturating_sub(1);

            // There is no need to leave anything longer than a command can take
            // This prevents malicious clients from sending gibberish and the buffer not getting drained
            leftover_bytes_in_buffer = min(leftover_bytes_in_buffer, parser_lookahead);

            if leftover_bytes_in_buffer > 0 {
                leftover_buf[..leftover_bytes_in_buffer].copy_from_slice(
                    &buffer[last_byte_parsed + 1..last_byte_parsed + 1 + leftover_bytes_in_buffer],
                );
            }

            ReadResult::Read(bytes_read)
        })
        .context("failed to allocate network connection buffer")?;

        match read_result {
            ReadResult::WouldBlock => {}
            ReadResult::Eof | ReadResult::Error => break,
            ReadResult::Read(bytes_read) => {
                statistics_bytes_read += bytes_read as u64;
                if last_statistics.elapsed() > STATISTICS_REPORT_INTERVAL {
                    statistics_tx
                        // We use a blocking call here as we want to process the stats.
                        // Otherwise the stats will lag behind resulting in weird spikes in bytes/s statistics.
                        // As the statistics calculation should be trivial let's wait for it
                        .send(StatisticsEvent::BytesRead {
                            ip,
                            bytes: statistics_bytes_read,
                        })
                        .await
                        .context(STATISTICS_SEND_ERR)?;
                    last_statistics = Instant::now();
                    statistics_bytes_read = 0;
                }

                if !response_buf.is_empty() {
                    stream
                        .write_all(&response_buf)
                        .await
                        .context(STATISTICS_SEND_ERR)?;
                    response_buf.clear();
                }
            }
        }
    }

    statistics_tx
        .send(StatisticsEvent::ConnectionClosed { ip })
        .await
        .context(STATISTICS_SEND_ERR)?;

    if let Some(tx) = connection_dropped_tx {
        // Will fail if the server thread ends before the client thread
        let _ = tx.send(ip);
    }

    Ok(())
}
