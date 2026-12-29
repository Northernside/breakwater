use std::{
    cmp::max,
    collections::{HashMap, hash_map::Entry},
    fs::File,
    io::{self, BufWriter},
    net::IpAddr,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use color_eyre::eyre::{self, Context};
use serde::{Deserialize, Serialize};
use simple_moving_average::{SMA, SingleSumSMA};
use tokio::{
    sync::{broadcast, mpsc},
    task::JoinHandle,
    time::interval,
};
use tracing::{info, warn};

use crate::cli_args::StatisticsSaveFileCliArgs;

pub const STATS_REPORT_INTERVAL: Duration = Duration::from_secs(1);
pub const STATS_SLIDING_WINDOW_SIZE: usize = 5;
pub const STATISTICS_SEND_ERR: &str = "failed to send on statistics channel";
pub const STATISTICS_INFO_SEND_ERR: &str = "failed to send on statistics information channel";
#[cfg(feature = "vnc")]
pub const STATISTICS_INFO_RECV_ERR: &str = "failed to receive on statistics information channel";

#[derive(Debug)]
pub enum StatisticsEvent {
    ConnectionCreated {
        ip: IpAddr,
    },
    ConnectionClosed {
        ip: IpAddr,
    },
    ConnectionDenied {
        ip: IpAddr,
    },
    #[cfg(feature = "vnc")]
    VncFrameRendered,
}

#[derive(Clone, Default)]
pub struct IpByteCounters {
    counters: Arc<RwLock<HashMap<IpAddr, Arc<AtomicU64>>>>,
}

impl IpByteCounters {
    pub fn counter_for_ip(&self, ip: IpAddr) -> Arc<AtomicU64> {
        if let Some(counter) = self.counters.read().unwrap().get(&ip) {
            return Arc::clone(counter);
        }

        let mut counters = self.counters.write().unwrap();
        Arc::clone(
            counters
                .entry(ip)
                .or_insert_with(|| Arc::new(AtomicU64::new(0))),
        )
    }

    fn drain_into(&self, bytes_for_ip: &mut HashMap<IpAddr, u64>) {
        let mut has_inactive = false;
        {
            let counters = self.counters.read().unwrap();
            for (&ip, counter) in counters.iter() {
                let delta = counter.swap(0, Ordering::Relaxed);
                if delta > 0 {
                    *bytes_for_ip.entry(ip).or_insert(0) += delta;
                } else if Arc::strong_count(counter) == 1 {
                    has_inactive = true;
                }
            }
        }

        if has_inactive {
            self.counters.write().unwrap().retain(|_, counter| {
                Arc::strong_count(counter) > 1 || counter.load(Ordering::Relaxed) > 0
            });
        }
    }
}

pub enum StatisticsSaveMode {
    Disabled,
    Enabled {
        save_file: String,
        interval: Duration,
    },
}

impl From<StatisticsSaveFileCliArgs> for StatisticsSaveMode {
    fn from(cli_args: StatisticsSaveFileCliArgs) -> Self {
        if cli_args.disable_statistics_save_file {
            StatisticsSaveMode::Disabled
        } else {
            StatisticsSaveMode::Enabled {
                save_file: cli_args.statistics_save_file,
                interval: *cli_args.statistics_save_interval,
            }
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct StatisticsInformationEvent {
    pub frame: u64,
    pub connections: u32,
    pub ips_v6: u32,
    pub ips_v4: u32,
    pub bytes: u64,
    pub fps: u64,
    pub bytes_per_s: u64,

    pub connections_for_ip: HashMap<IpAddr, u32>,
    pub denied_connections_for_ip: HashMap<IpAddr, u32>,
    pub bytes_for_ip: HashMap<IpAddr, u64>,
    pub bytes_per_s_for_ip: HashMap<IpAddr, u64>,

    pub statistic_events: u64,
}

#[expect(clippy::struct_field_names)]
pub struct Statistics {
    statistics_rx: mpsc::UnboundedReceiver<StatisticsEvent>,
    byte_counters: IpByteCounters,
    statistics_information_tx: broadcast::Sender<StatisticsInformationEvent>,
    statistic_events: u64,

    frame: u64,
    connections_for_ip: HashMap<IpAddr, u32>,
    denied_connections_for_ip: HashMap<IpAddr, u32>,
    bytes_for_ip: HashMap<IpAddr, u64>,

    bytes_per_s_window: SingleSumSMA<u64, u64, STATS_SLIDING_WINDOW_SIZE>,
    bytes_per_s_for_ip_window: HashMap<IpAddr, SingleSumSMA<u64, u64, STATS_SLIDING_WINDOW_SIZE>>,
    fps_window: SingleSumSMA<u64, u64, STATS_SLIDING_WINDOW_SIZE>,

    statistics_save_mode: StatisticsSaveMode,
    save_point: StatisticsInformationEvent,
}

impl StatisticsInformationEvent {
    fn save_to_file(&self, file_name: &str) -> eyre::Result<()> {
        let file = File::create(file_name)
            .with_context(|| format!("failed to create statistics save file at {file_name}"))?;
        let writer = BufWriter::new(file);
        serde_json::to_writer(writer, &self)
            .with_context(|| format!("failed to write statistics to file at {file_name}"))?;

        Ok(())
    }

    /// Loads a save point from the given file.
    ///
    /// Returns an all-zero save point if the file does not exist (e.g. on first start), but raises
    /// an error if the file exists but can not be read or parsed. Otherwise a corrupted or outdated
    /// save file (e.g. after adding a new mandatory field) would be silently ignored and
    /// subsequently overwritten, losing all previously collected statistics.
    fn load_from_file(file_name: &str) -> eyre::Result<Self> {
        let file = match File::open(file_name) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                info!(
                    file_name,
                    "no statistics save file found, starting with empty statistics"
                );
                return Ok(Self::default());
            }
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("failed to load statistics from file '{file_name}'"));
            }
        };
        serde_json::from_reader(file)
            .with_context(|| format!("failed to deserialize statistics from file '{file_name}'. \
            It could totally be the case that it was written by an older version of breakwater and is therefore missing new required fields. \
            Please either delete the statistics file (in case you don't care about it) or manually migrate it to the new version."))
    }
}

impl Statistics {
    pub fn new(
        statistics_rx: mpsc::UnboundedReceiver<StatisticsEvent>,
        byte_counters: IpByteCounters,
        statistics_information_tx: broadcast::Sender<StatisticsInformationEvent>,
        statistics_save_mode: StatisticsSaveMode,
    ) -> eyre::Result<Self> {
        let save_point = match &statistics_save_mode {
            StatisticsSaveMode::Disabled => StatisticsInformationEvent::default(),
            StatisticsSaveMode::Enabled { save_file, .. } => {
                StatisticsInformationEvent::load_from_file(save_file)?
            }
        };

        Ok(Statistics {
            statistics_rx,
            byte_counters,
            statistics_information_tx,
            statistic_events: save_point.statistic_events,
            frame: save_point.frame,
            connections_for_ip: HashMap::new(),
            denied_connections_for_ip: HashMap::new(),
            bytes_for_ip: save_point.bytes_for_ip.clone(),
            bytes_per_s_window: SingleSumSMA::new(),
            bytes_per_s_for_ip_window: HashMap::new(),
            fps_window: SingleSumSMA::new(),
            statistics_save_mode,
            save_point,
        })
    }

    pub async fn run(&mut self) -> eyre::Result<()> {
        let mut statistics_information_event = self.save_point.clone();

        let mut stats_report = interval(STATS_REPORT_INTERVAL);
        let (mut stats_save, save_file) = match &self.statistics_save_mode {
            StatisticsSaveMode::Disabled => (interval(Duration::MAX), None),
            StatisticsSaveMode::Enabled {
                save_file,
                interval: interval_duration,
            } => (interval(*interval_duration), Some(save_file.clone())),
        };
        let mut save_task: Option<JoinHandle<eyre::Result<()>>> = None;

        // We don't want to save the stats immediately, so we need to tick once.
        stats_save.tick().await;

        loop {
            tokio::select! {
                // Cancellation safety: mpsc::UnboundedReceiver::recv is cancellation safe
                maybe_event = self.statistics_rx.recv() => {
                    let Some(event) = maybe_event else {
                        // `self.statistics_rx` is closed, program is terminating
                        return Ok(());
                    };
                    self.process_statistics_event(&event);
                },
                // Cancellation safety: This method is cancellation safe. If tick is used as the branch in a tokio::select!
                // and another branch completes first, then no tick has been consumed.
                _ = stats_report.tick() => {
                    statistics_information_event = self.calculate_statistics_information_event(
                        &statistics_information_event,
                        STATS_REPORT_INTERVAL,
                    );
                    self.statistics_information_tx
                        .send(statistics_information_event.clone())
                        .map_err(Box::new)
                        .context(STATISTICS_INFO_SEND_ERR)?;
                },
                // Cancellation safety: This method is cancellation safe. If tick is used as the branch in a tokio::select!
                // and another branch completes first, then no tick has been consumed.
                _ = stats_save.tick() => {
                    if let Some(save_file) = &save_file {
                        if let Some(task) = save_task.take() {
                            if task.is_finished() {
                                task.await.context("statistics save task panicked")??;
                            } else {
                                warn!("previous statistics save still in progress, skipping tick");
                                save_task = Some(task);
                                continue;
                            }
                        }

                        let snapshot = statistics_information_event.clone();
                        let path = save_file.clone();
                        save_task = Some(tokio::task::spawn_blocking(move || {
                            snapshot.save_to_file(&path)
                        }));
                    }
                },
            };
        }
    }

    fn process_statistics_event(&mut self, event: &StatisticsEvent) {
        self.statistic_events += 1;
        match event {
            StatisticsEvent::ConnectionCreated { ip } => {
                *self.connections_for_ip.entry(*ip).or_insert(0) += 1;
            }
            StatisticsEvent::ConnectionClosed { ip } => {
                if let Entry::Occupied(mut o) = self.connections_for_ip.entry(*ip) {
                    let connections = o.get_mut();
                    *connections -= 1;
                    if *connections == 0 {
                        o.remove_entry();
                    }
                }
            }
            StatisticsEvent::ConnectionDenied { ip } => {
                *self.denied_connections_for_ip.entry(*ip).or_insert(0) += 1;
            }
            #[cfg(feature = "vnc")]
            StatisticsEvent::VncFrameRendered => self.frame += 1,
        }
    }

    fn calculate_statistics_information_event(
        &mut self,
        prev: &StatisticsInformationEvent,
        elapsed: Duration,
    ) -> StatisticsInformationEvent {
        self.byte_counters.drain_into(&mut self.bytes_for_ip);

        let elapsed_ms = max(1, elapsed.as_millis()) as u64;
        let frame = self.frame;
        let connections = self.connections_for_ip.values().sum();
        let [ips_v6, ips_v4] = self
            .connections_for_ip
            .keys()
            .fold([0, 0], |[v6, v4], e| match e {
                IpAddr::V6(_) => [v6 + 1, v4],
                IpAddr::V4(_) => [v6, v4 + 1],
            });
        let bytes = self.bytes_for_ip.values().sum();
        self.bytes_per_s_window
            .add_sample((bytes - prev.bytes) * 1000 / elapsed_ms);
        for (ip, bytes) in &self.bytes_for_ip {
            if let Some(prev_bytes) = prev.bytes_for_ip.get(ip) {
                self.bytes_per_s_for_ip_window
                    .entry(*ip)
                    .or_insert_with(SingleSumSMA::new)
                    .add_sample((bytes - prev_bytes) * 1000 / elapsed_ms);
            }
        }
        // Drop windows that have decayed to zero, so the map stays bounded to recently-active IPs
        // rather than every IP ever seen. We tried this HashMap differently than others, as this
        // metric is concerned about traffic levels, not a cumulative sum - where all entries matter
        // forever.
        self.bytes_per_s_for_ip_window
            .retain(|_, window| window.get_average() > 0);

        self.fps_window
            .add_sample((frame - prev.frame) * 1000 / elapsed_ms);
        let statistic_events = self.statistic_events;

        StatisticsInformationEvent {
            frame,
            connections,
            ips_v6,
            ips_v4,
            bytes,
            fps: self.fps_window.get_average(),
            bytes_per_s: self.bytes_per_s_window.get_average(),
            connections_for_ip: self.connections_for_ip.clone(),
            denied_connections_for_ip: self.denied_connections_for_ip.clone(),
            bytes_for_ip: self.bytes_for_ip.clone(),
            bytes_per_s_for_ip: self
                .bytes_per_s_for_ip_window
                .iter()
                .map(|(ip, bytes_per_s)| (*ip, bytes_per_s.get_average()))
                .collect(),
            statistic_events,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;

    #[test]
    fn test_ip_byte_counters_drain_and_prune() {
        let counters = IpByteCounters::default();
        let ip_a = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let ip_b = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));

        let c_a1 = counters.counter_for_ip(ip_a);
        let c_a2 = counters.counter_for_ip(ip_a);
        let c_b = counters.counter_for_ip(ip_b);

        c_a1.fetch_add(100, Ordering::Relaxed);
        c_a2.fetch_add(250, Ordering::Relaxed);
        c_b.fetch_add(42, Ordering::Relaxed);

        let mut totals = HashMap::new();
        counters.drain_into(&mut totals);
        assert_eq!(totals.get(&ip_a), Some(&350));
        assert_eq!(totals.get(&ip_b), Some(&42));

        drop(c_b);
        counters.drain_into(&mut totals);
        assert_eq!(counters.counters.read().unwrap().len(), 1);
        assert!(counters.counters.read().unwrap().contains_key(&ip_a));
    }
}
