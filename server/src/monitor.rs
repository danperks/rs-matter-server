//! Attribute monitoring.
//!
//! The protocol promises `attribute_updated` events, and clients build their
//! whole view of a device from them. A device that reports its own changes
//! produces them the moment they happen, so this loop's first job is to get
//! every node subscribed — and its second is to be the fallback for nodes that
//! will not subscribe, and the watchdog for subscriptions that go quiet.
//!
//! What it does for one node, in order:
//!
//! * **Reporting already?** Nothing to do. The device is pushing changes and
//!   `crate::matter::reports` is turning them into events.
//! * **Not subscribed?** Subscribe. The priming report that comes back is a
//!   full snapshot, so this is also the read that would otherwise have been
//!   done — one transaction, not two.
//! * **Would not subscribe?** Poll it, exactly as before. A device with no
//!   subscription slots left, or one that refuses a wildcard, still produces
//!   the same events; only the latency differs.
//! * **Went quiet?** A device owes a report every `max_interval` even when
//!   nothing changes, so silence for twice that long means the subscription is
//!   gone. It is forgotten and re-established from scratch.
//!
//! The observable protocol behaviour is identical either way: a change
//! produces an `attribute_updated` event, a node that stops answering produces
//! a `node_updated` with `available: false`, and endpoints that come and go
//! produce endpoint events.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::api::ServerContext;
use crate::protocol::error::{ApiError, ErrorCode as ProtocolError};
use crate::protocol::events::Event;
use crate::storage::nodes::Coverage;

/// How soon a device may report a change: immediately.
///
/// Matter's floor is a rate limit, not a delay — a device may not report more
/// often than this. Zero is what a controller that wants a button press
/// reflected at once asks for, and it is what the reference asks for too.
const MIN_REPORT_INTERVAL_SECS: u16 = 0;

/// How long a device may stay silent before it owes a report anyway.
///
/// This is the subscription's keepalive, not its change latency: a change is
/// reported when it happens. Five minutes is long enough that an idle device
/// (and a sleepy one) is not woken for nothing, and short enough that a
/// subscription which died silently is noticed within ten.
const MAX_REPORT_INTERVAL_SECS: u16 = 300;

/// How the monitor paces itself.
#[derive(Clone, Copy, Debug)]
pub struct MonitorConfig {
    /// How often a reachable node is re-read.
    pub interval: Duration,
    /// Ceiling on how long to wait before retrying a node that did not answer.
    /// Sleepy and unplugged devices are the common case, and hammering them
    /// wastes radio time that reachable nodes need. The first misses are
    /// retried sooner than this (see offline_retry_delay); this is the
    /// longest gap once a node has stayed unreachable.
    pub offline_interval: Duration,
    /// Pause between individual node polls, so a large fabric does not produce
    /// a burst of traffic every cycle.
    pub stagger: Duration,
}

impl Default for MonitorConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(30),
            offline_interval: Duration::from_secs(300),
            stagger: Duration::from_millis(250),
        }
    }
}

/// Poll every known node forever.
pub async fn run(context: Arc<ServerContext>, config: MonitorConfig) {
    let mut last_polled: BTreeMap<u64, Instant> = BTreeMap::new();
    // Consecutive failed attempts per node, so a sleepy device that missed
    // once is tried again soon rather than left for the full offline interval.
    let mut misses: BTreeMap<u64, u32> = BTreeMap::new();
    // Nodes whose last CASE attempt was answered Busy, with the instant they
    // may be tried again and how many Busy answers they have given in a row.
    // Waiting is done by skipping the node on later passes, never by sleeping,
    // so one busy node does not hold up the others.
    let mut busy_until: BTreeMap<u64, Instant> = BTreeMap::new();
    let mut busy_rounds: BTreeMap<u64, u32> = BTreeMap::new();

    loop {
        // A subscription that stopped reporting is dropped at the start of the
        // pass, so this pass treats the node as unsubscribed and starts again.
        // It has to happen before the node is visited: `maintain_node` replaces
        // whatever is recorded, and a silent entry it has already replaced can
        // no longer be named here.
        for node_id in context.subscriptions.forget_silent() {
            log::info!("Node {} stopped reporting; will re-subscribe", node_id);
        }

        for node in context.nodes.all() {
            // Imported test nodes have no device behind them.
            if node.is_test_node() {
                continue;
            }

            // A node that is reporting for itself needs nothing from here.
            if context.subscriptions.is_live(node.node_id) {
                continue;
            }

            if let Some(until) = busy_until.get(&node.node_id) {
                if Instant::now() < *until {
                    continue;
                }
            }

            let due = match last_polled.get(&node.node_id) {
                Some(last) => {
                    let interval = if node.available {
                        config.interval
                    } else {
                        offline_retry_delay(
                            misses.get(&node.node_id).copied().unwrap_or(1),
                            config.offline_interval,
                        )
                    };
                    last.elapsed() >= interval
                }
                None => true,
            };
            if !due {
                continue;
            }

            last_polled.insert(node.node_id, Instant::now());
            let busy_wait = maintain_node(&context, node.node_id).await;
            busy_until.remove(&node.node_id);
            if let Some(advertised_ms) = busy_wait {
                let round = busy_rounds.entry(node.node_id).or_insert(0);
                *round = round.saturating_add(1);
                let delay = busy_retry_delay(*round, advertised_ms);
                busy_until.insert(node.node_id, Instant::now() + delay);
                log::info!(
                    "Node {} answered CASE Busy (advertised {} ms); next attempt in {} ms",
                    node.node_id,
                    advertised_ms,
                    delay.as_millis()
                );
            } else {
                busy_rounds.remove(&node.node_id);
            }
            let reachable = context
                .nodes
                .get(node.node_id)
                .map(|n| n.available)
                .unwrap_or(false)
                || context.subscriptions.is_live(node.node_id);
            if reachable {
                misses.remove(&node.node_id);
            } else {
                let count = misses.entry(node.node_id).or_insert(0);
                *count = count.saturating_add(1);
            }
            async_io::Timer::after(config.stagger).await;
        }

        // Forget nodes that have been removed, so the map cannot grow without
        // bound over a long run.
        last_polled.retain(|node_id, _| context.nodes.contains(*node_id));
        misses.retain(|node_id, _| context.nodes.contains(*node_id));
        busy_until.retain(|node_id, _| context.nodes.contains(*node_id));
        busy_rounds.retain(|node_id, _| context.nodes.contains(*node_id));
        async_io::Timer::after(config.stagger.max(Duration::from_secs(1))).await;
    }
}

/// Bring one node back under a subscription, or fall back to reading it.
///
/// A failure to *reach* the node is not followed by a read: opening the CASE
/// session is the expensive part and it has just failed, and retrying it costs
/// the whole retransmit budget again on an actor that serves one op at a time.
///
/// Whatever subscription is recorded for the node is not working, or this
/// would not be running. It is not forgotten here: a new one replaces it on
/// success, and on failure it stays until the pass that finds it silent, which
/// is the pass that logs it.
///
/// Returns the advertised minimum wait, in milliseconds, when the node's CASE
/// attempt failed because the node answered Busy.
pub async fn maintain_node(context: &Arc<ServerContext>, node_id: u64) -> Option<u16> {
    let first_read = context.nodes.awaiting_first_interview(node_id);
    match context
        .matter
        .subscribe(node_id, MIN_REPORT_INTERVAL_SECS, MAX_REPORT_INTERVAL_SECS)
        .await
    {
        Ok(subscription) => {
            log::info!(
                "Node {} is reporting on subscription {} (at least every {}s)",
                node_id,
                subscription.subscription_id,
                subscription.max_interval_secs
            );
            context.subscriptions.established(
                node_id,
                subscription.subscription_id,
                Duration::from_secs(subscription.max_interval_secs as u64),
            );
            // The priming report is a full read, so it is published the same
            // way a poll's answer would have been.
            if !subscription.attributes.is_empty() {
                if first_read {
                    publish_first_interview(context, node_id, subscription.attributes);
                } else {
                    publish_changes(
                        context,
                        node_id,
                        subscription.attributes,
                        Coverage::Complete,
                    );
                }
            }
            mark_available(context, node_id, true);
            None
        }
        Err(error) if busy_wait_ms(&error).is_some() => {
            log::debug!("Node {} is busy: {}", node_id, error);
            mark_available(context, node_id, false);
            busy_wait_ms(&error)
        }
        Err(error) if unreachable(&error) => {
            log::debug!(
                "Node {} could not be reached to subscribe: {}",
                node_id,
                error
            );
            mark_available(context, node_id, false);
            None
        }
        Err(error) => {
            log::debug!(
                "Node {} would not subscribe ({}); polling it instead",
                node_id,
                error
            );
            poll_node(context, node_id).await
        }
    }
}


/// How long to wait before the next attempt at a node that is unavailable.
///
/// A sleepy ICD is often only briefly unreachable: it was asleep, or its
/// cached address went stale, when the controller happened to open CASE.
/// Waiting the full offline interval after that first miss leaves it marked
/// unavailable for minutes even though it wakes again much sooner. Retry
/// after 15s, then 30s, 60s and 120s, and only then settle at
/// offline_interval (300s by default) so a device that is genuinely gone
/// is not hammered.
fn offline_retry_delay(misses: u32, offline_interval: Duration) -> Duration {
    const STEPS_SECS: [u64; 4] = [15, 30, 60, 120];
    let delay = if misses == 0 {
        Duration::from_secs(STEPS_SECS[0])
    } else if (misses as usize) <= STEPS_SECS.len() {
        Duration::from_secs(STEPS_SECS[(misses as usize) - 1])
    } else {
        offline_interval
    };
    delay.min(offline_interval)
}

/// How long to leave a node alone after it answered CASE Busy.
///
/// connectedhomeip waits the larger of the advertised minimum wait and an
/// exponential backoff that starts at 1s and doubles, stopping at 32s. The
/// advertised wait is a u16 of milliseconds, so it is at most 65535 ms.
fn busy_retry_delay(round: u32, advertised_ms: u16) -> Duration {
    let shift = round.saturating_sub(1).min(5);
    let backoff = Duration::from_millis(1000u64 << shift);
    backoff.max(Duration::from_millis(advertised_ms as u64))
}

/// The minimum wait a node advertised, if this error is a CASE Busy answer.
fn busy_wait_ms(error: &ApiError) -> Option<u16> {
    const MARKER: &str = "CASE busy; retry after ";
    let start = error.details.find(MARKER)? + MARKER.len();
    let digits: String = error.details[start..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().ok()
}

/// Whether an error means the node could not be reached at all, as opposed to
/// having answered and declined.
fn unreachable(error: &ApiError) -> bool {
    matches!(
        error.code,
        ProtocolError::NodeNotResolving | ProtocolError::NodeNotReady
    )
}

/// Read one node and publish whatever changed.
/// Returns the advertised minimum wait when the poll failed because the node
/// answered CASE Busy.
pub async fn poll_node(context: &Arc<ServerContext>, node_id: u64) -> Option<u16> {
    // A node this server has never read — one adopted from another server —
    // gets its first read treated as an interview rather than as a change.
    let first_read = context.nodes.awaiting_first_interview(node_id);

    let paths = crate::matter::interaction::interview_paths();
    match context.matter.read_attributes(node_id, paths, false).await {
        Ok(attributes) => {
            if attributes.is_empty() {
                return None;
            }
            if first_read {
                publish_first_interview(context, node_id, attributes);
            } else {
                publish_changes(context, node_id, attributes, Coverage::Complete);
            }
            mark_available(context, node_id, true);
            None
        }
        Err(error) => {
            log::debug!("Node {} did not answer a poll: {}", node_id, error);
            mark_available(context, node_id, false);
            busy_wait_ms(&error)
        }
    }
}

/// Publish the first read of a node as a single complete update.
///
/// Not as the usual stream of per-attribute and per-endpoint events: a client
/// that received this node with no attributes has no endpoints to attach them
/// to, and the reference client drops attribute updates for endpoints it does
/// not know. One `node_updated` carrying the whole node is what rebuilds it —
/// and it is also the honest description of what happened, since the node was
/// interviewed here for the first time.
fn publish_first_interview(
    context: &Arc<ServerContext>,
    node_id: u64,
    attributes: crate::protocol::model::AttributesData,
) {
    let Some(diff) = context
        .nodes
        .apply_interview(node_id, attributes, crate::api::now_iso())
    else {
        return;
    };
    log::info!(
        "Node {} answered for the first time; interviewed {} attribute(s)",
        node_id,
        diff.node.attributes.len()
    );
    if let Err(error) = context.nodes.save() {
        log::warn!("Could not persist the first interview: {}", error);
    }
    context.events.publish(Event::node_updated(&diff.node));
}

/// Apply attribute values a node produced and announce what changed.
///
/// `coverage` says whether `attributes` is everything the node has (a poll's
/// wildcard read) or only what changed (a subscription report). The store
/// needs to be told, because the two disagree about what an absent path
/// means.
pub fn publish_changes(
    context: &Arc<ServerContext>,
    node_id: u64,
    attributes: crate::protocol::model::AttributesData,
    coverage: Coverage,
) {
    let Some(diff) = context
        .nodes
        .merge_attributes(node_id, attributes, coverage)
    else {
        return;
    };
    if diff.changed_attributes.is_empty()
        && diff.endpoints_added.is_empty()
        && diff.endpoints_removed.is_empty()
    {
        return;
    }

    for endpoint in &diff.endpoints_added {
        context
            .events
            .publish(Event::endpoint_added(node_id, *endpoint));
    }
    for endpoint in &diff.endpoints_removed {
        context
            .events
            .publish(Event::endpoint_removed(node_id, *endpoint));
    }
    for (path, value) in &diff.changed_attributes {
        context
            .events
            .publish(Event::attribute_updated(node_id, path, value.clone()));
    }
    context.events.publish(Event::node_updated(&diff.node));
    // Reports arrive in bursts, and one write covers a burst.
    context.nodes.save_soon();
}

/// Record reachability, announcing only a real transition.
fn mark_available(context: &Arc<ServerContext>, node_id: u64, available: bool) {
    let Some((node, changed)) = context.nodes.set_available(node_id, available) else {
        return;
    };
    if !changed {
        return;
    }
    log::info!(
        "Node {} is now {}",
        node_id,
        if available {
            "available"
        } else {
            "unavailable"
        }
    );
    context.nodes.save_soon();
    context.events.publish(Event::node_updated(&node));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests_support::test_context;
    use crate::protocol::model::{AttributesData, MatterNodeData};
    use crate::storage::StoredNode;
    use serde_json::json;

    fn context_with_node() -> Arc<ServerContext> {
        let context = test_context();
        context.nodes.upsert(StoredNode::new(MatterNodeData::new(
            1,
            "2026-01-01T00:00:00.000Z".into(),
        )));
        Arc::new(context)
    }

    /// A node that is reporting for itself must not also be polled: the whole
    /// point of subscribing is that the traffic stops.
    #[test]
    fn a_reporting_node_is_left_alone() {
        let context = context_with_node();
        assert!(!context.subscriptions.is_live(1));
        context
            .subscriptions
            .established(1, 42, Duration::from_secs(300));
        assert!(context.subscriptions.is_live(1));
    }

    /// Whether a failure means "could not reach it" — which must not be
    /// followed by a read that would pay the same cost again — or "reached it
    /// and it said no", which polling can still work around.
    #[test]
    fn only_a_session_failure_stops_the_fallback_read() {
        assert!(unreachable(&ApiError::node_not_resolving(1)));
        assert!(unreachable(&ApiError::node_not_ready(1)));
        assert!(!unreachable(&ApiError::sdk("the device refused")));
        assert!(!unreachable(&ApiError::invalid_args("bad path")));
    }

    #[test]
    fn a_changed_attribute_produces_an_event() {
        let context = context_with_node();
        let events = context.events.subscribe();

        let mut attributes = AttributesData::new();
        attributes.insert("1/6/0".into(), json!(true));
        publish_changes(&context, 1, attributes.clone(), Coverage::Complete);

        let mut seen = Vec::new();
        while let Ok(event) = events.try_recv() {
            seen.push(event.name().to_string());
        }
        assert_eq!(
            seen,
            vec!["endpoint_added", "attribute_updated", "node_updated"]
        );

        // Polling again with the same values is silent.
        publish_changes(&context, 1, attributes, Coverage::Complete);
        assert!(events.try_recv().is_err());
    }

    #[test]
    fn a_nodes_first_read_arrives_as_one_complete_update() {
        // An adopted node: known to be on the fabric, never read from.
        let context = test_context();
        let mut imported =
            StoredNode::new(MatterNodeData::new(7, "2023-11-14T22:13:20.000Z".into()));
        imported.data.available = false;
        context.nodes.upsert(imported);
        let context = Arc::new(context);
        let events = context.events.subscribe();

        assert!(context.nodes.awaiting_first_interview(7));

        let mut attributes = AttributesData::new();
        attributes.insert("0/29/0".into(), json!([{ "0": 22, "1": 1 }]));
        attributes.insert("1/6/0".into(), json!(true));
        publish_first_interview(&context, 7, attributes);

        // One event, carrying the whole node: a client that received this node
        // with no attributes has no endpoints for per-attribute events to
        // land on, and rebuilds it from this instead.
        let event = events.try_recv().unwrap();
        assert_eq!(event.name(), "node_updated");
        assert_eq!(event.payload["data"]["node_id"], json!(7));
        assert_eq!(event.payload["data"]["attributes"]["1/6/0"], json!(true));
        assert_eq!(event.payload["data"]["interview_version"], json!(1));
        assert!(events.try_recv().is_err(), "exactly one event");

        // And it is no longer a first read, so ordinary polling takes over.
        assert!(!context.nodes.awaiting_first_interview(7));
        assert_eq!(
            context.nodes.get(7).unwrap().date_commissioned,
            "2023-11-14T22:13:20.000Z",
            "the commissioning date is history, not something an interview sets"
        );
    }

    #[test]
    fn availability_transitions_are_announced_once() {
        let context = context_with_node();
        let events = context.events.subscribe();

        mark_available(&context, 1, false);
        let event = events.try_recv().unwrap();
        assert_eq!(event.name(), "node_updated");
        assert_eq!(event.payload["data"]["available"], json!(false));

        // No further event while it stays unavailable.
        mark_available(&context, 1, false);
        assert!(events.try_recv().is_err());

        mark_available(&context, 1, true);
        assert_eq!(
            events.try_recv().unwrap().payload["data"]["available"],
            json!(true)
        );
    }

    /// Regression: the Shelly plug's first real subscription report.
    ///
    /// A device reports only what changed. Applied as though it were a poll's
    /// wildcard read, the two attributes in that report replaced all 179 the
    /// interview had stored, and endpoint 0 — which reported nothing, because
    /// nothing on it changed — was announced as removed.
    #[test]
    fn a_subscription_report_does_not_erase_what_it_does_not_mention() {
        let context = context_with_node();

        let mut interviewed = AttributesData::new();
        interviewed.insert("0/40/1".into(), json!("Shelly"));
        interviewed.insert("0/40/3".into(), json!("Shelly Plug S Gen3"));
        interviewed.insert("1/5/3".into(), json!(false));
        interviewed.insert("1/6/0".into(), json!(false));
        publish_changes(&context, 1, interviewed, Coverage::Complete);

        let events = context.events.subscribe();

        // What the device actually sent when its button was pressed.
        let mut report = AttributesData::new();
        report.insert("1/6/0".into(), json!(true));
        publish_changes(&context, 1, report, Coverage::Partial);

        let node = context.nodes.get(1).unwrap();
        assert_eq!(
            node.attributes.len(),
            4,
            "the report replaced the node instead of updating it: {:?}",
            node.attributes
        );
        assert_eq!(node.attributes.get("1/6/0"), Some(&json!(true)));
        assert_eq!(node.attributes.get("0/40/1"), Some(&json!("Shelly")));

        let seen: Vec<String> = std::iter::from_fn(|| events.try_recv().ok())
            .map(|event| event.name().to_string())
            .collect();
        assert!(
            !seen.iter().any(|name| name == "endpoint_removed"),
            "a delta cannot remove an endpoint: {:?}",
            seen
        );
        assert_eq!(seen, vec!["attribute_updated", "node_updated"]);
    }

    #[test]
    fn busy_retry_honours_the_advertised_wait_and_backs_off() {
        assert_eq!(busy_retry_delay(1, 0), Duration::from_secs(1));
        assert_eq!(busy_retry_delay(3, 0), Duration::from_secs(4));
        assert_eq!(busy_retry_delay(9, 0), Duration::from_secs(32));
        assert_eq!(busy_retry_delay(1, 65535), Duration::from_millis(65535));
        assert_eq!(busy_retry_delay(9, 2000), Duration::from_secs(32));
    }

    #[test]
    fn busy_wait_is_read_from_the_error_details() {
        let busy = ApiError::new(ProtocolError::NodeNotReady, "Node 9 CASE busy; retry after 65535 ms");
        assert_eq!(busy_wait_ms(&busy), Some(65535));
        let other = ApiError::new(ProtocolError::NodeNotReady, "Node 9 is not ready: RxTimeout");
        assert_eq!(busy_wait_ms(&other), None);
    }

    #[test]
    fn polling_an_unknown_node_is_harmless() {
        let context = context_with_node();
        let events = context.events.subscribe();
        mark_available(&context, 99, true);
        publish_changes(&context, 99, AttributesData::new(), Coverage::Complete);
        assert!(events.try_recv().is_err());
    }

    #[test]
    fn offline_nodes_are_polled_less_often() {
        let config = MonitorConfig::default();
        assert!(config.offline_interval > config.interval);
    }

    #[test]
    fn offline_retries_start_soon_and_back_off_to_the_ceiling() {
        let ceiling = Duration::from_secs(300);
        assert_eq!(offline_retry_delay(1, ceiling), Duration::from_secs(15));
        assert_eq!(offline_retry_delay(2, ceiling), Duration::from_secs(30));
        assert_eq!(offline_retry_delay(3, ceiling), Duration::from_secs(60));
        assert_eq!(offline_retry_delay(4, ceiling), Duration::from_secs(120));
        assert_eq!(offline_retry_delay(5, ceiling), ceiling);
        assert_eq!(offline_retry_delay(20, ceiling), ceiling);
        // A configured ceiling below a step is still respected.
        assert_eq!(
            offline_retry_delay(1, Duration::from_secs(10)),
            Duration::from_secs(10)
        );
    }
}
