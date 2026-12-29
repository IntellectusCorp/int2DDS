use log::{debug, trace};

use crate::{
    common::builtin::topic::subscription_builtin_topic_data::SubscriptionBuiltinTopicData,
    rtps::{
        common::{
            locator::{Locator, LOCATOR_KIND_UDP_V4},
            sequence::SequenceNumber,
        },
        entities::history::cache_change::CacheChange,
    },
};

/// Whether a matched remote Reader can be served over multicast, and on which group.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ReaderMulticastVerdict {
    Eligible { group_locator: Locator },
    Ineligible,
}

fn names_an_ipv4_group(locator: &Locator) -> bool {
    locator.kind() == LOCATOR_KIND_UDP_V4 && locator.to_ip_v4_addr().is_multicast()
}

pub(crate) fn evaluate_reader_multicast(
    subscription: &SubscriptionBuiltinTopicData,
    has_content_filter: bool,
    is_reachable: impl Fn(&Locator, &[Locator]) -> bool,
) -> ReaderMulticastVerdict {
    if has_content_filter {
        trace!("[Multicast] Reader {} not eligible: content filter", subscription.endpoint_guid());
        return ReaderMulticastVerdict::Ineligible;
    }

    // A Reader advertising several groups is served by its first reachable one: one copy
    // reaches it either way, and one group per Reader keeps the groups from splitting.
    let advertised_groups = subscription.multicast_locators();
    let reader_unicast_locators = subscription.unicast_locators();
    let Some(group_locator) = advertised_groups.iter().find(|locator| {
        names_an_ipv4_group(locator) && is_reachable(locator, reader_unicast_locators)
    }) else {
        trace!(
            "[Multicast] Reader {} not eligible: none of its {} advertised group(s) is reachable",
            subscription.endpoint_guid(),
            advertised_groups.len()
        );
        return ReaderMulticastVerdict::Ineligible;
    };

    trace!(
        "[Multicast] Reader {} eligible on {} of its {} advertised group(s)",
        subscription.endpoint_guid(),
        group_locator,
        advertised_groups.len()
    );

    ReaderMulticastVerdict::Eligible { group_locator: group_locator.clone() }
}

/// Keep, among the Readers a multicast DATA reached, the ones listening on the group it
/// arrived on. `joined_groups` lends the group locators each Reader joined.
pub(crate) fn readers_listening_on<R>(
    mut candidates: Vec<R>,
    arrival_group: &Locator,
    joined_groups: impl Fn(&R) -> &[Locator],
) -> Vec<R> {
    candidates.retain(|reader| {
        let is_listening = joined_groups(reader)
            .iter()
            .any(|locator| names_an_ipv4_group(locator) && locator == arrival_group);

        if !is_listening {
            trace!(
                "[Multicast] A Reader does not listen on {}, skipping the datagram",
                arrival_group
            );
        }

        is_listening
    });
    candidates
}

pub(crate) struct MulticastGroup<K> {
    pub(crate) locator: Locator,
    pub(crate) reader_list: Vec<K>,
}

/// Split send targets into multicast groups, handing each target that no group can serve to
/// `on_unicast_only` as it is met. The subscription borrowed from a target is released
/// before the target moves on, so a target may be a mutable handle on the same data.
pub(crate) fn group_targets_by_multicast<K, M>(
    targets: impl IntoIterator<Item = K>,
    subscription_of: impl Fn(&K) -> (&SubscriptionBuiltinTopicData, bool),
    is_reachable: impl Fn(&Locator, &[Locator]) -> bool,
    mut into_member: impl FnMut(K) -> M,
    mut on_unicast_only: impl FnMut(K),
) -> Vec<MulticastGroup<M>> {
    let mut groups: Vec<MulticastGroup<M>> = Vec::new();
    let mut unicast_only_count = 0usize;

    for target in targets {
        let verdict = {
            let (subscription, has_content_filter) = subscription_of(&target);
            evaluate_reader_multicast(subscription, has_content_filter, &is_reachable)
        };
        let ReaderMulticastVerdict::Eligible { group_locator: locator } = verdict else {
            unicast_only_count += 1;
            on_unicast_only(target);
            continue;
        };

        let member = into_member(target);
        match groups.iter_mut().find(|group| group.locator == locator) {
            Some(group) => group.reader_list.push(member),
            None => groups.push(MulticastGroup { locator, reader_list: vec![member] }),
        }
    }

    // Silent while nothing is grouped, so a deployment without multicast stays quiet.
    if !groups.is_empty() {
        debug!(
            "[Multicast] {} group(s) formed, {} target(s) stay unicast-only",
            groups.len(),
            unicast_only_count
        );
        for group in &groups {
            debug!(
                "[Multicast] Group {} serves {} target(s)",
                group.locator,
                group.reader_list.len()
            );
        }
    }

    groups
}

pub(crate) fn group_start_sequence_number(
    member_starts: impl IntoIterator<Item = SequenceNumber>,
) -> SequenceNumber {
    member_starts.into_iter().max().unwrap_or(SequenceNumber::UNKNOWN)
}

/// Whether one datagram can serve the whole group for this change.
pub(crate) fn group_can_carry_change(change: &CacheChange, group_sent_sn: SequenceNumber) -> bool {
    // A hole means changes in between were skipped without the group recording them as sent.
    let follows_a_hole =
        group_sent_sn != SequenceNumber::UNKNOWN && change.sequence_number() > group_sent_sn + 1;

    if follows_a_hole {
        trace!(
            "[Multicast] SN {} not eligible: sits above a hole left by SN {}",
            change.sequence_number(),
            group_sent_sn + 1
        );
        return false;
    }

    true
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;
    use crate::{
        common::instance_handle::InstanceHandle,
        infrastructure::qos_policy::{DurabilityQosPolicyKind, ReliabilityQosPolicyKind},
        rtps::common::{
            entity_id::EntityId, entity_kind::EntityKind, guid::Guid, sequence::SequenceNumber,
            types::ChangeKind,
        },
        subscription::qos::{DataReaderQos, SubscriberQos},
        topic::qos::TopicQos,
    };

    const USER_TRAFFIC_MULTICAST_PORT: u32 = 7401;

    fn group_locator(last_octet: u8) -> Locator {
        Locator::from_ip_v4_addr_and_port(
            &Ipv4Addr::new(239, 255, 0, last_octet),
            USER_TRAFFIC_MULTICAST_PORT,
        )
    }

    fn group_named<'a>(
        targets: impl IntoIterator<Item = (&'static str, &'a SubscriptionBuiltinTopicData, bool)>,
        is_reachable: impl Fn(&Locator, &[Locator]) -> bool,
    ) -> (Vec<MulticastGroup<&'static str>>, Vec<&'static str>) {
        let mut unicast_only = Vec::new();
        let groups = group_targets_by_multicast(
            targets,
            |&(_, subscription, has_content_filter)| (subscription, has_content_filter),
            is_reachable,
            |(name, _, _)| name,
            |(name, _, _)| unicast_only.push(name),
        );
        (groups, unicast_only)
    }

    fn subscription_with_groups(groups: &[Locator]) -> SubscriptionBuiltinTopicData {
        let mut subscription = SubscriptionBuiltinTopicData::default();
        for group in groups {
            subscription.add_multicast_locator(group.clone());
        }
        subscription
    }

    fn writer_guid() -> Guid {
        Guid::new([1; 12], EntityId::new([0, 0, 1], EntityKind::USER_DEFINED_WRITER_WITH_KEY))
    }

    fn change_with_sn(sn: i64) -> CacheChange {
        CacheChange::new(
            ChangeKind::Alive,
            writer_guid(),
            InstanceHandle::default(),
            SequenceNumber::from_i64(sn),
            vec![0; 16],
            None,
        )
    }

    fn sn(value: i64) -> SequenceNumber {
        SequenceNumber::from_i64(value)
    }

    type NamedReader = (&'static str, Vec<Locator>);

    fn joined_groups(reader: &NamedReader) -> &[Locator] {
        &reader.1
    }

    fn names(readers: Vec<NamedReader>) -> Vec<&'static str> {
        readers.into_iter().map(|(name, _)| name).collect()
    }

    #[test]
    fn a_reader_without_a_group_is_not_selected_for_an_arriving_datagram() {
        let arrival_group = group_locator(1);
        let other_group = group_locator(2);

        let selected = readers_listening_on(
            vec![
                ("on_arrival_group", vec![arrival_group.clone()]),
                ("on_other_group", vec![other_group]),
                ("unicast_only", Vec::new()),
            ],
            &arrival_group,
            joined_groups,
        );

        assert_eq!(names(selected), vec!["on_arrival_group"]);
    }

    #[test]
    fn every_reader_on_the_arriving_group_is_selected() {
        let arrival_group = group_locator(1);

        let selected = readers_listening_on(
            vec![("first", vec![arrival_group.clone()]), ("second", vec![arrival_group.clone()])],
            &arrival_group,
            joined_groups,
        );

        assert_eq!(names(selected), vec!["first", "second"]);
    }

    #[test]
    fn reader_without_group_is_ineligible() {
        let subscription = subscription_with_groups(&[]);

        assert_eq!(
            evaluate_reader_multicast(&subscription, false, |_, _| true),
            ReaderMulticastVerdict::Ineligible
        );
    }

    #[test]
    fn reader_with_reachable_group_is_eligible() {
        let group = group_locator(1);
        let subscription = subscription_with_groups(std::slice::from_ref(&group));

        assert_eq!(
            evaluate_reader_multicast(&subscription, false, |_, _| true),
            ReaderMulticastVerdict::Eligible { group_locator: group }
        );
    }

    #[test]
    fn reader_whose_groups_are_all_unreachable_is_ineligible() {
        let subscription = subscription_with_groups(&[group_locator(1), group_locator(2)]);

        assert_eq!(
            evaluate_reader_multicast(&subscription, false, |_, _| false),
            ReaderMulticastVerdict::Ineligible
        );
    }

    #[test]
    fn unreachable_groups_are_dropped_from_the_verdict() {
        let reachable = group_locator(1);
        let unreachable = group_locator(2);
        let subscription = subscription_with_groups(&[reachable.clone(), unreachable.clone()]);

        assert_eq!(
            evaluate_reader_multicast(&subscription, false, |locator, _| locator != &unreachable),
            ReaderMulticastVerdict::Eligible { group_locator: reachable }
        );
    }

    #[test]
    fn content_filtered_reader_is_ineligible() {
        let subscription = subscription_with_groups(&[group_locator(1)]);

        assert_eq!(
            evaluate_reader_multicast(&subscription, true, |_, _| true),
            ReaderMulticastVerdict::Ineligible
        );
    }

    #[test]
    fn best_effort_transient_local_reader_stays_eligible() {
        let mut reader_qos = DataReaderQos::default();
        reader_qos.reliability.kind = ReliabilityQosPolicyKind::BestEffort;
        reader_qos.durability.kind = DurabilityQosPolicyKind::TransientLocal;

        let group = group_locator(1);
        let mut subscription = SubscriptionBuiltinTopicData::new(
            &reader_qos,
            &SubscriberQos::default(),
            &TopicQos::default(),
        );
        subscription.add_multicast_locator(group.clone());

        assert_eq!(
            evaluate_reader_multicast(&subscription, false, |_, _| true),
            ReaderMulticastVerdict::Eligible { group_locator: group }
        );
    }

    #[test]
    fn targets_sharing_a_group_land_in_one_group() {
        let group = group_locator(1);
        let subscription = subscription_with_groups(std::slice::from_ref(&group));

        let (groups, unicast_only) =
            group_named([("a", &subscription, false), ("b", &subscription, false)], |_, _| true);

        assert!(unicast_only.is_empty());
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].locator, group);
        assert_eq!(groups[0].reader_list, vec!["a", "b"]);
    }

    #[test]
    fn targets_of_different_groups_stay_apart() {
        let first = subscription_with_groups(&[group_locator(1)]);
        let second = subscription_with_groups(&[group_locator(2)]);

        let (groups, _) = group_named([("a", &first, false), ("b", &second, false)], |_, _| true);

        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].locator, group_locator(1));
        assert_eq!(groups[0].reader_list, vec!["a"]);
        assert_eq!(groups[1].locator, group_locator(2));
        assert_eq!(groups[1].reader_list, vec!["b"]);
    }

    #[test]
    fn ineligible_target_goes_to_unicast_only() {
        let with_group = subscription_with_groups(&[group_locator(1)]);
        let without_group = subscription_with_groups(&[]);

        let (groups, unicast_only) = group_named(
            [("a", &with_group, false), ("b", &without_group, false), ("c", &with_group, true)],
            |_, _| true,
        );

        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].reader_list, vec!["a"]);
        assert_eq!(unicast_only, vec!["b", "c"]);
    }

    #[test]
    fn target_is_keyed_by_its_first_reachable_group() {
        let unreachable = group_locator(1);
        let reachable = group_locator(2);
        let both = subscription_with_groups(&[unreachable.clone(), reachable.clone()]);
        let only_second = subscription_with_groups(std::slice::from_ref(&reachable));

        let (groups, _) =
            group_named([("a", &both, false), ("b", &only_second, false)], |locator, _| {
                locator != &unreachable
            });

        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].locator, reachable);
        assert_eq!(groups[0].reader_list, vec!["a", "b"]);
    }

    #[test]
    fn group_with_no_member_starts_from_unknown() {
        assert_eq!(group_start_sequence_number([]), SequenceNumber::UNKNOWN);
    }

    #[test]
    fn group_starts_from_the_furthest_served_member() {
        assert_eq!(group_start_sequence_number([sn(3), sn(7), sn(5)]), sn(7));
    }

    #[test]
    fn a_member_that_was_never_served_does_not_pull_the_group_start_down() {
        assert_eq!(group_start_sequence_number([SequenceNumber::UNKNOWN, sn(4)]), sn(4));
    }

    #[test]
    fn group_carries_the_change_right_above_where_it_stands() {
        assert!(group_can_carry_change(&change_with_sn(5), sn(4)));
    }

    #[test]
    fn group_refuses_a_change_that_sits_above_a_hole() {
        assert!(!group_can_carry_change(&change_with_sn(7), sn(4)));
    }

    #[test]
    fn a_group_that_never_sent_reads_no_hole_below_its_first_change() {
        assert!(group_can_carry_change(&change_with_sn(9), SequenceNumber::UNKNOWN));
    }

    #[test]
    fn a_unicast_address_advertised_as_a_group_is_refused() {
        let subscription = subscription_with_groups(&[Locator::from_ip_v4_addr_and_port(
            &Ipv4Addr::new(192, 168, 0, 37),
            USER_TRAFFIC_MULTICAST_PORT,
        )]);

        assert_eq!(
            evaluate_reader_multicast(&subscription, false, |_, _| true),
            ReaderMulticastVerdict::Ineligible
        );
    }

    #[test]
    fn a_group_is_taken_from_behind_an_address_that_names_none() {
        let group = group_locator(1);
        let subscription = subscription_with_groups(&[
            Locator::from_ip_v4_addr_and_port(
                &Ipv4Addr::new(192, 168, 0, 37),
                USER_TRAFFIC_MULTICAST_PORT,
            ),
            group.clone(),
        ]);

        assert_eq!(
            evaluate_reader_multicast(&subscription, false, |_, _| true),
            ReaderMulticastVerdict::Eligible { group_locator: group }
        );
    }

    #[test]
    fn group_carries_a_fragmented_change_it_stands_right_below() {
        let mut change = change_with_sn(5);
        change.apply_fragmentation(4, 4);

        assert!(group_can_carry_change(&change, sn(4)));
    }
}
