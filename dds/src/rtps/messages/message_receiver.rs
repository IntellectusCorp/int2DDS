//! RTPS message reception and processing.
//!
//! This module handles receiving RTPS messages from the network, parsing them,
//! and dispatching submessages to appropriate readers and writers for processing.

use super::{
    rtps_messages::RtpsMessage,
    submessages::info::{InfoDestination, InfoReply, InfoSource, InfoTimestamp},
};
use crate::rtps::transport::tls::identity::IDENTITY_LEN;
use crate::rtps::transport::tls::policy::TlsPolicyHandle;
use crate::{
    infrastructure::qos_policy::UserDataQosPolicy,
    rtps::common::parameters::{ParameterValue, PlCdrParameter as Parameter},
    rtps::common::types::DomainId,
    rtps::{
        builtin::data::{
            builtin_endpoint_set::BuiltinEndpointSet,
            spdp_discovered_participant_data::SPDPDiscoveredParticipantData,
        },
        common::{
            entity_id::EntityId,
            guid::{Guid, GuidPrefix, GUIDPREFIX_UNKNOWN},
            locator::{
                udp_locator_kind, Locator, LOCATOR_ADDRESS_INVALID, LOCATOR_INVALID,
                LOCATOR_PORT_INVALID,
            },
            parameters::{ParameterId, ParameterId as CommonParameterId, ParameterList},
            rtps_error_code::{RtpsError, RtpsErrorCode, RtpsResult},
            time::{RtpsDuration, RtpsTime},
            types::{
                ProtocolVersion, VendorId, RTPS_HEADER_LENGTH, VENDORID_INT2, VENDORID_UNKNOWN,
            },
        },
        messages::{
            header::Header,
            submessage::Submessage,
            submessage_body::SubmessageBody,
            submessage_data_participant::deserialize_submessage_participant_data,
            submessage_header::SubmessageHeader,
            submessages::{
                ack_nack::AckNack, data::Data, data_frag::DataFrag, gap::Gap, heartbeat::Heartbeat,
                heartbeat_frag::HeartbeatFrag, info::InfoReplyIp4, nack_frag::NackFrag,
            },
        },
        transport::udp::recv_arena::MAX_UDP_PACKET_BYTES,
    },
    serialize::pl_cdr::parse_discovery_data,
};
use bytes::Bytes;
use core::net::SocketAddr;
use log::{debug, error, warn};
use smallvec::SmallVec;
use speedy::Readable;
use std::sync::Arc;

/// Enum representing parsed RTPS submessage (including header and body)
#[derive(Debug)]
pub enum TypedSubmessage<'a> {
    Heartbeat(&'a SubmessageHeader, &'a Heartbeat),
    AckNack(&'a SubmessageHeader, &'a AckNack),
    Data(&'a SubmessageHeader, &'a Data<'static>, Option<RtpsTime>),
    DataFrag(&'a SubmessageHeader, &'a DataFrag<'static>, Option<RtpsTime>),
    NackFrag(&'a SubmessageHeader, &'a NackFrag),
    HeartbeatFrag(&'a SubmessageHeader, &'a HeartbeatFrag),
    Gap(&'a SubmessageHeader, &'a Gap),
}

#[allow(dead_code)]
#[derive(Clone)]
pub(crate) struct MessageReceiver {
    source_version: ProtocolVersion,
    source_vendor_id: VendorId,
    source_guid_prefix: GuidPrefix,
    dest_guid_prefix: GuidPrefix,
    participant_guid_prefix: GuidPrefix,
    // RTPS 8.3.4 Receiver state. Maintained per the spec but not read by anything yet, so as
    // `Vec` these were two heap allocations on every received datagram for nothing. Inline
    // capacity 1, not the 4 used elsewhere for structured elements: every writer here stores
    // exactly one locator, and only an INFO_REPLY carrying a longer list ever spills.
    unicast_reply_locator_list: SmallVec<[Locator; 1]>,
    multicast_reply_locator_list: SmallVec<[Locator; 1]>,
    have_timestamp: bool,
    timestamp: RtpsTime,
    rtps_message: Option<Arc<RtpsMessage<'static>>>,
    sender_addr: SocketAddr, // for extended discovery message
    arrival_multicast_group: Option<Locator>,
    // Identity of the certificate the message's connection authenticated with.
    peer_identity: Option<[u8; IDENTITY_LEN]>,
    identity_required: bool,
    tls_policy: Option<Arc<TlsPolicyHandle>>,
}

#[allow(dead_code)]
impl MessageReceiver {
    // 8.3.4 Initial state of Receiver
    pub(crate) fn new(participant_guid_prefix: GuidPrefix, from_addr: &SocketAddr) -> Self {
        let locator_kind = udp_locator_kind(&from_addr.ip());

        Self::new_with_locator_kind(participant_guid_prefix, from_addr, locator_kind)
    }

    // Initial state of a Receiver whose reply locators carry the kind of the
    // transport the message arrived on.
    pub(crate) fn new_with_locator_kind(
        participant_guid_prefix: GuidPrefix,
        from_addr: &SocketAddr,
        locator_kind: i32,
    ) -> Self {
        let source_address = Locator::from_ip(from_addr.ip(), LOCATOR_PORT_INVALID).address;

        Self {
            source_version: ProtocolVersion::PROTOCOLVERSION,
            source_vendor_id: VENDORID_UNKNOWN,
            source_guid_prefix: GUIDPREFIX_UNKNOWN,
            dest_guid_prefix: participant_guid_prefix,
            participant_guid_prefix,
            unicast_reply_locator_list: SmallVec::from_buf([Locator::new(
                locator_kind,
                LOCATOR_PORT_INVALID,
                source_address,
            )]),
            multicast_reply_locator_list: SmallVec::from_buf([Locator::new(
                locator_kind,
                LOCATOR_PORT_INVALID,
                LOCATOR_ADDRESS_INVALID,
            )]),
            have_timestamp: false,
            timestamp: RtpsTime::INVALID,
            rtps_message: None,
            sender_addr: *from_addr,
            arrival_multicast_group: None,
            peer_identity: None,
            identity_required: false,
            tls_policy: None,
        }
    }

    /// When `required`, the header prefix has to carry `peer_identity` in bytes
    /// 2..8, or the whole message is refused.
    pub(crate) fn authenticate(
        &mut self,
        required: bool,
        peer_identity: Option<[u8; IDENTITY_LEN]>,
        tls_policy: Option<Arc<TlsPolicyHandle>>,
    ) {
        self.identity_required = required;
        self.peer_identity = peer_identity;
        self.tls_policy = tls_policy;
    }

    fn owns_prefix(&self, prefix: GuidPrefix) -> bool {
        !self.identity_required
            || self.peer_identity.is_some_and(|identity| prefix[2..8] == identity)
    }

    /// Whether `guid` belongs to the sender itself, the only participant an
    /// authenticated sender may announce or terminate.
    pub(crate) fn sender_owns(&self, guid: Guid) -> bool {
        !self.identity_required
            || self
                .rtps_message
                .as_ref()
                .is_some_and(|message| message.header.guid_prefix() == guid.prefix())
    }

    /// Reports the refusal to the TLS policy as well as building the error:
    /// every refusal passes here, and most callers discard the error.
    pub(crate) fn unauthenticated(&self, prefix: GuidPrefix) -> RtpsError {
        if let Some(policy) = &self.tls_policy {
            policy.report_identity_mismatch(self.sender_addr, self.peer_identity, prefix);
        }
        RtpsError::new(
            RtpsErrorCode::UnauthenticatedSource,
            format!(
                "prefix {} does not belong to the certificate of {}",
                Guid::guid_prefix_to_string(&prefix),
                self.sender_addr
            ),
        )
    }

    pub(crate) fn new_multicast(
        participant_guid_prefix: GuidPrefix,
        from_addr: &SocketAddr,
        group_locator: Locator,
    ) -> Self {
        Self {
            arrival_multicast_group: Some(group_locator),
            ..Self::new(participant_guid_prefix, from_addr)
        }
    }

    pub(crate) fn arrival_multicast_group(&self) -> Option<&Locator> {
        self.arrival_multicast_group.as_ref()
    }

    pub(crate) fn get_source_timestamp(&self) -> Option<RtpsTime> {
        if self.have_timestamp {
            Some(self.timestamp)
        } else {
            None
        }
    }

    pub(crate) fn get_source_guid_prefix(&self) -> GuidPrefix {
        self.source_guid_prefix
    }

    pub(crate) fn sender_addr(&self) -> SocketAddr {
        self.sender_addr
    }

    // 8.3.6.4 Change in state of Receiver
    #[allow(clippy::wrong_self_convention)]
    pub(crate) fn from_header(mut self, header: Header) {
        self.source_guid_prefix = header.guid_prefix();
        self.source_version = header.version();
        self.source_vendor_id = header.vendor_id();
        self.have_timestamp = false;
    }

    // 8.3.8.8.4 Change in state of Receiver
    #[allow(clippy::wrong_self_convention)]
    pub(crate) fn from_destination(&mut self, info_destination: &InfoDestination) {
        // If there is a specified destination other than the current participant's GUID prefix, set the destination to that GUID prefix
        if info_destination.guid_prefix() != GUIDPREFIX_UNKNOWN {
            self.dest_guid_prefix = info_destination.guid_prefix()
        }
        // Restore the destination back to the current participant's GUID, which may have been changed by a previous InfoDestination
        else {
            self.dest_guid_prefix = self.participant_guid_prefix;
        }
    }

    // 8.3.8.9.4 Change in state of Receiver
    #[allow(clippy::wrong_self_convention)]
    pub(crate) fn from_reply(
        &mut self,
        info_reply_header: &SubmessageHeader,
        info_reply: &InfoReply,
    ) {
        self.unicast_reply_locator_list =
            info_reply.unicast_locator_list().iter().cloned().collect();
        if let Some(true) = info_reply_header.multicast_flag() {
            self.multicast_reply_locator_list =
                info_reply.multicast_locator_list().iter().cloned().collect();
        } else {
            self.multicast_reply_locator_list.clear();
        }
    }

    // 9.4.5.14
    #[allow(clippy::wrong_self_convention)]
    pub(crate) fn from_reply_ip4(
        &mut self,
        info_reply_ip4_header: &SubmessageHeader,
        info_reply_ip4: &InfoReplyIp4,
    ) {
        if let Some(endianness) = info_reply_ip4_header.endianness_flag() {
            self.unicast_reply_locator_list.clear();
            self.unicast_reply_locator_list
                .push(info_reply_ip4.unicast_locator().to_locator(endianness));
            self.multicast_reply_locator_list.clear();
            if let Some(locator) = info_reply_ip4.multicast_locator() {
                self.multicast_reply_locator_list.push(locator.to_locator(endianness));
            }
        }
    }

    // 8.3.8.10.4 Change in state of Receiver
    #[allow(clippy::wrong_self_convention)]
    pub(crate) fn from_source(&mut self, info_source: &InfoSource) {
        self.source_guid_prefix = info_source.guid_prefix();
        self.source_version = info_source.protocol_version();
        self.source_vendor_id = info_source.vendor_id();
        self.unicast_reply_locator_list.clear();
        self.unicast_reply_locator_list.push(LOCATOR_INVALID);
        self.multicast_reply_locator_list.clear();
        self.multicast_reply_locator_list.push(LOCATOR_INVALID);
        self.have_timestamp = false
    }

    #[allow(clippy::wrong_self_convention)]
    pub(crate) fn from_timestamp(
        &mut self,
        info_timestamp_header: &SubmessageHeader,
        info_timestamp: &InfoTimestamp,
    ) {
        match info_timestamp_header.invalidate_flag() {
            Some(false) => {
                self.have_timestamp = true;

                let seconds = info_timestamp.seconds();
                self.timestamp = if seconds >= 0 {
                    RtpsTime::new(seconds as u32, info_timestamp.fraction())
                } else {
                    RtpsTime::INVALID
                };
            }
            _ => {
                self.have_timestamp = false;
            }
        }
    }

    pub(crate) fn invalidate_timestamp(&mut self) {
        self.have_timestamp = false;
    }

    pub(crate) fn init(&mut self, buffer: &Bytes) -> RtpsResult<Arc<RtpsMessage<'static>>> {
        if buffer.len() < RTPS_HEADER_LENGTH as usize {
            return Err(RtpsError::new(
                RtpsErrorCode::BufferTooShortForRtpsHeader,
                format!("Buffer too short to contain RTPS header: {}", buffer.len()),
            ));
        }
        if &buffer[0..4] != b"RTPS" {
            return Err(RtpsError::new(RtpsErrorCode::InvalidRtpsMagic, None));
        }

        let header: Header = Header::read_from_buffer(buffer)
            .map_err(|e| RtpsError::new(RtpsErrorCode::InvalidRtpsHeader, e.to_string()))?;
        if !header.is_valid() {
            return Err(RtpsError::new(RtpsErrorCode::InvalidRtpsHeader, None));
        }
        if !self.owns_prefix(header.guid_prefix()) {
            return Err(self.unauthenticated(header.guid_prefix()));
        }

        let mut message = RtpsMessage::new(header);
        let mut submessages_buffer: Bytes = buffer.slice(RTPS_HEADER_LENGTH as usize..);

        // info!("#### header {:?}", message);

        // submessage loop
        while !submessages_buffer.is_empty() {
            let before = submessages_buffer.len();
            if let Ok(Some(submessage)) =
                Submessage::read_from_buffer(self, &mut submessages_buffer)
            {
                // info!("#### submessage {:?}", submessage);
                message.submessages.push(submessage);
            }
            // A header whose length runs past the datagram returns before consuming anything,
            // and this loop would then spin on the same bytes forever.
            if submessages_buffer.len() == before {
                break;
            }
        }

        self.rtps_message = Some(Arc::new(message));
        match &self.rtps_message {
            Some(rtps_message) => RtpsResult::Ok(Arc::clone(rtps_message)),
            None => RtpsResult::Err(RtpsError::new(RtpsErrorCode::InvalidRtpsHeader, None)),
        }
    }

    pub(crate) fn extract_participant_proxy_data(
        &self,
        domain_id: DomainId,
    ) -> Option<(SPDPDiscoveredParticipantData, Option<ParameterList>)> {
        let log_on = false;
        if log_on {
            debug!("Starting to extract participant proxy data for domain_id: {}", domain_id);
        }

        match &self.rtps_message {
            Some(rtps_message) => {
                let header = rtps_message.header;
                if log_on {
                    debug!("RTPS message header: {:?}", header);
                }

                let mut spdp_discovered_participant_data = SPDPDiscoveredParticipantData::new(
                    domain_id,
                    header.guid_prefix(),
                    BuiltinEndpointSet::default(),
                );

                let submessages = &rtps_message.submessages;
                if log_on {
                    debug!("Processing {} submessages", submessages.len());
                }

                let mut inline_qos_params: Option<ParameterList> = None;
                let mut carries_spdp_data = false;

                for (index, submessage) in submessages.iter().enumerate() {
                    if log_on {
                        debug!("Processing submessage {}: {}", index, submessage.header);
                    }

                    match &submessage.body {
                        SubmessageBody::Data(data) => {
                            if data.writer_id != EntityId::SPDP_BUILTIN_PARTICIPANT_WRITER {
                                continue;
                            }
                            carries_spdp_data = true;

                            inline_qos_params = data.inline_qos();

                            if log_on {
                                debug!(
                                    "Found Data submessage, serialized data length: {} bytes",
                                    data.serialized_data().len()
                                );
                            }

                            match parse_discovery_data(&data.serialized_data()[..]) {
                                Ok(parameters) => {
                                    if log_on {
                                        debug!(
                                            "Successfully parsed {} parameters using PL-CDR",
                                            parameters.len()
                                        );
                                    }

                                    // Log parsed parameters
                                    for (param_index, parameter) in parameters.iter().enumerate() {
                                        if log_on {
                                            debug!(
                                                "Parameter {}: ID=0x{:04X}, Value={:?}",
                                                param_index, parameter.id as u16, parameter.value
                                            );
                                        }
                                    }

                                    self.process_discovery_parameters(
                                        &parameters,
                                        &mut spdp_discovered_participant_data,
                                        header.vendor_id(),
                                    );
                                }
                                Err(e) => {
                                    error!("Failed to parse discovery data with pl_cdr: {}", e);
                                    error!("Falling back to legacy parser");

                                    self.fallback_parse_data(
                                        data,
                                        &mut spdp_discovered_participant_data,
                                    );
                                }
                            }
                        }
                        SubmessageBody::InfoTimestamp(info_timestamp) => {
                            if log_on {
                                debug!("Found InfoTimestamp submessage: {:?}", info_timestamp);
                            }
                        }
                        _ => {
                            if log_on {
                                debug!("Found other submessage type: {:?}", submessage.body);
                            }
                        }
                    }
                }

                if log_on {
                    debug!("Successfully extracted participant proxy data");
                    debug!(
                        "Final SPDP data: domain_id={}, guid_prefix={}",
                        domain_id,
                        Guid::guid_prefix_to_string(&header.guid_prefix())
                    );
                }

                // Only SPDP data may produce a participant: without it the
                // result would carry no locators and no builtin endpoints.
                if !carries_spdp_data {
                    return None;
                }

                Some((spdp_discovered_participant_data, inline_qos_params))
            }
            None => {
                if log_on {
                    error!("No RTPS message available for participant proxy data extraction");
                }
                None
            }
        }
    }

    pub(crate) fn timestamp(&self) -> Option<RtpsTime> {
        if self.have_timestamp {
            Some(self.timestamp)
        } else {
            None
        }
    }

    pub(crate) fn source_guid_prefix(&self) -> GuidPrefix {
        self.source_guid_prefix
    }

    pub(crate) fn rtps_message_header(&self) -> Option<&Header> {
        self.rtps_message.as_ref().map(|msg| &msg.header)
    }

    pub(crate) fn is_dst_me(&self, guid_prefix: GuidPrefix) -> bool {
        // self.dest_guid_prefix is set from InfoDestination submessage,
        // check from_destination()
        self.dest_guid_prefix == guid_prefix
    }

    // Smallest post-doubling SO_RCVBUF a peer sizing for one datagram could
    // report; below this a window computed from it would divide toward zero.
    const MIN_PLAUSIBLE_RECEIVE_BUFFER_BYTES: usize = 2 * MAX_UDP_PACKET_BYTES;

    // Header vendor id, not the payload's PidVendorId parameter - the latter's
    // order relative to PidReceiveBufferSize in the list isn't guaranteed.
    fn process_discovery_parameters(
        &self,
        parameters: &[Parameter],
        spdp_data: &mut SPDPDiscoveredParticipantData,
        sender_vendor_id: VendorId,
    ) {
        let log_on = false;
        if log_on {
            debug!("Processing {} discovery parameters", parameters.len());
        }

        for (index, parameter) in parameters.iter().enumerate() {
            match &parameter.value {
                ParameterValue::Locator(locator) => {
                    let rtps_locator = self.convert_locator(locator);

                    if !rtps_locator.is_port_valid() {
                        log::warn!(
                            "Ignoring locator {} with port {} out of range in parameter 0x{:04X}",
                            rtps_locator,
                            rtps_locator.port(),
                            parameter.id as u16
                        );
                        continue;
                    }

                    match parameter.id {
                        CommonParameterId::PidMetatrafficUnicastLocator => {
                            if log_on {
                                debug!(
                                    "Parameter {}: Adding metatraffic unicast locator: {}",
                                    index, rtps_locator
                                );
                            }
                            spdp_data.add_metatraffic_unicast_locator(rtps_locator);
                        }
                        CommonParameterId::PidMetatrafficMulticastLocator => {
                            if log_on {
                                debug!(
                                    "Parameter {}: Adding metatraffic multicast locator: {}",
                                    index, rtps_locator
                                );
                            }
                            spdp_data.add_metatraffic_multicast_locator(rtps_locator);
                        }
                        CommonParameterId::PidDefaultUnicastLocator => {
                            if log_on {
                                debug!(
                                    "Parameter {}: Adding default unicast locator: {}",
                                    index, rtps_locator
                                );
                            }
                            spdp_data.add_default_unicast_locator(rtps_locator);
                        }
                        CommonParameterId::PidDefaultMulticastLocator => {
                            if log_on {
                                debug!(
                                    "Parameter {}: Adding default multicast locator: {}",
                                    index, rtps_locator
                                );
                            }
                            spdp_data.add_default_multicast_locator(rtps_locator);
                        }
                        _ => {
                            if log_on {
                                debug!(
                                    "Parameter {}: Unhandled locator parameter ID: 0x{:04X}",
                                    index, parameter.id as u16
                                );
                            }
                        }
                    }
                }
                ParameterValue::VendorId(vendor_id) => {
                    if log_on {
                        debug!(
                            "Parameter {}: Setting vendor ID: {:02X}{:02X}",
                            index, vendor_id[0], vendor_id[1]
                        );
                    }
                    spdp_data.set_vendor_id(*vendor_id);
                }
                ParameterValue::ProtocolVersion(protocol_version) => {
                    if log_on {
                        debug!(
                            "Parameter {}: Setting protocol version: {}.{}",
                            index, protocol_version.major, protocol_version.minor
                        );
                    }
                    spdp_data.set_protocol_version(*protocol_version);
                }
                ParameterValue::DomainId(domain_id) => {
                    if log_on {
                        debug!("Parameter {}: Setting domain ID: {}", index, domain_id);
                    }
                    spdp_data.set_domain_id(*domain_id);
                }
                ParameterValue::ParticipantGuid(guid) => {
                    // let guid = self.convert_guid_prefix_to_guid(guid_prefix);
                    if log_on {
                        debug!("Parameter {}: Setting participant GUID: {}", index, guid);
                    }
                    spdp_data.set_participant_guid(*guid);
                }
                ParameterValue::EndpointGuid(guid) => {
                    warn!(
                        "Parameter {}: PID_ENDPOINT_GUID encountered on SPDP path, ignoring: {}",
                        index, guid
                    );
                }
                ParameterValue::BuiltinEndpointSet(endpoint_set) => {
                    if log_on {
                        debug!(
                            "Parameter {}: Setting builtin endpoint set: 0x{:08X}",
                            index, endpoint_set
                        );
                    }
                    spdp_data.set_available_builtin_endpoints(BuiltinEndpointSet::from_bits(
                        *endpoint_set,
                    ));
                }
                ParameterValue::ParticipantLeaseDuration(duration) => {
                    if log_on {
                        debug!(
                            "Parameter {}: Setting lease duration: {}s + {} fraction",
                            index,
                            duration.seconds(),
                            duration.fraction()
                        );
                    }
                    spdp_data.set_lease_duration(self.convert_duration(duration));
                }
                ParameterValue::EntityName(name) => {
                    if log_on {
                        debug!("Parameter {}: Entity name: '{}'", index, name);
                    }
                    spdp_data.set_entity_name(name.clone());
                }
                ParameterValue::ReceiveBufferSize(size) => {
                    // Vendor-specific PID: a different vendor could use 0x8001 for
                    // something else entirely, so only trust it from our own kind.
                    if sender_vendor_id != VENDORID_INT2 {
                        if log_on {
                            debug!(
                                "Parameter {}: Ignoring PidReceiveBufferSize from vendor {:02X}{:02X}",
                                index, sender_vendor_id[0], sender_vendor_id[1]
                            );
                        }
                        spdp_data.set_receive_buffer_size(None);
                    } else if (*size as usize) < Self::MIN_PLAUSIBLE_RECEIVE_BUFFER_BYTES {
                        warn!(
                            "Parameter {}: Implausible receive buffer size {} (min {}); \
                             treating as absent",
                            index,
                            size,
                            Self::MIN_PLAUSIBLE_RECEIVE_BUFFER_BYTES
                        );
                        spdp_data.set_receive_buffer_size(None);
                    } else {
                        if log_on {
                            debug!("Parameter {}: Receive buffer size: {}", index, size);
                        }
                        spdp_data.set_receive_buffer_size(Some(*size as usize));
                    }
                }
                ParameterValue::PropertyList(properties) => {
                    if log_on {
                        debug!(
                            "Parameter {}: Property list with {} properties:",
                            index,
                            properties.len()
                        );
                    }
                    for (prop_index, property) in properties.iter().enumerate() {
                        if log_on {
                            debug!(
                                "  Property {}: {} = {}",
                                prop_index, property.name, property.value
                            );
                        }
                    }
                }
                ParameterValue::UserData(data) => {
                    if log_on {
                        debug!("Parameter {}: User data ({} bytes)", index, data.len());
                    }
                    spdp_data.set_user_data(UserDataQosPolicy { value: data.to_vec() });
                }
                ParameterValue::TopicData(data) => {
                    if log_on {
                        debug!("Parameter {}: Topic data ({} bytes)", index, data.len());
                    }
                }
                ParameterValue::GroupData(data) => {
                    if log_on {
                        debug!("Parameter {}: Group data ({} bytes)", index, data.len());
                    }
                }
                ParameterValue::Unknown(data) => {
                    if log_on {
                        debug!(
                            "Parameter {}: Unknown parameter ID 0x{:04X} ({} bytes)",
                            index,
                            parameter.id as u16,
                            data.len()
                        );
                    }
                }
                _ => {
                    if log_on {
                        debug!(
                            "Parameter {}: Unprocessed parameter type: {:?}",
                            index, parameter.value
                        );
                    }
                }
            }
        }

        if log_on {
            debug!("Finished processing discovery parameters");
        }
    }

    fn fallback_parse_data(&self, data: &Data, spdp_data: &mut SPDPDiscoveredParticipantData) {
        // Use existing deserialize_submessage_participant_data logic
        let deserialized_data = deserialize_submessage_participant_data(&data.serialized_data());
        match deserialized_data {
            Ok((parameter_list, _)) => {
                for parameter in parameter_list.parameters() {
                    if parameter.parameter_id() == ParameterId::PidMetatrafficUnicastLocator {
                        match Locator::read_from_buffer(parameter.value()) {
                            Ok(locator) if !locator.is_port_valid() => {
                                log::warn!(
                                    "Ignoring metatraffic unicast locator {} with port {} out of range",
                                    locator,
                                    locator.port()
                                );
                            }
                            Ok(locator) => {
                                spdp_data.add_metatraffic_unicast_locator(locator);
                            }
                            Err(e) => {
                                error!(
                                    "Failed to deserialize metatraffic unicast locator: {:?}",
                                    e
                                );
                            }
                        }
                    }
                }
            }
            Err(e) => {
                error!("Failed to deserialize submessage participant data: {:?}", e);
            }
        }
    }

    fn convert_locator(&self, common_locator: &Locator) -> Locator {
        Locator::new(common_locator.kind(), common_locator.port(), common_locator.address)
    }

    fn convert_duration(&self, common_duration: &RtpsDuration) -> RtpsDuration {
        RtpsDuration::new(common_duration.seconds(), common_duration.fraction())
    }
    pub(crate) fn has_dst_submessage(&self) -> bool {
        self.has_submessage_type(|body| matches!(body, SubmessageBody::InfoDestination(_)))
    }

    fn has_submessage_type<F>(&self, predicate: F) -> bool
    where
        F: Fn(&SubmessageBody) -> bool,
    {
        if let Some(rtps_message) = &self.rtps_message {
            for submessage in &rtps_message.submessages {
                if predicate(&submessage.body) {
                    return true;
                }
            }
        }
        false
    }

    pub(crate) fn payload_from_data(
        &self,
        reader_entity_id: EntityId,
        writer_entity_id: EntityId,
    ) -> Option<bytes::Bytes> {
        if let Some(rtps_message) = &self.rtps_message {
            let mut visited: bool = false;
            let mut payload: Option<bytes::Bytes> = None;
            for submessage in &rtps_message.submessages {
                if let SubmessageBody::Data(data) = &submessage.body {
                    if data.reader_id == reader_entity_id && data.writer_id == writer_entity_id {
                        if visited {
                            warn!("payload_from_data: More than 2 Submessage Data");
                        }
                        visited = true;
                        payload = Some(data.serialized_data());
                    }
                }
            }
            return payload;
        }
        None
    }

    pub(crate) fn parse_submessages(&self) -> Vec<TypedSubmessage<'_>> {
        let mut submessages: Vec<TypedSubmessage> = if let Some(rtps_message) = &self.rtps_message {
            Vec::with_capacity(rtps_message.submessages.len())
        } else {
            Vec::new()
        };
        if let Some(rtps_message) = &self.rtps_message {
            for submessage in &rtps_message.submessages {
                match &submessage.body {
                    SubmessageBody::Heartbeat(hb) => {
                        submessages.push(TypedSubmessage::Heartbeat(&submessage.header, hb));
                    }
                    SubmessageBody::AckNack(an) => {
                        submessages.push(TypedSubmessage::AckNack(&submessage.header, an));
                    }
                    SubmessageBody::Data(data) => {
                        submessages.push(TypedSubmessage::Data(
                            &submessage.header,
                            data,
                            submessage.source_timestamp,
                        ));
                    }
                    SubmessageBody::DataFrag(data_frag) => {
                        submessages.push(TypedSubmessage::DataFrag(
                            &submessage.header,
                            data_frag,
                            submessage.source_timestamp,
                        ));
                    }
                    SubmessageBody::NackFrag(nack_frag) => {
                        submessages.push(TypedSubmessage::NackFrag(&submessage.header, nack_frag));
                    }
                    SubmessageBody::HeartbeatFrag(heartbeat_frag) => {
                        submessages.push(TypedSubmessage::HeartbeatFrag(
                            &submessage.header,
                            heartbeat_frag,
                        ));
                    }
                    SubmessageBody::Gap(gap) => {
                        submessages.push(TypedSubmessage::Gap(&submessage.header, gap));
                    }
                    _ => continue, // Ignore other submessage types
                }
            }
        }
        submessages
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtps::common::guid::GUIDPREFIX_UNKNOWN;
    use crate::rtps::common::locator::{LOCATOR_KIND_SHM, LOCATOR_KIND_UDP_V4};
    use crate::rtps::transport::tls::test_pki::{LeafSpec, TestCa};

    fn receiver() -> MessageReceiver {
        MessageReceiver::new(GUIDPREFIX_UNKNOWN, &"127.0.0.1:0".parse().unwrap())
    }

    fn tls_policy(dir: &std::path::Path) -> Arc<TlsPolicyHandle> {
        let ca = TestCa::root("ca");
        let config = ca.issue(LeafSpec::named("own")).config(dir, &[&ca]);
        Arc::new(TlsPolicyHandle::new(&config).unwrap())
    }

    fn header_with_prefix(prefix: GuidPrefix) -> Bytes {
        let mut datagram = Vec::new();
        datagram.extend_from_slice(b"RTPS");
        datagram.extend_from_slice(&[2, 4, 1, 3]);
        datagram.extend_from_slice(&prefix);
        Bytes::from(datagram)
    }

    #[test]
    fn a_prefix_the_certificate_does_not_own_is_refused_and_reported() {
        const IDENTITY: [u8; IDENTITY_LEN] = [1, 2, 3, 4, 5, 6];
        let dir = tempfile::tempdir().unwrap();
        let policy = tls_policy(dir.path());
        let from_addr: SocketAddr = "127.0.0.1:7410".parse().unwrap();
        let forged: GuidPrefix = [9; 12];

        let mut receiver = MessageReceiver::new(GUIDPREFIX_UNKNOWN, &from_addr);
        receiver.authenticate(true, Some(IDENTITY), Some(Arc::clone(&policy)));
        let error = receiver.init(&header_with_prefix(forged)).unwrap_err();

        assert_eq!(error.code, RtpsErrorCode::UnauthenticatedSource);
        assert_eq!(policy.take_forged_peers(), [from_addr]);
    }

    #[test]
    fn a_prefix_the_certificate_owns_reports_nothing() {
        const IDENTITY: [u8; IDENTITY_LEN] = [1, 2, 3, 4, 5, 6];
        let dir = tempfile::tempdir().unwrap();
        let policy = tls_policy(dir.path());
        let mut owned: GuidPrefix = [9; 12];
        owned[2..8].copy_from_slice(&IDENTITY);

        let mut receiver = receiver();
        receiver.authenticate(true, Some(IDENTITY), Some(Arc::clone(&policy)));
        assert!(receiver.init(&header_with_prefix(owned)).is_ok());

        assert!(policy.take_forged_peers().is_empty());
    }

    #[test]
    fn reply_locators_carry_the_receiving_transport_kind() {
        let from_addr: SocketAddr = "127.0.0.1:7410".parse().unwrap();

        let udp = MessageReceiver::new(GUIDPREFIX_UNKNOWN, &from_addr);
        assert_eq!(udp.unicast_reply_locator_list[0].kind(), LOCATOR_KIND_UDP_V4);
        assert_eq!(udp.multicast_reply_locator_list[0].kind(), LOCATOR_KIND_UDP_V4);

        let shm = MessageReceiver::new_with_locator_kind(
            GUIDPREFIX_UNKNOWN,
            &from_addr,
            LOCATOR_KIND_SHM,
        );
        assert_eq!(shm.unicast_reply_locator_list[0].kind(), LOCATOR_KIND_SHM);
        assert_eq!(shm.unicast_reply_locator_list[0].port(), LOCATOR_PORT_INVALID);
        assert_eq!(
            shm.unicast_reply_locator_list[0].to_ip_v4_addr(),
            std::net::Ipv4Addr::LOCALHOST
        );
        assert_eq!(shm.multicast_reply_locator_list[0].kind(), LOCATOR_KIND_SHM);
    }

    /// A datagram whose last submessage header claims more bytes than the datagram holds.
    /// `read_from_buffer` bails on the bounds check before it splits, so nothing is consumed.
    fn datagram_with_overlong_submessage_length() -> Bytes {
        let mut d = Vec::new();
        d.extend_from_slice(b"RTPS");
        d.extend_from_slice(&[2, 4]); // protocol version
        d.extend_from_slice(&[1, 3]); // vendor id
        d.extend_from_slice(&[0u8; 12]); // guid prefix
        assert_eq!(d.len(), RTPS_HEADER_LENGTH as usize);
        d.push(0x07); // HEARTBEAT
        d.push(0x01); // little endian
        d.extend_from_slice(&u16::MAX.to_le_bytes()); // octetsToNextHeader, far past the end
        Bytes::from(d)
    }

    #[test]
    fn a_submessage_length_past_the_datagram_does_not_spin_the_loop() {
        let datagram = datagram_with_overlong_submessage_length();
        let mut receiver = receiver();
        // Without the guard in `init` this call never returns.
        let message = receiver.init(&datagram).expect("the RTPS header itself is well formed");
        assert!(
            message.submessages.is_empty(),
            "the malformed submessage must be dropped, not parsed"
        );
    }

    fn empty_proxy() -> SPDPDiscoveredParticipantData {
        SPDPDiscoveredParticipantData::new(0, GUIDPREFIX_UNKNOWN, BuiltinEndpointSet::default())
    }

    // A peer that never sends PidReceiveBufferSize must read as absent, not as
    // zero - a later window computation divides by this value.
    #[test]
    fn proxy_without_receive_buffer_param_reads_none() {
        let mut proxy = empty_proxy();
        let parameters = vec![Parameter {
            id: ParameterId::PidVendorId,
            value: ParameterValue::VendorId([9, 9]),
        }];

        receiver().process_discovery_parameters(&parameters, &mut proxy, VENDORID_INT2);

        assert_eq!(proxy.receive_buffer_size(), None);
    }

    #[test]
    fn discovery_locators_with_an_out_of_range_port_are_dropped() {
        let locator_parameter = |id: ParameterId, port: u32| Parameter {
            id,
            value: ParameterValue::Locator(Locator::new(
                LOCATOR_KIND_UDP_V4,
                port,
                LOCATOR_ADDRESS_INVALID,
            )),
        };
        let mut proxy = empty_proxy();
        let parameters = vec![
            locator_parameter(ParameterId::PidMetatrafficUnicastLocator, 0),
            locator_parameter(ParameterId::PidMetatrafficUnicastLocator, 65536),
            locator_parameter(ParameterId::PidMetatrafficUnicastLocator, 7410),
            locator_parameter(ParameterId::PidDefaultUnicastLocator, 0),
            locator_parameter(ParameterId::PidDefaultUnicastLocator, 7411),
        ];

        receiver().process_discovery_parameters(&parameters, &mut proxy, VENDORID_INT2);

        let metatraffic_ports: Vec<u32> =
            proxy.metatraffic_unicast_locator_list().iter().map(Locator::port).collect();
        let default_ports: Vec<u32> =
            proxy.default_unicast_locator_list().iter().map(Locator::port).collect();
        assert_eq!(metatraffic_ports, vec![7410]);
        assert_eq!(default_ports, vec![7411]);
    }

    // A legitimate value, from our own vendor, must round-trip unchanged.
    #[test]
    fn proxy_with_receive_buffer_param_reads_the_advertised_value() {
        let mut proxy = empty_proxy();
        let parameters = vec![Parameter {
            id: ParameterId::PidReceiveBufferSize,
            value: ParameterValue::ReceiveBufferSize(425984),
        }];

        receiver().process_discovery_parameters(&parameters, &mut proxy, VENDORID_INT2);

        assert_eq!(proxy.receive_buffer_size(), Some(425984usize));
    }

    fn receive_buffer_parameters(size: u32) -> Vec<Parameter<'static>> {
        vec![Parameter {
            id: ParameterId::PidReceiveBufferSize,
            value: ParameterValue::ReceiveBufferSize(size),
        }]
    }

    // The gap this task closes: an explicit zero would collapse a later send
    // window to nothing. It must read as absent, not as Some(0).
    #[test]
    fn proxy_receive_buffer_param_zero_reads_none() {
        let mut proxy = empty_proxy();
        receiver().process_discovery_parameters(
            &receive_buffer_parameters(0),
            &mut proxy,
            VENDORID_INT2,
        );
        assert_eq!(proxy.receive_buffer_size(), None);
    }

    // One byte under the floor must still be rejected...
    #[test]
    fn proxy_receive_buffer_param_just_below_floor_reads_none() {
        let mut proxy = empty_proxy();
        let below = MessageReceiver::MIN_PLAUSIBLE_RECEIVE_BUFFER_BYTES as u32 - 1;
        receiver().process_discovery_parameters(
            &receive_buffer_parameters(below),
            &mut proxy,
            VENDORID_INT2,
        );
        assert_eq!(proxy.receive_buffer_size(), None);
    }

    // ...while the floor itself is accepted - it is not part of the invalid range.
    #[test]
    fn proxy_receive_buffer_param_at_floor_round_trips() {
        let mut proxy = empty_proxy();
        let at_floor = MessageReceiver::MIN_PLAUSIBLE_RECEIVE_BUFFER_BYTES as u32;
        receiver().process_discovery_parameters(
            &receive_buffer_parameters(at_floor),
            &mut proxy,
            VENDORID_INT2,
        );
        assert_eq!(proxy.receive_buffer_size(), Some(at_floor as usize));
    }

    // No upper bound: this codebase has no established ceiling for a socket
    // buffer (not even for its own local override), so a large-but-legitimate
    // wire value is accepted rather than second-guessed against an invented cap.
    #[test]
    fn proxy_receive_buffer_param_implausibly_huge_value_still_round_trips() {
        let mut proxy = empty_proxy();
        receiver().process_discovery_parameters(
            &receive_buffer_parameters(u32::MAX),
            &mut proxy,
            VENDORID_INT2,
        );
        assert_eq!(proxy.receive_buffer_size(), Some(u32::MAX as usize));
    }

    // 0x8001 is vendor-specific; a different vendor could use it for something
    // else, so a value from any other vendor must not be trusted as ours.
    #[test]
    fn proxy_receive_buffer_param_from_other_vendor_reads_none() {
        let mut proxy = empty_proxy();
        let other_vendor: VendorId = [9, 9];
        receiver().process_discovery_parameters(
            &receive_buffer_parameters(425984),
            &mut proxy,
            other_vendor,
        );
        assert_eq!(proxy.receive_buffer_size(), None);
    }
}
