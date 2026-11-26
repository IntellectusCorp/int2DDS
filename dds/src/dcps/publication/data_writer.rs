//! DataWriter - The interface for publishing data samples to a topic.
//!
//! A `DataWriter<T>` is the primary interface for sending data to subscribers. It provides
//! type-safe publication of data samples, with support for reliable or best-effort delivery,
//! instance lifecycle management, and QoS policies.
//!
//! # Overview
//!
//! DataWriters are created by a `Publisher` and associated with a specific `Topic`. Each
//! DataWriter publishes data of a specific type (the generic parameter `T`), which must
//! implement the `DdsType` trait.
//!
//! # Key Features
//!
//! - **Type-Safe Publishing**: Generic over data type `T`
//! - **Reliable/Best-Effort**: Configurable via QoS policies
//! - **Instance Management**: Register, write, unregister, dispose
//! - **Acknowledgment**: Wait for readers to acknowledge data
//! - **Status Notifications**: Callbacks for publication matched, deadline missed, etc.

use std::{
    any::{Any, TypeId},
    collections::HashMap,
    fmt::Debug,
    marker::PhantomData,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard, RwLock, Weak,
    },
};

use arc_swap::ArcSwap;

use log::debug;

use crate::{
    common::{
        builtin::topic::{
            publication_builtin_topic_data::PublicationBuiltinTopicData,
            subscription_builtin_topic_data::SubscriptionBuiltinTopicData,
        },
        instance_handle::InstanceHandle,
    },
    core::{
        error::{DdsError, DdsResult},
        time::{Duration, Time},
        types::InstanceState,
    },
    infrastructure::{
        deadline_monitor::DeadlineMonitor,
        domain_entity::DomainEntity,
        entity::{
            impl_check_parent_enabled, impl_dds_entity, impl_dds_entity_impl, BaseEntity,
            EnableChild, Entity, EntityInternal, EntityLifecycle, UpdateStatus,
        },
        history_cache::HistoryCache as _,
        qos_policy::{
            DataRepresentationId, DurabilityQosPolicyKind, HistoryQosPolicyKind,
            LivelinessQosPolicyKind, Qos, ReliabilityQosPolicyKind,
        },
        status::{
            LivelinessLostStatus, OfferedDeadlineMissedStatus, OfferedIncompatibleQosStatus,
            OfferedIncompatibleTypeStatus, PublicationMatchedStatus, StatusInfo, StatusKind,
            StatusMask,
        },
        status_condition::StatusCondition,
    },
    publication::data_writer_history::DataWriterHistoryCache,
    rtps::{
        common::{
            entity_kind::EntityKind,
            guid::Guid,
            sequence::SequenceNumber,
            time::RtpsTime,
            types::{ChangeKind, SerializedData},
        },
        entities::{
            history::cache_change::{CacheChange, PresentationInfo},
            writer::{StatefulWriter, Writer as RtpsWriter},
        },
        logic::wlp_logic::WlpLogic,
    },
    topic::{
        topic::Topic,
        type_support::{SerializationFormat, TypeSupport},
    },
    DdsType,
};

pub struct SerializedWriteLoan {
    change: CacheChange,
}

impl SerializedWriteLoan {
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.change.data_mut().as_mut_ptr()
    }

    pub fn capacity(&mut self) -> usize {
        self.change.data_mut().capacity()
    }
}

use super::{
    data_writer_listener::DataWriterListener, publisher::Publisher,
    publisher_listener::PublisherListener, qos::DataWriterQos,
};
use crate::domain::domain_participant_listener::DomainParticipantListener;

// Since Pub/Sub must contain multiple types of DataWriter/Reader<Foo>,
// trait objects are used for runtime polymorphism instead of generics
pub trait DataWriterBase: DomainEntity + Send + Any {
    fn assert_liveliness(&self) -> DdsResult<()>;
    fn get_liveliness_lost_status(&self) -> DdsResult<LivelinessLostStatus>;
    fn get_offered_deadline_missed_status(&self) -> DdsResult<OfferedDeadlineMissedStatus>;
    fn get_offered_incompatible_qos_status(&self) -> DdsResult<OfferedIncompatibleQosStatus>;
    fn get_offered_incompatible_type_status(&self) -> DdsResult<OfferedIncompatibleTypeStatus>;
    fn get_publication_matched_status(&self) -> DdsResult<PublicationMatchedStatus>;
    fn get_topic(&self) -> DdsResult<Topic>;
    fn get_publisher(&self) -> DdsResult<Publisher>;
    fn get_matched_subscriptions(&self) -> DdsResult<Vec<InstanceHandle>>;
    fn get_matched_subscription_data(
        &self,
        subscription_handle: InstanceHandle,
    ) -> DdsResult<SubscriptionBuiltinTopicData>;
    fn wait_for_acknowledgments(&self, max_wait: Duration) -> DdsResult<()>;
}

pub(crate) trait DataWriterInternal: DataWriterBase + EnableChild {
    fn has_rtps_writer(&self) -> bool;
    fn disable(&self) -> DdsResult<()>;
    fn clone_boxed(&self) -> Box<dyn DataWriterInternal<Qos = DataWriterQos> + Send>;
    fn as_any(&self) -> &dyn Any;
    fn get_type_id(&self) -> TypeId;
    fn delete(&self);
    fn mark_deleted_and_await_operation_completion(&self);
    fn is_builtin(&self) -> bool;
    fn end_coherent_set(&self, presentation_info: Option<&PresentationInfo>) -> DdsResult<()>;
}

pub struct DataWriter<Foo> {
    // Indicates whether this entity is a built-in entity.
    //
    // Currently always `false` as DDS spec does not define built-in
    // DataWriter exposed to users.
    //
    // TODO: Reserved for future DCPS-RTPS built-in entity mapping
    // if needed (e.g., exposing built-in writers for diagnostics).
    is_builtin: bool,
    guid: Guid,
    qos: Arc<ArcSwap<DataWriterQos>>,
    // Serializes set_qos so the cache store and update_rtps_entity run as one step.
    update_lock: Arc<Mutex<()>>,
    // The owning publisher's lock, shared by every writer attached to it.
    gsn_allocation_lock: Arc<Mutex<()>>,
    listener: Arc<RwLock<Option<Arc<dyn DataWriterListener<Foo = Foo>>>>>,
    mask: Arc<RwLock<StatusMask>>,
    status_condition: Arc<Mutex<StatusCondition<DataWriterQos>>>,
    pub(crate) self_ref: Arc<Mutex<Option<Weak<DataWriter<Foo>>>>>,
    enabled: Arc<AtomicBool>,
    lifecycle: Arc<EntityLifecycle>,
    topic: Option<Weak<Topic>>,
    type_support: Arc<dyn TypeSupport>,
    publisher: Option<Weak<Publisher>>,
    rtps_writer: Arc<Mutex<Option<Weak<dyn RtpsWriter + Send + Sync>>>>,
    key_instances: Arc<Mutex<HashMap<SerializedData, InstanceHandle>>>, // <serialized_key, ih>
    #[allow(clippy::type_complexity)]
    instances: Arc<Mutex<HashMap<InstanceHandle, (SerializedData, Time, InstanceState)>>>, // for instance managing
    liveliness_lost_status: Arc<Mutex<LivelinessLostStatus>>,
    offered_deadline_missed_status: Arc<Mutex<OfferedDeadlineMissedStatus>>,
    offered_incompatible_qos_status: Arc<Mutex<OfferedIncompatibleQosStatus>>,
    offered_incompatible_type_status: Arc<Mutex<OfferedIncompatibleTypeStatus>>,
    publication_matched_status: Arc<Mutex<PublicationMatchedStatus>>,
    deadline_monitor: Arc<Mutex<Option<DeadlineMonitor>>>,
    _phantom: PhantomData<fn() -> Foo>,
    datawriter_cache: Arc<Mutex<DataWriterHistoryCache<Foo>>>,
    wlp_logic: Option<WlpLogic>,
    // First sequence number of this writer's open coherent set; None outside a set.
    current_coherent_start: Arc<Mutex<Option<SequenceNumber>>>,
}

impl<Foo> Debug for DataWriter<Foo> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataWriter")
            .field("guid", &self.guid)
            .field("qos", &**self.qos.load())
            .field(
                "listener",
                &self.listener.read().unwrap().as_ref().map(|_| "Arc<dyn DataWriterListener>"),
            )
            .field("mask", &self.mask.read().unwrap())
            .field("status_condition", &self.status_condition.lock().unwrap())
            .field("self_ref", &self.self_ref.lock().unwrap().as_ref().map(|_| "Weak<DataWriter>"))
            .field("enabled", &self.enabled.load(std::sync::atomic::Ordering::Acquire))
            .field("deleted", &self.lifecycle.is_deleted())
            .field("topic", &self.topic.as_ref().map(|_| "Weak<Topic>"))
            .field("type_support", &"Arc<dyn TypeSupport>")
            .field("publisher", &self.publisher.as_ref().map(|_| "Weak<Publisher>"))
            .field("rtps_writer", &"Weak<dyn RtpsWriter>")
            .field("key_instances", &self.key_instances.lock().unwrap())
            .field("instances", &self.instances.lock().unwrap())
            .field("liveliness_lost_status", &self.liveliness_lost_status.lock().unwrap())
            .field(
                "offered_deadline_missed_status",
                &self.offered_deadline_missed_status.lock().unwrap(),
            )
            .field(
                "offered_incompatible_qos_status",
                &self.offered_incompatible_qos_status.lock().unwrap(),
            )
            .field(
                "offered_incompatible_type_status",
                &self.offered_incompatible_type_status.lock().unwrap(),
            )
            .field("publication_matched_status", &self.publication_matched_status.lock().unwrap())
            .field("_phantom", &self._phantom)
            .finish()
    }
}

impl<Foo: 'static + Clone> Clone for DataWriter<Foo> {
    fn clone(&self) -> Self {
        Self {
            is_builtin: self.is_builtin,
            guid: self.guid,
            qos: self.qos.clone(),
            update_lock: self.update_lock.clone(),
            gsn_allocation_lock: self.gsn_allocation_lock.clone(),
            listener: self.listener.clone(),
            mask: self.mask.clone(),
            status_condition: self.status_condition.clone(),
            self_ref: self.self_ref.clone(),
            enabled: self.enabled.clone(),
            lifecycle: self.lifecycle.clone(),
            topic: self.topic.clone(),
            type_support: self.type_support.clone(),
            publisher: self.publisher.clone(),
            rtps_writer: self.rtps_writer.clone(),
            key_instances: self.key_instances.clone(),
            instances: self.instances.clone(),
            liveliness_lost_status: self.liveliness_lost_status.clone(),
            offered_deadline_missed_status: self.offered_deadline_missed_status.clone(),
            offered_incompatible_qos_status: self.offered_incompatible_qos_status.clone(),
            offered_incompatible_type_status: self.offered_incompatible_type_status.clone(),
            publication_matched_status: self.publication_matched_status.clone(),
            deadline_monitor: self.deadline_monitor.clone(),
            _phantom: self._phantom,
            datawriter_cache: self.datawriter_cache.clone(),
            wlp_logic: self.wlp_logic.clone(),
            current_coherent_start: self.current_coherent_start.clone(),
        }
    }
}

impl_dds_entity!(DataWriter<Foo>, DataWriterQos, Foo: 'static + Clone);
impl<Foo: 'static + Clone> DomainEntity for DataWriter<Foo> {}
impl<Foo: 'static + Clone> EnableChild for DataWriter<Foo> {
    fn enable_rtps_entities(&self) -> DdsResult<()> {
        let publisher = self.get_publisher()?;

        // Under GROUP scope the writer set is fixed while a coherent set is open, and enabling
        // announces this writer into it.
        if publisher.is_group_access_scope()? && publisher.in_coherent_changes() {
            return Err(DdsError::PreconditionNotMet);
        }

        let participant = publisher.get_participant()?;
        let topic = self.get_topic()?;
        let writer_qos = self.get_qos_arc()?;
        let publisher_qos = publisher.get_qos_arc()?;
        let topic_qos = topic.get_qos_arc()?;
        let mut publication_builtin_topic_data =
            PublicationBuiltinTopicData::new(&writer_qos, &publisher_qos, &topic_qos);
        publication_builtin_topic_data.set_topic_name(topic.get_name().to_string());
        publication_builtin_topic_data.set_type_name(topic.get_type_name().to_string());
        publication_builtin_topic_data.set_endpoint_guid(self.guid);
        publication_builtin_topic_data.set_group_guid(publisher.get_instance_handle()?.to_guid());

        // Set TypeIdentifier and TypeObject for DDS-XTypes discovery
        if let Some(type_id) = self.type_support.get_type_identifier() {
            publication_builtin_topic_data.set_type_identifier(Some(type_id));
        }
        if let Some(type_obj) = self.type_support.get_type_object() {
            publication_builtin_topic_data.set_type_object(Some(type_obj));
        }
        let type_closure = self.type_support.get_type_object_closure();
        publication_builtin_topic_data
            .set_type_information(crate::xtypes::TypeInformation::from_closure(&type_closure));
        if let Ok(rtps_participant) = participant.get_rtps_participant() {
            rtps_participant.register_local_type_objects(&type_closure);
        }

        let status_callback = self.create_status_callback()?;

        let mut dcps_bridge = participant.get_dcps_bridge()?;
        let rtps_writer = match dcps_bridge.as_mut() {
            Some(dcps_bridge) => dcps_bridge
                .create_rtps_writer(publication_builtin_topic_data, Some(status_callback))
                .map_err(|e| DdsError::Error(e.message))?,
            None => return Err(DdsError::Error("DCPS Bridge is not initialized".to_string())),
        };

        drop(dcps_bridge);

        {
            self.datawriter_cache
                .lock()
                .map_err(|e| DdsError::Error(e.to_string()))?
                .set_rtpswriter(Some(Arc::downgrade(&rtps_writer)));
        }

        {
            *self.rtps_writer.lock().map_err(|e| DdsError::Error(e.to_string()))? =
                Some(Arc::downgrade(&rtps_writer));
        }

        // A GROUP-scope stateful writer reports its publisher's group state.
        if publisher.is_group_access_scope()? {
            if let Some(stateful_writer) = rtps_writer.as_any().downcast_ref::<StatefulWriter>() {
                stateful_writer.set_last_group_seq_num(publisher.get_last_group_seq_num_arc());
                stateful_writer.set_writer_set(publisher.get_writer_set_arc());
            }
        }

        // A volatile, keep-all writer has no reason to keep samples acked by all readers,
        // so register a callback that removes them unless the user opted into strict mode
        let qos = self.get_qos_arc()?;
        if qos.durability.kind == DurabilityQosPolicyKind::Volatile
            && qos.history.kind == HistoryQosPolicyKind::KeepAll
            && !qos.history.strict
            && qos.reliability.kind == ReliabilityQosPolicyKind::Reliable
        {
            if let Some(stateful_writer) = rtps_writer.as_any().downcast_ref::<StatefulWriter>() {
                let cache = Arc::downgrade(&self.datawriter_cache);
                stateful_writer.set_all_acked_callback(Arc::new(move |max_acked| {
                    if let Some(cache) = cache.upgrade() {
                        if let Ok(mut cache) = cache.lock() {
                            let _ = cache.remove_changes_acked_up_to(max_acked);
                        }
                    }
                }));
            }
        }

        // This writer is now announced in discovery, so it joins the writerSet digest.
        publisher.refresh_writer_set()?;

        Ok(())
    }
    fn update_rtps_entity(&self, qos: &Self::Qos) -> DdsResult<()> {
        // A disabled writer has no RTPS writer yet. Enabling it announces the current QoS.
        if self.is_enabled().is_err() {
            return Ok(());
        }

        let publisher = self.get_publisher()?;
        let topic = self.get_topic()?;
        let publisher_qos = publisher.get_qos_arc()?;
        let topic_qos = topic.get_qos_arc()?;
        let mut publication_builtin_topic_data =
            PublicationBuiltinTopicData::new(qos, &publisher_qos, &topic_qos);
        publication_builtin_topic_data.set_topic_name(topic.get_name().to_string());
        publication_builtin_topic_data.set_type_name(topic.get_type_name().to_string());
        publication_builtin_topic_data.set_endpoint_guid(self.guid);
        publication_builtin_topic_data.set_group_guid(publisher.get_instance_handle()?.to_guid());

        // Set TypeIdentifier and TypeObject for DDS-XTypes discovery
        if let Some(type_id) = self.type_support.get_type_identifier() {
            publication_builtin_topic_data.set_type_identifier(Some(type_id));
        }
        if let Some(type_obj) = self.type_support.get_type_object() {
            publication_builtin_topic_data.set_type_object(Some(type_obj));
        }
        publication_builtin_topic_data.set_type_information(
            crate::xtypes::TypeInformation::from_closure(
                &self.type_support.get_type_object_closure(),
            ),
        );

        let rtps_writer = self.get_rtps_writer()?;
        rtps_writer
            .set_publication_builtin_topic_data(publication_builtin_topic_data.clone())
            .map_err(|e| DdsError::Error(e.message))?;

        let participant = publisher.get_participant()?;
        let dcps_bridge = participant.get_dcps_bridge()?;
        let dcps_bridge = dcps_bridge
            .as_ref()
            .ok_or(DdsError::Error("DCPS Bridge is not initialized".to_string()))?;
        dcps_bridge
            .update_writer(&rtps_writer, publication_builtin_topic_data)
            .map_err(|e| DdsError::Error(e.message))?;

        Ok(())
    }

    impl_check_parent_enabled!(get_publisher);
}
impl<Foo: 'static + Clone> UpdateStatus for DataWriter<Foo> {
    fn update_status(
        &self,
        status: StatusKind,
        info: Option<Arc<dyn StatusInfo>>,
    ) -> DdsResult<()> {
        match status {
            StatusKind::INCONSISTENT_TOPIC => self.get_topic()?.update_status(status, info),
            StatusKind::OFFERED_DEADLINE_MISSED => {
                let info = Arc::downcast::<OfferedDeadlineMissedStatus>(
                    info.ok_or(DdsError::BadParameter)?,
                )
                .map_err(|_| DdsError::BadParameter)?;
                self.handle_offered_deadline_missed_status(info)
            }
            StatusKind::OFFERED_INCOMPATIBLE_QOS => {
                let info = Arc::downcast::<OfferedIncompatibleQosStatus>(
                    info.ok_or(DdsError::BadParameter)?,
                )
                .map_err(|_| DdsError::BadParameter)?;
                self.handle_offered_incompatible_qos_status(info)
            }
            StatusKind::OFFERED_INCOMPATIBLE_TYPE => {
                let info = Arc::downcast::<OfferedIncompatibleTypeStatus>(
                    info.ok_or(DdsError::BadParameter)?,
                )
                .map_err(|_| DdsError::BadParameter)?;
                self.handle_offered_incompatible_type_status(info)
            }
            StatusKind::LIVELINESS_LOST => {
                if info.is_some() {
                    return Err(DdsError::BadParameter);
                }
                self.handle_liveliness_lost_status()
            }
            StatusKind::PUBLICATION_MATCHED => {
                let info =
                    Arc::downcast::<PublicationMatchedStatus>(info.ok_or(DdsError::BadParameter)?)
                        .map_err(|_| DdsError::BadParameter)?;
                self.handle_publication_matched_status(info)
            }
            status => {
                log::warn!("Unknown status received for DataWriter - StatusKind: {:?}", status);
                Err(DdsError::BadParameter)
            }
        }
    }
}

// DataWriter abstract class
impl<Foo: 'static + Clone> DataWriter<Foo> {
    /// Upgraded parent handle without the deep clone [`DataWriterBase::get_publisher`] performs.
    ///
    /// Same failure mode and message -- `Error` when the parent `Weak` has expired -- but two
    /// atomic read-modify-writes instead of ~26. The value inside the `Arc` has `self_ref: None`.
    ///
    /// Only for internal call sites that never read `Publisher::self_ref`.
    pub(crate) fn publisher_arc(&self) -> DdsResult<Arc<Publisher>> {
        self.publisher
            .as_ref()
            .and_then(|weak_ref| weak_ref.upgrade())
            .ok_or_else(|| DdsError::Error("Publisher reference is invalid or expired".to_string()))
    }

    // DataWriter should be specialized for each data type.
    // Trait defining methods that should be defined in auto-generated class for <Foo>
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        is_builtin: bool,
        guid: Guid,
        type_support: Arc<dyn TypeSupport + Send>,
        topic: &Arc<Topic>,
        qos: DataWriterQos,
        listener: Option<Arc<dyn DataWriterListener<Foo = Foo>>>,
        mask: StatusMask,
        publisher: &Arc<Publisher>,
        wlp_logic: Option<WlpLogic>,
    ) -> DdsResult<Arc<Self>> {
        let writer = Self {
            is_builtin,
            guid,
            qos: Arc::new(ArcSwap::from_pointee(qos.clone())),
            update_lock: Arc::new(Mutex::new(())),
            gsn_allocation_lock: publisher.get_gsn_allocation_lock_arc(),
            listener: Arc::new(RwLock::new(listener)),
            mask: Arc::new(RwLock::new(mask)),
            status_condition: Arc::new(Mutex::new(StatusCondition::new(None))),
            self_ref: Arc::new(Mutex::new(None)),
            type_support: type_support.clone(),
            topic: Some(Arc::downgrade(topic)),
            publisher: Some(Arc::downgrade(publisher)),
            rtps_writer: Arc::new(Mutex::new(None)),
            key_instances: Arc::new(Mutex::new(HashMap::new())),
            instances: Arc::new(Mutex::new(HashMap::new())),
            enabled: Arc::new(AtomicBool::new(false)),
            lifecycle: Arc::new(EntityLifecycle::default()),
            liveliness_lost_status: Arc::new(Mutex::new(LivelinessLostStatus::default())),
            offered_deadline_missed_status: Arc::new(Mutex::new(
                OfferedDeadlineMissedStatus::default(),
            )),
            offered_incompatible_qos_status: Arc::new(Mutex::new(
                OfferedIncompatibleQosStatus::default(),
            )),
            offered_incompatible_type_status: Arc::new(Mutex::new(
                OfferedIncompatibleTypeStatus::default(),
            )),
            publication_matched_status: Arc::new(Mutex::new(PublicationMatchedStatus::default())),
            deadline_monitor: Arc::new(Mutex::new(None)),
            _phantom: PhantomData,
            datawriter_cache: Arc::new(Mutex::new(DataWriterHistoryCache::<Foo>::new(
                Weak::new(),
                qos.reliability,
                qos.durability,
                qos.history,
                qos.resource_limits,
                type_support.is_compute_key_provided(),
            ))),
            wlp_logic,
            current_coherent_start: Arc::new(Mutex::new(None)),
        };
        let writer_arc = Arc::new(writer.clone());
        let weak_ref = Arc::downgrade(&writer_arc);
        {
            let mut status_condition =
                writer.status_condition.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            *status_condition = StatusCondition::new(Some(weak_ref.clone()));
        }
        {
            let mut datawriter_cache =
                writer.datawriter_cache.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            datawriter_cache.set_datawriter(weak_ref.clone());
        }
        {
            let mut self_ref =
                writer.self_ref.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            *self_ref = Some(weak_ref);
        }
        let period = writer.get_qos_arc()?.deadline.period;
        if !period.is_infinite()
            && (guid.entity_kind() == EntityKind::USER_DEFINED_WRITER_WITH_KEY
                || guid.entity_kind() == EntityKind::USER_DEFINED_WRITER_NO_KEY)
        {
            let status_callback = writer.create_status_callback()?;
            let mut deadline_monitor =
                writer.deadline_monitor.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            *deadline_monitor = Some(DeadlineMonitor::new(period, status_callback, true));
        }
        Ok(writer_arc)
    }

    fn resolve_serialization_format(
        data_representation: &[DataRepresentationId],
        extensibility: crate::serialize::xcdr::ExtensibilityKind,
    ) -> DdsResult<SerializationFormat> {
        for representation in data_representation {
            match representation {
                DataRepresentationId::XcdrDataRepresentation => {
                    return Ok(SerializationFormat::Cdr);
                }
                DataRepresentationId::Xcdr2DataRepresentation => {
                    let use_delimiters = matches!(
                        extensibility,
                        crate::serialize::xcdr::ExtensibilityKind::Appendable
                            | crate::serialize::xcdr::ExtensibilityKind::Mutable
                    );
                    return Ok(SerializationFormat::Xcdr {
                        extensibility_kind: extensibility,
                        use_delimiters,
                    });
                }
                DataRepresentationId::XmlDataRepresentation => {
                    log::warn!(
                        "XML DataRepresentation is not supported; ignoring preference for now"
                    );
                }
            }
        }

        Err(DdsError::Error("No supported DataRepresentationId found in QoS policy".to_string()))
    }

    fn validate_timestamp(timestamp: &Time) -> DdsResult<()> {
        if timestamp.is_infinite() || timestamp.sec < 0 || !timestamp.is_valid() {
            return Err(DdsError::BadParameter);
        }
        Ok(())
    }

    fn resolve_handle(
        instance_handle: InstanceHandle,
        user_handle: InstanceHandle,
    ) -> DdsResult<InstanceHandle> {
        if user_handle.is_nil() {
            Ok(instance_handle)
        } else if user_handle != instance_handle {
            Err(DdsError::PreconditionNotMet)
        } else {
            Ok(instance_handle)
        }
    }

    fn resolve_dispose_key(
        &self,
        serialized_key: SerializedData,
        computed_handle: InstanceHandle,
        user_handle: InstanceHandle,
    ) -> DdsResult<(SerializedData, InstanceHandle)> {
        let instance_handle = {
            let key_instances =
                self.key_instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            key_instances.get(&serialized_key).copied().unwrap_or(computed_handle)
        };
        let resolved = Self::resolve_handle(instance_handle, user_handle)?;
        Ok((serialized_key, resolved))
    }

    fn resolve_unregister_key(
        &self,
        serialized_key: SerializedData,
        user_handle: InstanceHandle,
    ) -> DdsResult<(SerializedData, InstanceHandle)> {
        let instance_handle = {
            let key_instances =
                self.key_instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            match key_instances.get(&serialized_key) {
                Some(h) => *h,
                None => return Err(DdsError::BadParameter),
            }
        };
        let resolved = Self::resolve_handle(instance_handle, user_handle)?;
        Ok((serialized_key, resolved))
    }

    /// Disposes of a data instance, indicating it is no longer valid.
    ///
    /// This operation requests that the middleware delete the data instance. The actual deletion
    /// is deferred until the instance is no longer being used anywhere in the system. DataReaders
    /// that already know about the instance will be notified of the disposal through changes in
    /// the instance state.
    ///
    /// This operation does not modify the instance's value - the `data` parameter is used only
    /// to identify the instance through its key fields. The service automatically assigns a
    /// source timestamp when this operation is called.
    ///
    /// # Arguments
    ///
    /// * `data` - The data instance to dispose (used only for identifying the instance via key fields)
    /// * `handle` - Instance handle identifying the instance:
    ///   - Use `InstanceHandle::NIL` to automatically identify the instance from the data's key fields
    ///   - Use a handle returned by `register_instance()` to explicitly specify the instance
    ///
    /// # Returns
    ///
    /// Returns `Ok(())` on success, or a `DdsError` if the operation fails.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// * Same error conditions as `unregister_instance()` for invalid handles
    /// * `Timeout` - Same conditions as `write()` when RELIABILITY QoS is RELIABLE
    /// * `OutOfResources` - Resource limits exceeded
    /// * The writer has been deleted
    pub fn dispose(&self, data: &Foo, handle: InstanceHandle) -> DdsResult<()> {
        /*
            This operation requests the middleware to delete the data (actual deletion is deferred until the data is no longer in use anywhere in the system).
            Typically, the application learns of the deletion through DataReader objects that already knew about the instance (for details, see 2.2.2.5 Subscription Module).
            This operation does not modify the value of the instance. The instance parameter is passed solely for identifying the instance.
            When this operation is used, the Service automatically provides a source_timestamp value. This value can be accessed by DataReader objects through the source_timestamp attribute in SampleInfo.
            Constraints on the handle parameter value and corresponding error behavior are the same as specified in the unregister_instance operation (2.2.2.4.2.7).
            This operation can block and return TIMEOUT under the same conditions as the write operation (2.2.2.4.2.11).
            Additionally, this operation can return OUT_OF_RESOURCES error under the same conditions as the write operation.
        */
        let timestamp = self.publisher_arc()?.participant_arc()?.get_current_time().unwrap();
        self.dispose_w_timestamp(data, handle, timestamp)
    }

    pub fn dispose_w_timestamp(
        &self,
        data: &Foo,
        handle: InstanceHandle,
        timestamp: Time,
    ) -> DdsResult<()> {
        // let start_time = Time::now();
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;

        if !self.type_support.is_compute_key_provided() {
            log::warn!("dispose on no-key topic has no effect");
            return Ok(());
        }

        Self::validate_timestamp(&timestamp)?;

        let serialized_key = self.type_support.serialize_key(data as &dyn Any)?;
        let computed_handle = self.type_support.compute_key(data as &dyn Any);
        let (serialized_key, resolved_handle) =
            self.resolve_dispose_key(serialized_key, computed_handle, handle)?;

        self.dispose_inner(serialized_key, resolved_handle, timestamp, Some(data))
    }

    /// Publishes a data sample to the topic.
    ///
    /// This is the primary method for sending data to subscribers. The service automatically
    /// assigns a source timestamp when this operation is called. This timestamp is available
    /// to DataReaders through the `source_timestamp` field in `SampleInfo`.
    ///
    /// As a side effect, this operation asserts liveliness according to the LIVELINESS kind:
    /// the DomainParticipant for MANUAL_BY_PARTICIPANT and the DataWriter for MANUAL_BY_TOPIC.
    /// Nothing is asserted for AUTOMATIC.
    ///
    /// # Arguments
    ///
    /// * `data` - The data sample to publish
    /// * `handle` - Instance handle identifying the data instance:
    ///   - Use `InstanceHandle::NIL` to automatically identify the instance from the data's key fields
    ///   - Use a handle returned by `register_instance()` to explicitly specify the instance
    ///
    /// # Returns
    ///
    /// Returns `Ok(())` on success, or a `DdsError` if the write operation fails.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// * `PreconditionNotMet` - The handle is not `InstanceHandle::NIL` and doesn't match the data instance
    /// * `BadParameter` - The source timestamp is invalid
    /// * `Timeout` - Reliability QoS is RELIABLE and max_blocking_time expired before space became available
    /// * `OutOfResources` - Resource limits exceeded and space won't become available
    /// * The writer has been deleted
    ///
    /// # Blocking Behavior
    ///
    /// If the RELIABILITY QoS is set to RELIABLE, this operation may block if:
    /// * Data would be lost or RESOURCE_LIMITS would be exceeded
    /// * The operation blocks for up to `max_blocking_time` specified in the RELIABILITY QoS
    /// * If space isn't available within that time, returns `Timeout` error
    pub fn write(&self, data: &Foo, handle: InstanceHandle) -> DdsResult<()> {
        // in: data: <Foo>, handle: InstanceHandle
        // out: DdsError_t
        /*
            This operation modifies the value of a data instance. When this operation is used, the Service automatically provides a source_timestamp value.
            This value can be accessed by DataReader objects through the source_timestamp attribute in SampleInfo.
            For more details on data timestamps, refer to 2.2.2.5 (Subscription Module) and 2.2.3.17 for the DESTINATION_ORDER QoS policy.
            This operation should be provided in the specialized class generated for the specific application data type being written.
            By doing so, the data passed through the data argument will have the correct application-defined type (e.g., Foo).
                -> A class specialized for a specific data type like DataWriter<Foo>..
            As a side effect, this operation asserts liveliness for the DataWriter itself, its Publisher, and the DomainParticipant.
            The handle parameter can use the special value HANDLE_NIL.
            This means the instance identification is automatically inferred from instance_data (through the key).
            If the handle is a value other than HANDLE_NIL, it must be the value returned by register_instance when the instance was registered.
            Otherwise, the behavior is as follows:
            - If the handle corresponds to an existing instance but does not match the instance pointed to by the data argument,
              the behavior is generally undefined, but if the Service implementation can detect this, the operation should fail and return error code PRECONDITION_NOT_MET.
            - If the handle corresponds to a non-existent instance, the behavior is generally undefined, but if detectable, error code BAD_PARAMETER should be returned.
            If the RELIABILITY QoS kind is set to RELIABLE, this write operation can block when data would be lost or the limits specified by RESOURCE_LIMITS are exceeded.
            In such cases, the max_blocking_time setting of RELIABILITY determines the maximum duration the write operation can block until space becomes available.
            If space to store the data cannot be secured within that time, the operation fails and returns a TIMEOUT error.
            Specifically, the DataWriter's write operation may block in the following cases (though this list is not exhaustive):
            - If RESOURCE_LIMITS.max_samples < RESOURCE_LIMITS.max_instances * HISTORY.depth, when max_samples limit is exceeded, the Service may discard some samples from any instance (but maintain at least one sample per instance).
              If space is still insufficient after that, the write operation may block.
            - If RESOURCE_LIMITS.max_samples < RESOURCE_LIMITS.max_instances, the DataWriter may block regardless of HISTORY depth.
            Instead of blocking, the write operation may terminate immediately and return an OUT_OF_RESOURCES error, provided both of the following conditions are met:
            1. The reason for blocking is exceeding RESOURCE_LIMITS.
            2. The Service determines that the required resources are unlikely to become available within max_blocking_time (e.g., impossible unless the user unregisters an instance).
            If the provided handle is valid but does not match the instance referenced by data, the behavior is generally undefined, but if the Service can detect this, a PRECONDITION_NOT_MET error is returned.
            If the handle is invalid, the behavior is undefined or, if detectable, a BAD_PARAMETER error is returned.
        */
        // source_timestamp value provided somewhere... (source_timestamp attribute of SampleInfo)
        // Assert liveliness to Pub, DomainParticipant
        // if handle==InstanceHandle::NIL -> instance identification: automatically inferred through data.key
        // else
        //     if register_instance() != handle
        //
        // self.rtps_writer(handle, data related).history_cache.add_change(cache) // Rtps v2.5 Overview
        let timestamp = self.publisher_arc()?.participant_arc()?.get_current_time()?;
        self.write_w_timestamp(data, handle, timestamp)
    }

    pub fn write_w_timestamp(
        &self,
        data: &Foo,
        handle: InstanceHandle,
        timestamp: Time,
    ) -> DdsResult<()> {
        self.write_w_timestamp_inner(data, handle, timestamp)?;
        Ok(())
    }

    /// Write data and return the SampleIdentity (writer GUID + sequence number).
    /// `on_identity_assigned` is called with the allocated identity before serialization,
    /// allowing the caller to embed it into the data (e.g. RequestHeader.request_id). (7.8.1)
    /// Used by DDS-RPC for request-reply correlation.
    pub fn write_and_obtain_sample_identity(
        &self,
        data: &mut Foo,
        handle: InstanceHandle,
        on_identity_assigned: impl FnOnce(&mut Foo, Guid, SequenceNumber),
    ) -> DdsResult<(Guid, SequenceNumber)> {
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;
        let timestamp = self.publisher_arc()?.participant_arc()?.get_current_time()?;
        Self::validate_timestamp(&timestamp)?;

        let format = {
            let qos = self.qos.load();
            let extensibility = self.type_support.get_extensibility_kind();
            Self::resolve_serialization_format(
                qos.data_representation.effective_ids(),
                extensibility,
            )?
        };

        let key_info = if self.type_support.is_compute_key_provided() {
            let serialized_key = self.type_support.serialize_key(data as &dyn Any)?;
            let computed_handle = self.type_support.compute_key(data as &dyn Any);
            Some((serialized_key, computed_handle))
        } else {
            None
        };

        let (instance_handle, _) = self.resolve_write_instance(key_info, handle, timestamp)?;

        let type_support = self.type_support.clone();
        let seq_num;
        {
            let rtps_writer = self.get_rtps_writer()?;
            // The identity callback needs the sequence number, so serialization happens inside
            // this section; `current_coherent_start` is held until the cache is, which keeps
            // changes entering the history in sequence-number order.
            let coherent_start =
                self.current_coherent_start.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            let change = rtps_writer.new_change_with_rpc_callback(
                ChangeKind::Alive,
                instance_handle,
                Some(timestamp.into()),
                Box::new(move |guid, seq| {
                    on_identity_assigned(data, guid, seq);
                    type_support
                        .serialize(data as &dyn Any, Some(&format))
                        .unwrap_or_default()
                        .to_vec()
                }),
            );
            seq_num = change.sequence_number();
            let mut datawriter_cache =
                self.datawriter_cache.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            drop(coherent_start);
            datawriter_cache.add_change_with_cleanup(Arc::new(change), false)?;
        }

        self.update_liveliness()?;
        Ok((self.guid, seq_num))
    }

    // pub: needed by DDS-RPC for SampleIdentity construction
    pub fn guid(&self) -> Guid {
        self.guid
    }

    fn write_w_timestamp_inner(
        &self,
        data: &Foo,
        handle: InstanceHandle,
        timestamp: Time,
    ) -> DdsResult<SequenceNumber> {
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;
        Self::validate_timestamp(&timestamp)?;

        let format = {
            let qos = self.qos.load();
            let extensibility = self.type_support.get_extensibility_kind();
            Self::resolve_serialization_format(
                qos.data_representation.effective_ids(),
                extensibility,
            )?
        };

        let key_info = if self.type_support.is_compute_key_provided() {
            let serialized_key = self.type_support.serialize_key(data as &dyn Any)?;
            let computed_handle = self.type_support.compute_key(data as &dyn Any);
            Some((serialized_key, computed_handle))
        } else {
            None
        };

        let (instance_handle, _) = self.resolve_write_instance(key_info, handle, timestamp)?;

        let seq_num = self.add_change(
            ChangeKind::Alive,
            data as &dyn Any,
            &format,
            instance_handle,
            Some(timestamp.into()),
        )?;
        debug!("add_change completed in datawriter");

        self.update_liveliness()?;
        debug!("update_liveliness completed in datawriter");

        Ok(seq_num)
    }

    /// Write pre-serialized data directly, bypassing TypeSupport serialization.
    ///
    /// This is the primary write path for FFI/C users who serialize data in C
    /// using CDR utilities. The `serialized_data` must be a valid CDR-encoded
    /// byte sequence including the 4-byte encapsulation header.
    ///
    /// # Arguments
    /// * `serialized_data` - CDR-encoded bytes (with encapsulation header)
    /// * `serialized_key` - Ignored. The key and instance handle are always computed from
    ///   `serialized_data`.
    pub fn write_serialized(
        &self,
        serialized_data: &[u8],
        serialized_key: Option<&[u8]>,
    ) -> DdsResult<()> {
        let timestamp = self.publisher_arc()?.participant_arc()?.get_current_time()?;
        self.write_serialized_w_timestamp(serialized_data, serialized_key, timestamp)
    }

    /// Write pre-serialized data with an explicit timestamp.
    pub fn write_serialized_w_timestamp(
        &self,
        serialized_data: &[u8],
        serialized_key: Option<&[u8]>,
        timestamp: Time,
    ) -> DdsResult<()> {
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;
        Self::validate_timestamp(&timestamp)?;

        // Key and handle are derived canonically from the sample; any caller-
        // supplied key is ignored (bindings no longer pre-serialize the key).
        let _ = serialized_key;
        let key_info = self.serialized_key_info(serialized_data)?;

        let (instance_handle, _) =
            self.resolve_write_instance(key_info, InstanceHandle::NIL, timestamp)?;

        self.add_change_serialized(
            ChangeKind::Alive,
            serialized_data,
            instance_handle,
            Some(timestamp.into()),
        )?;

        self.update_liveliness()?;

        Ok(())
    }

    pub fn prepare_serialized_write(&self, capacity: usize) -> DdsResult<SerializedWriteLoan> {
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;
        let mut change = {
            let mut datawriter_cache =
                self.datawriter_cache.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            datawriter_cache.acquire_change()
        };

        let data = change.data_mut();
        data.clear();
        if data.capacity() < capacity {
            data.reserve(capacity - data.capacity());
        }

        Ok(SerializedWriteLoan { change })
    }

    pub fn commit_serialized_write(
        &self,
        mut loan: SerializedWriteLoan,
        actual_size: usize,
        serialized_key: Option<&[u8]>,
    ) -> DdsResult<()> {
        let _operation = self.lifecycle.begin_operation()?;

        if actual_size > loan.change.data_mut().capacity() {
            return Err(DdsError::BadParameter);
        }

        let timestamp = self.publisher_arc()?.participant_arc()?.get_current_time()?;
        self.is_enabled()?;
        Self::validate_timestamp(&timestamp)?;

        // Expose the caller-written bytes to derive key+handle canonically from
        // that sample. Any caller-supplied key is ignored. `reset` clears the
        // buffer length (bytes stay in capacity), so re-expose them afterwards.
        let _ = serialized_key;
        unsafe {
            loan.change.data_mut().set_len(actual_size);
        }
        let key_info = self.serialized_key_info(loan.change.data_mut())?;

        let (instance_handle, _) =
            self.resolve_write_instance(key_info, InstanceHandle::NIL, timestamp)?;

        let rtps_writer = self.get_rtps_writer()?;
        loan.change.reset(
            ChangeKind::Alive,
            rtps_writer.guid(),
            instance_handle,
            SequenceNumber::UNKNOWN,
            Some(timestamp.into()),
        );
        unsafe {
            loan.change.data_mut().set_len(actual_size);
        }
        let max_message_size = crate::common::env::send_max_message_size();
        loan.change
            .apply_fragmentation(max_message_size, rtps_writer.data_max_size_serialized() as usize);

        // Same ordering as `add_change_pooled_with`: hold `current_coherent_start` until the
        // cache is held so changes enter the history in sequence-number order.
        {
            let allocation = self.lock_gsn_allocation()?;
            let mut coherent_start =
                self.current_coherent_start.lock().map_err(|e| DdsError::Error(e.to_string()))?;

            let seq_num = rtps_writer.allocate_sequence_number();
            loan.change.set_sequence_number(seq_num);
            self.set_presentation_info(&mut loan.change, seq_num, &mut coherent_start)?;
            drop(allocation);

            let mut datawriter_cache =
                self.datawriter_cache.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            drop(coherent_start);
            datawriter_cache.add_change_with_cleanup(Arc::new(loan.change), false)?;
        }

        self.update_liveliness()?;

        Ok(())
    }

    /// Compute an InstanceHandle from raw key bytes.
    /// If key_bytes fits in 16 bytes, it is used directly as the KeyHash.
    /// Otherwise, MD5 hash is computed.
    /// Derive the canonical serialized key CDR and InstanceHandle from a full
    /// serialized sample via the type support — the spec RTPS KeyHash projection
    /// (§9.6.4.8, member-id order, nested @key recursion, max-size raw/MD5
    /// threshold) that native-Rust/derive and the dynamic path also produce. A
    /// no-key type (or a raw topic without a full TypeObject) yields an empty key
    /// and NIL handle. This replaces the former flat actual-length hashing so the
    /// serialized write/register/lookup handles match the wire KeyHash.
    fn key_info_from_serialized_sample(
        &self,
        sample: &[u8],
    ) -> DdsResult<(SerializedData, InstanceHandle)> {
        let boxed = self.type_support.deserialize(sample, None)?;
        let key = self.type_support.serialize_key(&*boxed)?;
        let handle = self.type_support.compute_key(&*boxed);
        Ok((key, handle))
    }

    /// `Some((canonical key CDR, handle))` when this sample carries a key, else
    /// `None` (no-key topic, or no full TypeObject on a raw keyed topic).
    fn serialized_key_info(
        &self,
        sample: &[u8],
    ) -> DdsResult<Option<(SerializedData, InstanceHandle)>> {
        if sample.is_empty() || !self.type_support.is_compute_key_provided() {
            return Ok(None);
        }
        let (key, handle) = self.key_info_from_serialized_sample(sample)?;
        if key.is_empty() {
            // is_compute_key_provided() is true but the key machinery produced nothing —
            // a keyed topic whose key cannot be computed (e.g. a raw topic without a full
            // TypeObject). Surface it instead of silently returning NIL, so keyed
            // register/dispose/unregister/lookup fail loudly rather than acting on a bogus
            // NIL instance.
            return Err(DdsError::PreconditionNotMet);
        }
        Ok(Some((key, handle)))
    }

    /// Register an instance from a full serialized sample.
    pub fn register_instance_serialized(&self, sample: &[u8]) -> DdsResult<InstanceHandle> {
        let timestamp = self.publisher_arc()?.participant_arc()?.get_current_time()?;
        self.register_instance_serialized_w_timestamp(sample, timestamp)
    }

    /// Register an instance from a full serialized sample with explicit timestamp.
    pub fn register_instance_serialized_w_timestamp(
        &self,
        sample: &[u8],
        timestamp: Time,
    ) -> DdsResult<InstanceHandle> {
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;
        Self::validate_timestamp(&timestamp)?;

        let (key_data, handle) = match self.serialized_key_info(sample)? {
            Some(info) => info,
            None => return Ok(InstanceHandle::NIL),
        };

        self.register_instance_inner(key_data, handle, timestamp)
    }

    /// Dispose an instance from a full serialized sample.
    pub fn dispose_serialized(&self, sample: &[u8], handle: InstanceHandle) -> DdsResult<()> {
        let timestamp = self.publisher_arc()?.participant_arc()?.get_current_time()?;
        self.dispose_serialized_w_timestamp(sample, handle, timestamp)
    }

    /// Dispose an instance from a full serialized sample with explicit timestamp.
    pub fn dispose_serialized_w_timestamp(
        &self,
        sample: &[u8],
        handle: InstanceHandle,
        timestamp: Time,
    ) -> DdsResult<()> {
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;
        Self::validate_timestamp(&timestamp)?;

        let (serialized_key, computed_handle) = match self.serialized_key_info(sample)? {
            Some(info) => info,
            None => return Ok(()),
        };
        let (serialized_key, resolved_handle) =
            self.resolve_dispose_key(serialized_key, computed_handle, handle)?;

        self.dispose_inner(serialized_key, resolved_handle, timestamp, None)
    }

    /// Unregister an instance from a full serialized sample.
    pub fn unregister_instance_serialized(
        &self,
        sample: &[u8],
        handle: InstanceHandle,
    ) -> DdsResult<()> {
        let timestamp = self.publisher_arc()?.participant_arc()?.get_current_time()?;
        self.unregister_instance_serialized_w_timestamp(sample, handle, timestamp)
    }

    /// Unregister an instance from a full serialized sample with explicit timestamp.
    pub fn unregister_instance_serialized_w_timestamp(
        &self,
        sample: &[u8],
        handle: InstanceHandle,
        timestamp: Time,
    ) -> DdsResult<()> {
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;
        Self::validate_timestamp(&timestamp)?;

        let serialized_key = match self.serialized_key_info(sample)? {
            Some((key, _)) => key,
            None => return Ok(()),
        };
        let (serialized_key, resolved_handle) =
            self.resolve_unregister_key(serialized_key, handle)?;

        self.unregister_instance_inner(serialized_key, resolved_handle, timestamp, None)
    }

    /// Dispose an instance identified only by its handle; the serialized key is
    /// looked up from the writer's instance registry.
    pub fn dispose_serialized_by_handle(&self, handle: InstanceHandle) -> DdsResult<()> {
        let _operation = self.lifecycle.begin_operation()?;
        let timestamp = self.publisher_arc()?.participant_arc()?.get_current_time()?;
        self.is_enabled()?;
        Self::validate_timestamp(&timestamp)?;

        if handle.is_nil() {
            return Err(DdsError::BadParameter);
        }
        let serialized_key = self.get_key_value_serialized(handle)?;
        self.dispose_inner(serialized_key, handle, timestamp, None)
    }

    /// Unregister an instance identified only by its handle; the serialized key is
    /// looked up from the writer's instance registry.
    pub fn unregister_instance_serialized_by_handle(
        &self,
        handle: InstanceHandle,
    ) -> DdsResult<()> {
        let _operation = self.lifecycle.begin_operation()?;
        let timestamp = self.publisher_arc()?.participant_arc()?.get_current_time()?;
        self.is_enabled()?;
        Self::validate_timestamp(&timestamp)?;

        if handle.is_nil() {
            return Err(DdsError::BadParameter);
        }
        let serialized_key = self.get_key_value_serialized(handle)?;
        self.unregister_instance_inner(serialized_key, handle, timestamp, None)
    }

    /// Lookup an instance handle from a full serialized sample.
    pub fn lookup_instance_serialized(&self, sample: &[u8]) -> DdsResult<InstanceHandle> {
        let serialized_key = match self.serialized_key_info(sample)? {
            Some((key, _)) => key,
            None => return Ok(InstanceHandle::NIL),
        };

        let key_instances =
            self.key_instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;

        Ok(key_instances.get(&serialized_key).copied().unwrap_or(InstanceHandle::NIL))
    }

    /// Get the serialized key bytes for a given instance handle.
    pub fn get_key_value_serialized(&self, handle: InstanceHandle) -> DdsResult<Arc<[u8]>> {
        let instances = self.instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;

        match instances.get(&handle) {
            Some((key_data, _, _)) => Ok(key_data.clone()),
            None => Err(DdsError::BadParameter),
        }
    }

    pub fn get_key_value(&self, key_holder: &mut Foo, handle: InstanceHandle) -> DdsResult<()> {
        // in: key_holder: <Foo>, handle: InstanceHandle
        // out: DdsError_t, key_holder: <Foo>
        /*
            This operation can be used to retrieve the instance key corresponding to an instance_handle.
            This operation only fills in the fields that constitute the key within the key_holder instance.
            If the InstanceHandle_t given as a_handle does not correspond to an existing data object known by the DataWriter, this operation may return BAD_PARAMETER.
            If the implementation cannot check for an invalid handle, the result in this situation is undefined (i.e., may exhibit unspecified behavior).
        */
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;

        if handle.is_nil() {
            return Err(DdsError::BadParameter);
        }

        {
            let instances = self.instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;

            if let Some((serialized_key, _time, _state)) = instances.get(&handle) {
                let instance_data = self.type_support.deserialize_key(serialized_key)?;
                if let Some(foo_data) = instance_data.downcast_ref::<Foo>() {
                    *key_holder = foo_data.clone();
                    Ok(()) // Return Ok on success
                } else {
                    Err(DdsError::Error(format!(
                        "Failed to downcast to {:?} type",
                        self.type_support.get_type_name()
                    )))
                }
            } else {
                Err(DdsError::BadParameter)
            }
        }
    }
    /// Look up the instance handle for the key fields of `instance`.
    pub fn lookup_instance(&self, instance: &Foo) -> DdsResult<InstanceHandle> {
        // in: instance: <Foo>
        // out: InstanceHandle
        /*
            This operation takes an instance as an argument and returns a handle that can be used in subsequent operations that take an instance handle as an argument.
            The passed instance is used solely for examining the fields that define the key.
            This operation does not register the instance.
            If the instance has not been previously registered,
            or if for any other reason the service cannot provide an instance handle,
            the service returns the special value HANDLE_NIL.
        */
        let _operation = self.lifecycle.begin_operation()?;
        let handle = self.type_support.compute_key(instance as &dyn Any);

        // Verify that the handle is actually registered
        {
            let instances = self.instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;

            Ok(match instances.get(&handle) {
                Some((_, _, _)) => handle,
                None => InstanceHandle::NIL, // unregistered instance
            })
        }
    }

    // For Entity
    pub fn set_listener(
        &self,
        listener: Option<Arc<dyn DataWriterListener<Foo = Foo>>>,
        mask: StatusMask,
    ) -> DdsResult<()> {
        let _operation = self.lifecycle.begin_operation()?;
        {
            match self.listener.write() {
                Ok(mut guard) => {
                    *guard = listener;
                }
                Err(e) => return Err(DdsError::Error(e.to_string())),
            }
        }
        {
            match self.mask.write() {
                Ok(mut guard) => {
                    *guard = mask;
                }
                Err(e) => return Err(DdsError::Error(e.to_string())),
            }
        }
        Ok(())
    }

    // For Entity
    pub fn get_listener(&self) -> DdsResult<Option<Arc<dyn DataWriterListener<Foo = Foo>>>> {
        let _operation = self.lifecycle.begin_operation()?;
        match self.listener.read() {
            Ok(guard) => Ok(guard.clone()),
            Err(e) => Err(DdsError::Error(e.to_string())),
        }
    }

    #[inline]
    pub fn assert_liveliness(&self) -> DdsResult<()> {
        <Self as DataWriterBase>::assert_liveliness(self)
    }

    #[inline]
    pub fn get_liveliness_lost_status(&self) -> DdsResult<LivelinessLostStatus> {
        <Self as DataWriterBase>::get_liveliness_lost_status(self)
    }

    #[inline]
    pub fn get_offered_deadline_missed_status(&self) -> DdsResult<OfferedDeadlineMissedStatus> {
        <Self as DataWriterBase>::get_offered_deadline_missed_status(self)
    }

    #[inline]
    pub fn get_offered_incompatible_qos_status(&self) -> DdsResult<OfferedIncompatibleQosStatus> {
        <Self as DataWriterBase>::get_offered_incompatible_qos_status(self)
    }

    #[inline]
    pub fn get_offered_incompatible_type_status(&self) -> DdsResult<OfferedIncompatibleTypeStatus> {
        <Self as DataWriterBase>::get_offered_incompatible_type_status(self)
    }

    #[inline]
    pub fn get_publication_matched_status(&self) -> DdsResult<PublicationMatchedStatus> {
        <Self as DataWriterBase>::get_publication_matched_status(self)
    }

    #[inline]
    pub fn get_topic(&self) -> DdsResult<Topic> {
        <Self as DataWriterBase>::get_topic(self)
    }

    #[inline]
    pub fn get_publisher(&self) -> DdsResult<Publisher> {
        <Self as DataWriterBase>::get_publisher(self)
    }

    #[inline]
    pub fn get_matched_subscriptions(&self) -> DdsResult<Vec<InstanceHandle>> {
        <Self as DataWriterBase>::get_matched_subscriptions(self)
    }

    #[inline]
    pub fn get_matched_subscription_data(
        &self,
        subscription_handle: InstanceHandle,
    ) -> DdsResult<SubscriptionBuiltinTopicData> {
        <Self as DataWriterBase>::get_matched_subscription_data(self, subscription_handle)
    }

    /// Blocks the calling thread until all data written by this DataWriter has been acknowledged
    /// by all matched reliable DataReaders, or until the specified timeout expires.
    ///
    /// This operation is useful when you need to ensure that all previously written data has been
    /// delivered and acknowledged before proceeding. This is commonly used before shutting down
    /// a publisher to ensure all data has been delivered.
    ///
    /// The operation only waits for acknowledgments from DataReaders with RELIABLE reliability QoS.
    /// Best-effort readers do not send acknowledgments.
    ///
    /// # Arguments
    ///
    /// * `max_wait` - Maximum duration to wait for acknowledgments. Use `Duration::infinite()` to wait indefinitely.
    ///
    /// # Returns
    ///
    /// Returns `Ok(())` if all data has been acknowledged, or a `DdsError` if the timeout expires
    /// or an error occurs.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// * `Timeout` - The max_wait duration expired before all data was acknowledged
    /// * The writer has been deleted
    /// * The writer is not enabled
    #[inline]
    pub fn wait_for_acknowledgments(&self, max_wait: Duration) -> DdsResult<()> {
        <Self as DataWriterBase>::wait_for_acknowledgments(self, max_wait)
    }

    pub(crate) fn is_enabled(&self) -> DdsResult<()> {
        if self.enabled.load(Ordering::SeqCst) {
            {
                let _ = self.get_rtps_writer()?;
            }
            Ok(())
        } else {
            Err(DdsError::NotEnabled)
        }
    }

    // Set the change's inline presentation QoS: the group sequence number under GROUP access
    // scope, and the coherent set ids while the publisher's coherent set is open.
    fn set_presentation_info(
        &self,
        change: &mut CacheChange,
        seq_num: SequenceNumber,
        coherent_start: &mut Option<SequenceNumber>,
    ) -> DdsResult<()> {
        let Some(publisher) = self.publisher.as_ref().and_then(Weak::upgrade) else {
            return Ok(());
        };
        let mut presentation_info = PresentationInfo::default();

        if publisher.is_group_access_scope()? {
            presentation_info.group_seq_num = Some(publisher.increment_group_seq_num()?);
            presentation_info.group_coherent_set = publisher.get_group_coherent_set_start()?;
        }

        if publisher.in_coherent_changes() {
            presentation_info.coherent_set = Some(*coherent_start.get_or_insert(seq_num));
        }

        change.set_presentation_info(presentation_info);
        Ok(())
    }

    // Lock the publisher's group sequence number allocation under GROUP access scope; None otherwise.
    fn lock_gsn_allocation(&self) -> DdsResult<Option<MutexGuard<'_, ()>>> {
        let Some(publisher) = self.publisher.as_ref().and_then(Weak::upgrade) else {
            return Ok(None);
        };

        if !publisher.is_group_access_scope()? {
            return Ok(None);
        }

        let allocation =
            self.gsn_allocation_lock.lock().map_err(|e| DdsError::Error(e.to_string()))?;
        Ok(Some(allocation))
    }

    /// DCPS cache length for the `[history-strict]` diagnostics.
    ///
    /// Shaped like [`StatefulWriter::rtps_cache_len`] so both can be passed straight into a
    /// `debug!` argument list. That laziness is the point: this takes a lock and allocates a
    /// `String`, and `log` is built with `release_max_level_error`, so in release the macro
    /// that consumes it cannot emit at all. Bound to a `let` outside the macro, the work ran on
    /// every reliable write to feed a line that could never print.
    fn dcps_cache_len(&self) -> String {
        match self.datawriter_cache.try_lock() {
            Ok(cache) => cache.changes_len().to_string(),
            Err(_) => "busy".to_string(),
        }
    }

    /// Pool-based add_change skeleton: acquire from pool → reset → fill buffer → add to history.
    /// Avoids per-write heap allocation by reusing CacheChange and its internal buffer.
    /// `fill` writes the payload into the reused buffer (already cleared by reset).
    fn add_change_pooled_with(
        &self,
        kind: ChangeKind,
        handle: InstanceHandle,
        source_timestamp: Option<RtpsTime>,
        fill: impl FnOnce(&mut Vec<u8>) -> DdsResult<()>,
    ) -> DdsResult<SequenceNumber> {
        let rtps_writer = self.get_rtps_writer()?;

        // 1. Acquire from pool (fast: Vec::pop)
        let mut change = {
            let mut cache =
                self.datawriter_cache.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            cache.acquire_change()
        };

        // 2. Fill the reused buffer before taking a sequence number: serialization and
        // fragmentation do not depend on it, and doing them here keeps them out of the
        // section below that decides the order changes enter the history.
        change.reset(kind, rtps_writer.guid(), handle, SequenceNumber::UNKNOWN, source_timestamp);
        fill(change.data_mut())?;
        let max_message_size = crate::common::env::send_max_message_size();
        change
            .apply_fragmentation(max_message_size, rtps_writer.data_max_size_serialized() as usize);

        // 3. Allocate the sequence number (and the group one) and add to history (may evict →
        // release back to pool). `current_coherent_start` is let go only once the cache is held,
        // so a concurrent write on this writer cannot enter the history ahead of a smaller SN.
        let seq_num = {
            let allocation = self.lock_gsn_allocation()?;
            let mut coherent_start =
                self.current_coherent_start.lock().map_err(|e| DdsError::Error(e.to_string()))?;

            let seq_num = rtps_writer.allocate_sequence_number();
            change.set_sequence_number(seq_num);
            self.set_presentation_info(&mut change, seq_num, &mut coherent_start)?;
            // Other writers of a GROUP publisher must not wait while this one waits on its cache.
            drop(allocation);

            let mut cache =
                self.datawriter_cache.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            drop(coherent_start);
            cache.add_change_with_cleanup(Arc::new(change), false)?;
            seq_num
        };

        // 5. Best-effort-only / no-reliable-reader writers get no ACKNACK, so the send
        // just completed is the only chance to purge. Runs after the cache lock is
        // released so the removal callback can re-lock it. No-op unless the all-acked
        // callback is registered (volatile + keep_all + !strict + reliable).
        if let Some(stateful_writer) = rtps_writer.as_any().downcast_ref::<StatefulWriter>() {
            debug!("[history-strict] trigger=send-complete seq={}", seq_num.to_i64());
            stateful_writer.process_acked_changes();
            debug!(
                "[history-strict] after send-complete rtps_len={} dcps_len={}",
                stateful_writer.rtps_cache_len(),
                self.dcps_cache_len()
            );
        }

        Ok(seq_num)
    }

    /// Pooled add_change for typed data: fills the buffer via TypeSupport serialization.
    fn add_change(
        &self,
        kind: ChangeKind,
        data: &dyn Any,
        format: &SerializationFormat,
        handle: InstanceHandle,
        source_timestamp: Option<RtpsTime>,
    ) -> DdsResult<SequenceNumber> {
        self.add_change_pooled_with(kind, handle, source_timestamp, |buf| {
            self.type_support.serialize_into(data, buf, Some(format))
        })
    }

    /// Pooled add_change for pre-serialized bytes: copies the bytes into the reused buffer.
    /// Used by the serialized write path and dispose/unregister (empty payload).
    fn add_change_serialized(
        &self,
        kind: ChangeKind,
        bytes: &[u8],
        handle: InstanceHandle,
        source_timestamp: Option<RtpsTime>,
    ) -> DdsResult<SequenceNumber> {
        self.add_change_pooled_with(kind, handle, source_timestamp, |buf| {
            buf.extend_from_slice(bytes);
            Ok(())
        })
    }

    fn register_instance_to_datawriter_cache(
        &self,
        instance_handle: InstanceHandle,
    ) -> DdsResult<()> {
        let mut datawriter_cache =
            self.datawriter_cache.lock().map_err(|e| DdsError::Error(e.to_string()))?;
        datawriter_cache.register_instance(instance_handle)?;

        Ok(())
    }

    pub(crate) fn get_rtps_writer(&self) -> DdsResult<Arc<dyn RtpsWriter + Send + Sync>> {
        let rtps_writer = self
            .rtps_writer
            .lock()
            .map_err(|e| DdsError::Error(e.to_string()))?
            .as_ref()
            .ok_or(DdsError::Error("RTPS Writer is not initialized".to_string()))?
            .upgrade()
            .ok_or(DdsError::Error("RTPS Writer is not initialized".to_string()))?;
        Ok(rtps_writer)
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn create_status_callback(
        &self,
    ) -> DdsResult<Arc<dyn Fn(StatusKind, Option<Arc<dyn StatusInfo>>) + Send + Sync>> {
        let weak_self =
            self.self_ref
                .lock()
                .map_err(|e| DdsError::Error(e.to_string()))?
                .clone()
                .ok_or(DdsError::Error("DataWriter is not properly initialized".to_string()))?;
        Ok(Arc::new(move |status, info| {
            if let Some(entity) = weak_self.upgrade() {
                let _ = entity.update_status(status, info);
            }
        }))
    }

    fn take_liveliness_lost_status(&self) -> DdsResult<LivelinessLostStatus> {
        let mut status_guard =
            self.liveliness_lost_status.lock().map_err(|e| DdsError::Error(e.to_string()))?;
        let result = *status_guard;

        // Reset count_change
        status_guard.total_count_change = 0;
        Ok(result)
    }
    fn take_offered_deadline_missed_status(&self) -> DdsResult<OfferedDeadlineMissedStatus> {
        let mut status_guard = self
            .offered_deadline_missed_status
            .lock()
            .map_err(|e| DdsError::Error(e.to_string()))?;
        let result = *status_guard;

        // Reset count_change
        status_guard.total_count_change = 0;
        Ok(result)
    }
    fn take_offered_incompatible_qos_status(&self) -> DdsResult<OfferedIncompatibleQosStatus> {
        let mut status_guard = self
            .offered_incompatible_qos_status
            .lock()
            .map_err(|e| DdsError::Error(e.to_string()))?;
        let result = status_guard.clone();

        // Reset count_change
        status_guard.total_count_change = 0;
        Ok(result)
    }
    #[allow(dead_code)]
    fn take_offered_incompatible_type_status(&self) -> DdsResult<OfferedIncompatibleTypeStatus> {
        let mut status_guard = self
            .offered_incompatible_type_status
            .lock()
            .map_err(|e| DdsError::Error(e.to_string()))?;
        let result = status_guard.clone();

        // Reset count_change
        status_guard.total_count_change = 0;
        Ok(result)
    }
    fn take_publication_matched_status(&self) -> DdsResult<PublicationMatchedStatus> {
        let mut status_guard =
            self.publication_matched_status.lock().map_err(|e| DdsError::Error(e.to_string()))?;
        let result = *status_guard;

        // Reset count_change
        status_guard.current_count_change = 0;
        status_guard.total_count_change = 0;
        Ok(result)
    }

    fn set_communication_status_propagation(
        &self,
        status_kind: &StatusKind,
        trigger_value: bool,
    ) -> DdsResult<()> {
        // 1. DataWriter StatusCondition
        self.get_statuscondition()?.set_communication_status(status_kind, trigger_value)?;
        // 2. Publisher StatusCondition
        let publisher = self.publisher_arc()?;
        publisher.set_communication_status(status_kind, trigger_value)?;
        // 3. DomainParticipant StatusCondition
        publisher.participant_arc()?.set_communication_status(status_kind, trigger_value)?;

        Ok(())
    }

    /// The listeners to call for `status_kind`: this writer's, then the Publisher's and the
    /// DomainParticipant's, each only when its own mask enables the status.
    #[allow(clippy::type_complexity)]
    fn enabled_listeners(
        &self,
        status_kind: StatusKind,
    ) -> DdsResult<(
        Option<Arc<dyn DataWriterListener<Foo = Foo>>>,
        Option<Arc<dyn PublisherListener>>,
        Option<Arc<dyn DomainParticipantListener>>,
    )> {
        if !self.get_listener_mask()?.contains(status_kind) {
            return Ok((None, None, None));
        }
        let publisher = self.publisher_arc()?;
        let publisher_listener = if publisher.get_listener_mask()?.contains(status_kind) {
            publisher.get_listener()?
        } else {
            None
        };
        let participant = publisher.participant_arc()?;
        let participant_listener = if participant.get_listener_mask()?.contains(status_kind) {
            participant.get_listener()?
        } else {
            None
        };
        Ok((self.get_listener()?, publisher_listener, participant_listener))
    }

    /// DDS 1.4 2.2.4.2.1: a status passed to a listener is reset before the call, so this
    /// writer's flag ends FALSE, even if an earlier event had raised it. The parents' flags
    /// are raised either way.
    fn raise_communication_status(
        &self,
        status_kind: &StatusKind,
        consumed: bool,
    ) -> DdsResult<()> {
        self.get_statuscondition()?.set_communication_status(status_kind, !consumed)?;
        let publisher = self.publisher_arc()?;
        publisher.set_communication_status(status_kind, true)?;
        publisher.participant_arc()?.set_communication_status(status_kind, true)?;

        Ok(())
    }

    fn handle_offered_deadline_missed_status(
        &self,
        info: Arc<OfferedDeadlineMissedStatus>,
    ) -> DdsResult<()> {
        let status = {
            let mut status_guard = self
                .offered_deadline_missed_status
                .lock()
                .map_err(|e| DdsError::Error(e.to_string()))?;

            status_guard.total_count += 1;
            status_guard.total_count_change += 1;
            status_guard.last_instance_handle = info.last_instance_handle();
            *status_guard
        };

        let (own, publisher_listener, participant_listener) =
            self.enabled_listeners(StatusKind::OFFERED_DEADLINE_MISSED)?;
        let consumed =
            own.is_some() || publisher_listener.is_some() || participant_listener.is_some();
        if consumed {
            let _ = self.take_offered_deadline_missed_status()?;
        }
        self.raise_communication_status(&StatusKind::OFFERED_DEADLINE_MISSED, consumed)?;
        if let Some(listener) = own {
            listener.on_offered_deadline_missed(self, &status);
        }
        if let Some(listener) = publisher_listener {
            listener.on_offered_deadline_missed(self, &status);
        }
        if let Some(listener) = participant_listener {
            listener.on_offered_deadline_missed(self, &status);
        }

        Ok(())
    }

    fn handle_offered_incompatible_qos_status(
        &self,
        info: Arc<OfferedIncompatibleQosStatus>,
    ) -> DdsResult<()> {
        let status = {
            let mut status_guard = self
                .offered_incompatible_qos_status
                .lock()
                .map_err(|e| DdsError::Error(e.to_string()))?;

            status_guard.total_count += 1;
            status_guard.total_count_change += 1;
            status_guard.last_policy_id = info.last_policy_id();
            status_guard.policies = info.policies();
            status_guard.clone()
        };

        let (own, publisher_listener, participant_listener) =
            self.enabled_listeners(StatusKind::OFFERED_INCOMPATIBLE_QOS)?;
        let consumed =
            own.is_some() || publisher_listener.is_some() || participant_listener.is_some();
        if consumed {
            let _ = self.take_offered_incompatible_qos_status()?;
        }
        self.raise_communication_status(&StatusKind::OFFERED_INCOMPATIBLE_QOS, consumed)?;
        if let Some(listener) = own {
            listener.on_offered_incompatible_qos(self, &status);
        }
        if let Some(listener) = publisher_listener {
            listener.on_offered_incompatible_qos(self, &status);
        }
        if let Some(listener) = participant_listener {
            listener.on_offered_incompatible_qos(self, &status);
        }

        Ok(())
    }

    fn handle_offered_incompatible_type_status(
        &self,
        _info: Arc<OfferedIncompatibleTypeStatus>,
    ) -> DdsResult<()> {
        {
            let mut status_guard = self
                .offered_incompatible_type_status
                .lock()
                .map_err(|e| DdsError::Error(e.to_string()))?;

            status_guard.total_count += 1;
            status_guard.total_count_change += 1;
        }

        // StatusCondition
        self.set_communication_status_propagation(&StatusKind::OFFERED_INCOMPATIBLE_TYPE, true)?;

        Ok(())
    }

    fn handle_liveliness_lost_status(&self) -> DdsResult<()> {
        let status = {
            let mut status_guard =
                self.liveliness_lost_status.lock().map_err(|e| DdsError::Error(e.to_string()))?;

            status_guard.total_count += 1;
            status_guard.total_count_change += 1;
            *status_guard
        };

        let (own, publisher_listener, participant_listener) =
            self.enabled_listeners(StatusKind::LIVELINESS_LOST)?;
        let consumed =
            own.is_some() || publisher_listener.is_some() || participant_listener.is_some();
        if consumed {
            let _ = self.take_liveliness_lost_status()?;
        }
        self.raise_communication_status(&StatusKind::LIVELINESS_LOST, consumed)?;
        if let Some(listener) = own {
            listener.on_liveliness_lost(self, &status);
        }
        if let Some(listener) = publisher_listener {
            listener.on_liveliness_lost(self, &status);
        }
        if let Some(listener) = participant_listener {
            listener.on_liveliness_lost(self, &status);
        }

        Ok(())
    }

    fn handle_publication_matched_status(
        &self,
        info: Arc<PublicationMatchedStatus>,
    ) -> DdsResult<()> {
        let status = {
            let mut status_guard = self
                .publication_matched_status
                .lock()
                .map_err(|e| DdsError::Error(e.to_string()))?;

            status_guard.current_count =
                (status_guard.current_count + info.current_count_change()).max(0);
            status_guard.current_count_change += info.current_count_change();
            if info.current_count_change() > 0 {
                status_guard.total_count += info.current_count_change();
                status_guard.total_count_change += info.current_count_change();
            }
            status_guard.last_subscription_handle = info.last_subscription_handle();
            *status_guard
        };

        let (own, publisher_listener, participant_listener) =
            self.enabled_listeners(StatusKind::PUBLICATION_MATCHED)?;
        let consumed =
            own.is_some() || publisher_listener.is_some() || participant_listener.is_some();
        if consumed {
            let _ = self.take_publication_matched_status()?;
        }
        self.raise_communication_status(&StatusKind::PUBLICATION_MATCHED, consumed)?;
        if let Some(listener) = own {
            listener.on_publication_matched(self, &status);
        }
        if let Some(listener) = publisher_listener {
            listener.on_publication_matched(self, &status);
        }
        if let Some(listener) = participant_listener {
            listener.on_publication_matched(self, &status);
        }

        Ok(())
    }

    pub(crate) fn get_datawriter_cache(
        &self,
    ) -> DdsResult<Arc<Mutex<DataWriterHistoryCache<Foo>>>> {
        Ok(self.datawriter_cache.clone())
    }

    fn update_liveliness(&self) -> DdsResult<()> {
        match self.get_qos_arc()?.liveliness.kind {
            LivelinessQosPolicyKind::Automatic => Ok(()),
            LivelinessQosPolicyKind::ManualByParticipant => {
                let wlp = self
                    .wlp_logic
                    .as_ref()
                    .ok_or(DdsError::Error("WLP not initialized".to_string()))?;
                // Update Participant liveliness
                match wlp.update_local_participant_liveliness() {
                    Ok(()) => Ok(()),
                    Err(e) => Err(DdsError::Error(e.to_string())),
                }
            }
            LivelinessQosPolicyKind::ManualByTopic => {
                // Update own writer liveliness (LivelinessMonitor)
                let wlp = self
                    .wlp_logic
                    .as_ref()
                    .ok_or(DdsError::Error("WLP not initialized".to_string()))?;
                // Update Participant liveliness
                let writer_guid = self.get_rtps_writer()?.guid();
                match wlp.renew_asserting_writer(&writer_guid) {
                    Ok(()) => Ok(()),
                    Err(e) => Err(DdsError::Error(e.to_string())),
                }
            }
        }
    }

    /// Common logic for register_instance after key serialization and handle computation.
    fn register_instance_inner(
        &self,
        serialized_key: SerializedData,
        handle: InstanceHandle,
        timestamp: Time,
    ) -> DdsResult<InstanceHandle> {
        let _operation = self.lifecycle.begin_operation()?;
        self.register_instance_to_datawriter_cache(handle)?;

        {
            let mut instances =
                self.instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;

            match instances.get(&handle) {
                Some((_, _, InstanceState::Registered)) => {
                    return Ok(handle);
                }
                Some((_, _, InstanceState::Unregistered))
                | Some((_, _, InstanceState::Disposed))
                | None => {}
            }

            instances
                .insert(handle, (serialized_key.clone(), timestamp, InstanceState::Registered));

            let mut key_instances =
                self.key_instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            key_instances.insert(serialized_key, handle);

            let monitor_guard =
                self.deadline_monitor.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            if let Some(monitor) = monitor_guard.as_ref() {
                monitor.track_instance(&handle);
            }

            log::debug!("Registering Instance - handle: {}", handle);
        }
        Ok(handle)
    }

    // Wrap a headerless big-endian key as a wire serializedKey SerializedPayload in the
    // writer's data representation. Empty stays empty so no K-flag is set.
    fn key_to_wire_payload(
        &self,
        serialized_key: &[u8],
        typed: Option<&Foo>,
    ) -> DdsResult<SerializedData> {
        if serialized_key.is_empty() {
            return Ok(Arc::from(Vec::new()));
        }
        let format = {
            let qos = self.qos.load();
            let extensibility = self.type_support.get_extensibility_kind();
            Self::resolve_serialization_format(
                qos.data_representation.effective_ids(),
                extensibility,
            )?
        };
        // Encode the key as a wire serializedKey in `format` via the type support, so the
        // encapsulation header and body alignment always agree (XCDR1 => 8-byte max
        // alignment, XCDR2 => max-align-4). The previous inline CDR arm reused the
        // max-align-4 KeyHash body under an XCDR1 (CDR_BE) header, which a spec-compliant
        // peer misparses for keys carrying an 8-byte member at a 4-but-not-8 offset.
        match typed {
            // Have the value: encode the key straight to `format`.
            Some(data) => self.type_support.serialize_key_payload(data as &dyn Any, &format),
            // Only the headerless big-endian key bytes: decode them, then re-encode in `format`.
            None => {
                let key_any = self.type_support.deserialize_key(serialized_key)?;
                self.type_support.serialize_key_payload(&*key_any, &format)
            }
        }
    }

    fn dispose_inner(
        &self,
        serialized_key: SerializedData,
        resolved_handle: InstanceHandle,
        timestamp: Time,
        typed: Option<&Foo>,
    ) -> DdsResult<()> {
        let _operation = self.lifecycle.begin_operation()?;
        let mut instances = self.instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;

        match instances.get(&resolved_handle) {
            Some((_, _, InstanceState::Registered)) | Some((_, _, InstanceState::Unregistered)) => {
            }
            Some((_, _, InstanceState::Disposed)) => {
                return Ok(());
            }
            None => {
                return Err(DdsError::BadParameter);
            }
        }

        instances
            .insert(resolved_handle, (serialized_key.clone(), timestamp, InstanceState::Disposed));

        let monitor_guard =
            self.deadline_monitor.lock().map_err(|e| DdsError::Error(e.to_string()))?;
        if !resolved_handle.is_nil() {
            if let Some(monitor) = monitor_guard.as_ref() {
                monitor.cancel_instance(&resolved_handle);
            }
        }

        // Carry the key on the wire as a serializedKey payload (K-flag): peers without a
        // reversible KeyHash (e.g. >16-byte string keys) need it to identify the instance.
        let wire_key = self.key_to_wire_payload(&serialized_key, typed)?;
        self.add_change_serialized(
            ChangeKind::NotAliveDisposed,
            &wire_key,
            resolved_handle,
            Some(timestamp.into()),
        )?;

        self.update_liveliness()?;

        Ok(())
    }

    /// Common logic for unregister_instance after key resolution and handle validation.
    fn unregister_instance_inner(
        &self,
        serialized_key: SerializedData,
        resolved_handle: InstanceHandle,
        timestamp: Time,
        typed: Option<&Foo>,
    ) -> DdsResult<()> {
        let _operation = self.lifecycle.begin_operation()?;
        let mut instances = self.instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;

        match instances.get(&resolved_handle) {
            Some((_, _, InstanceState::Registered)) => {}
            Some((_, _, _)) => {
                return Err(DdsError::BadParameter);
            }
            None => {
                return Err(DdsError::BadParameter);
            }
        }

        instances.insert(
            resolved_handle,
            (serialized_key.clone(), timestamp, InstanceState::Unregistered),
        );

        let monitor_guard =
            self.deadline_monitor.lock().map_err(|e| DdsError::Error(e.to_string()))?;
        if let Some(monitor) = monitor_guard.as_ref() {
            monitor.cancel_instance(&resolved_handle);
        }

        let change_kind =
            if self.get_qos_arc()?.writer_data_lifecycle.autodispose_unregistered_instances {
                ChangeKind::NotAliveDisposedUnregistered
            } else {
                ChangeKind::NotAliveUnregistered
            };

        let wire_key = self.key_to_wire_payload(&serialized_key, typed)?;
        self.add_change_serialized(
            change_kind,
            &wire_key,
            resolved_handle,
            Some(timestamp.into()),
        )?;

        self.update_liveliness()?;

        Ok(())
    }

    /// Common logic for write instance resolution: auto-register if needed, validate handle,
    /// and update deadline monitor.
    ///
    /// `key_info`: If the topic has keys, `Some((serialized_key, computed_handle))`.
    ///             For no-key topics, `None`.
    /// `handle`: The user-provided handle (may be NIL).
    /// `timestamp`: Source timestamp.
    ///
    /// Returns `(instance_handle, is_new_instance)`.
    fn resolve_write_instance(
        &self,
        key_info: Option<(SerializedData, InstanceHandle)>,
        handle: InstanceHandle,
        timestamp: Time,
    ) -> DdsResult<(InstanceHandle, bool)> {
        let mut instance_handle = InstanceHandle::NIL;
        let mut is_new_instance = false;

        if let Some((serialized_key, computed_handle)) = key_info {
            let existing_handle = {
                let key_instances =
                    self.key_instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;
                key_instances.get(&serialized_key).copied()
            };

            instance_handle = if let Some(h) = existing_handle {
                h
            } else {
                {
                    let mut instances =
                        self.instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;
                    instances.insert(
                        computed_handle,
                        (serialized_key.clone(), timestamp, InstanceState::Registered),
                    );
                }
                {
                    let mut key_instances =
                        self.key_instances.lock().map_err(|e| DdsError::Error(e.to_string()))?;
                    key_instances.insert(serialized_key, computed_handle);
                }
                is_new_instance = true;
                computed_handle
            };
        }

        if !handle.is_nil() && handle != instance_handle {
            return Err(DdsError::PreconditionNotMet);
        }

        let monitor_guard =
            self.deadline_monitor.lock().map_err(|e| DdsError::Error(e.to_string()))?;
        if let Some(monitor) = monitor_guard.as_ref() {
            if is_new_instance || instance_handle.is_nil() {
                monitor.track_instance(&instance_handle);
            }
            monitor.reschedule_instance(&instance_handle);
        }

        Ok((instance_handle, is_new_instance))
    }
}

impl<Foo> DataWriter<Foo>
where
    Foo: DdsType,
{
    /// Registers a data instance with the DataWriter.
    ///
    /// This operation informs the service that the application intends to modify a particular
    /// instance. This gives the service an opportunity to pre-configure resources for improved
    /// performance. The operation returns a handle that can be used in subsequent `write()` or
    /// `dispose()` operations for this instance.
    ///
    /// This operation is **idempotent**: calling it on an already-registered instance returns
    /// the existing handle. This allows you to look up the handle for a given instance.
    ///
    /// Using this operation is optional - you can call `write()` directly with `InstanceHandle::NIL`
    /// to have the service identify instances by examining the key fields. However, pre-registering
    /// instances can improve performance when writing frequently to the same instances.
    ///
    /// # Arguments
    ///
    /// * `instance` - The data instance whose key fields identify the instance to register
    ///
    /// # Returns
    ///
    /// Returns `Ok(InstanceHandle)` that can be used in subsequent write/dispose operations,
    /// or `InstanceHandle::NIL` if the service chooses not to allocate a handle.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// * `OutOfResources` - Resource limits exceeded
    /// * The writer has been deleted
    pub fn register_instance(&self, instance: &Foo) -> DdsResult<InstanceHandle> {
        /*
            This operation informs the service that the application intends to modify a particular instance.
            This provides the service an opportunity to pre-configure resources for improved performance.
            This operation takes an instance as a parameter (to obtain the key value) and returns a handle that can be used in subsequent write or dispose operations for that instance.
            This operation should be performed before calling all operations that modify the instance, such as write, write_w_timestamp, dispose, and dispose_w_timestamp.
            If the service chooses not to allocate a handle for that instance, the special value HANDLE_NIL may be returned.
            This operation can block under the same conditions as described for the write operation (section 2.2.2.4.2.11), and in that case may return TIMEOUT.
            Additionally, it may return OUT_OF_RESOURCES under the same conditions.
            The register_instance operation is **idempotent**. That is, if called again on an already-registered instance, it simply returns the already-allocated handle.
            This allows it to be used to look up and retrieve the handle allocated to a given instance.
            Using this operation explicitly is optional; the application can call the write operation directly and specify HANDLE_NIL to have the service identify the instance by examining the 'key'.
        */
        // Pre-register an instance for a specific key to optimize performance
        //
        // This function notifies the DDS service in advance that the application plans to send data repeatedly with a specific key
        // Based on this information, the service pre-allocates resources for that key and optimizes internal structures -> improving performance of subsequent write operations
        //
        // # Arguments
        // * `instance` - instance for obtaining the key value
        //
        // # Returns
        // `InstanceHandle` to use in subsequent write/dispose operations
        // `HANDLE_NIL` may be returned if the service decides not to allocate a handle.
        //
        // # Notes
        // - This operation is optional. Write operations work normally without it, but
        //   it provides performance benefits when frequent writes with the same key are expected.
        // - When called on an already-registered instance, returns the existing allocated handle.
        // - This operation guarantees idempotency (idempotency == property where performing an operation multiple times produces the same result, safe for accidental duplicate calls)
        //
        // # Errors
        // - `TIMEOUT`: timeout can occur under the same conditions as write operations.
        // - `OUT_OF_RESOURCES`: can occur when resources are insufficient.
        let timestamp = self.publisher_arc()?.participant_arc()?.get_current_time().unwrap();
        self.register_instance_w_timestamp(instance, timestamp)
    }

    pub fn register_instance_w_timestamp(
        &self,
        instance: &Foo,
        timestamp: Time,
    ) -> DdsResult<InstanceHandle> {
        /*
            This operation performs the same function as register_instance,
            and can be used instead of register_instance when the application wants to specify a source_timestamp value.
            The source_timestamp can affect the relative order in which Readers observe events originating from multiple Writers.
            For more details on this, refer to the DESTINATION_ORDER QoS policy (section 2.2.3.17).
            This operation can result in TIMEOUT under the same conditions described for the write operation (section 2.2.2.4.2.11),
            and may also return an OUT_OF_RESOURCES error under the same conditions
        */
        // let start_time = Time::now();
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;

        if !self.type_support.is_compute_key_provided() {
            log::warn!("register_instance on no-key topic has no effect");
            return Ok(InstanceHandle::NIL);
        }

        Self::validate_timestamp(&timestamp)?;

        let serialized_key = self.type_support.serialize_key(instance as &dyn Any)?;
        let handle = self.type_support.compute_key(instance as &dyn Any);

        self.register_instance_inner(serialized_key, handle, timestamp)
    }
    pub fn unregister_instance(&self, instance: &Foo, handle: InstanceHandle) -> DdsResult<()> {
        // in: instance: <Foo>, handle: InstanceHandle
        // out: DdsError_t
        /*
            This operation performs the reverse of register_instance. It should only be called on currently registered instances.
            The unregister_instance operation should be called only once per instance, even if register_instance was called multiple times for that instance.
            This operation informs the service that the DataWriter no longer intends to modify this data instance.
            It also indicates that the service may remove all information about this instance locally.
            After calling unregister_instance, the handle previously allocated for that instance should no longer be used.
            The handle parameter can use the special value HANDLE_NIL.
            This value means to automatically infer the identity of the instance (identified through the key).
            If the handle value is not HANDLE_NIL, it must match the value returned when the instance was registered by register_instance.
            Otherwise, the following behavior occurs:
            If the handle references an instance that actually exists but does not match the instance pointed to by the 'instance' parameter,
            the behavior is generally unspecified, but if the service implementation can detect this, the operation fails and returns error code PRECONDITION_NOT_MET.
            If the handle references a non-existent instance, the behavior is generally unspecified, but
            if the service implementation can detect this, the operation fails and returns error code BAD_PARAMETER.
            After that, if the application wants to modify (write or dispose) the instance, it must register it again or use HANDLE_NIL to identify the instance without registration.
            This operation does not mean the instance has been deleted (that role is performed by dispose).
            unregister_instance simply means the DataWriter has "nothing more to say" about that instance.
            DataReader entities reading that instance will eventually receive a sample with instance state NOT_ALIVE_NO_WRITERS if no DataWriter is writing that instance anymore.
            This operation can affect the ownership of the data instance (section 2.2.3.9 OWNERSHIP and section 2.2.3.23.1 Ownership Interpretation in Redundant Systems).
            If the DataWriter was the exclusive owner of the instance, calling unregister_instance will relinquish that ownership.
            This operation can result in TIMEOUT under the same conditions described for the write operation (section 2.2.2.4.2.11),
            and additionally can return the following error codes: TIMEOUT, PRECONDITION_NOT_MET.
        */
        // let timestamp = self.get_publisher()?.get_participant()?.get_current_time().unwrap();
        let timestamp = Time::now();
        self.unregister_instance_w_timestamp(instance, handle, timestamp)
    }

    pub fn unregister_instance_w_timestamp(
        &self,
        instance: &Foo,
        handle: InstanceHandle,
        timestamp: Time,
    ) -> DdsResult<()> {
        // in: instance: <Foo>, handle: InstanceHandle, timestamp: Time
        // out: DdsError_t
        /*
            This operation performs the same function as unregister_instance,
            and can be used instead of unregister_instance when the application wants to specify a source_timestamp value.
            The source_timestamp can affect the relative order in which Readers observe events originating from multiple Writers.
            For more details, refer to the DESTINATION_ORDER QoS policy (section 2.2.3.17).
            Constraints on the handle parameter value and the corresponding error behavior are the same as specified for the unregister_instance operation (section 2.2.2.4.2.7).
            This operation can result in TIMEOUT under the same conditions described for the write operation (section 2.2.2.4.2.11).
        */
        // let start_time = Time::now();
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;
        if !self.type_support.is_compute_key_provided() {
            log::warn!("unregister on no-key topic has no effect");
            return Ok(());
        }
        Self::validate_timestamp(&timestamp)?;

        let serialized_key = self.type_support.serialize_key(instance as &dyn Any)?;
        let (serialized_key, resolved_handle) =
            self.resolve_unregister_key(serialized_key, handle)?;

        self.unregister_instance_inner(serialized_key, resolved_handle, timestamp, Some(instance))
    }
}

impl<Foo: 'static + Clone> DataWriterBase for DataWriter<Foo> {
    fn assert_liveliness(&self) -> DdsResult<()> {
        // out: DdsError_t
        /*
            This operation manually asserts the liveliness of the DataWriter.
            This is used in conjunction with the LIVELINESS QoS policy (see section 2.2.3, Supported QoS) to inform the service that the entity is still in an active state.
            This operation only needs to be used when the LIVELINESS setting is MANUAL_BY_PARTICIPANT or MANUAL_BY_TOPIC; otherwise, it has no effect.
            Note: When data is written through the write operation on a DataWriter, liveliness is automatically asserted for both that DataWriter itself and its DomainParticipant.
            Therefore, the assert_liveliness operation only needs to be used when the application does not write data regularly.
        */
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;

        match self.get_qos_arc()?.liveliness.kind {
            LivelinessQosPolicyKind::Automatic => Ok(()),
            LivelinessQosPolicyKind::ManualByParticipant => {
                self.publisher_arc()?.participant_arc()?.assert_liveliness()
            }
            LivelinessQosPolicyKind::ManualByTopic => {
                let rtps_writer = self.get_rtps_writer()?;
                if rtps_writer.assert_liveliness() {
                    Ok(())
                } else {
                    Err(DdsError::Error("Failed to assert writer liveliness".to_string()))
                }
            }
        }
    }

    fn get_liveliness_lost_status(&self) -> DdsResult<LivelinessLostStatus> {
        /*
            This operation provides access to the LIVELINESS_LOST communication status.
            Refer to Section 2.2.4.1 Communication Status for a description of communication status.
        */
        let _operation = self.lifecycle.begin_operation()?;

        let mut status_guard =
            self.liveliness_lost_status.lock().map_err(|e| DdsError::Error(e.to_string()))?;
        let result = *status_guard;

        // 1. Reset total_count_change
        status_guard.total_count_change = 0;

        self.set_communication_status_propagation(&StatusKind::LIVELINESS_LOST, false)?;

        Ok(result)
    }

    fn get_offered_deadline_missed_status(&self) -> DdsResult<OfferedDeadlineMissedStatus> {
        /*
            This operation provides access to the OFFERED_DEADLINE_MISSED communication status.
            Refer to Section 2.2.4.1 Communication Status for a description of communication status.
        */
        let _operation = self.lifecycle.begin_operation()?;

        let mut status_guard = self
            .offered_deadline_missed_status
            .lock()
            .map_err(|e| DdsError::Error(e.to_string()))?;
        let result = *status_guard;

        // 1. Reset total_count_change
        status_guard.total_count_change = 0;

        self.set_communication_status_propagation(&StatusKind::OFFERED_DEADLINE_MISSED, false)?;

        Ok(result)
    }

    fn get_offered_incompatible_qos_status(&self) -> DdsResult<OfferedIncompatibleQosStatus> {
        /*
            This operation provides access to the OFFERED_INCOMPATIBLE_QOS communication status.
            Refer to Section 2.2.4.1 Communication Status for a description of communication status.
        */
        let _operation = self.lifecycle.begin_operation()?;

        let mut status_guard = self
            .offered_incompatible_qos_status
            .lock()
            .map_err(|e| DdsError::Error(e.to_string()))?;
        let result = status_guard.clone();

        // 1. Reset total_count_change
        status_guard.total_count_change = 0;

        self.set_communication_status_propagation(&StatusKind::OFFERED_INCOMPATIBLE_QOS, false)?;

        Ok(result)
    }

    fn get_offered_incompatible_type_status(&self) -> DdsResult<OfferedIncompatibleTypeStatus> {
        /*
            This operation provides access to the OFFERED_INCOMPATIBLE_TYPE communication status.
            Refer to Section 2.2.4.1 Communication Status for a description of communication status.
        */
        let _operation = self.lifecycle.begin_operation()?;

        let mut status_guard = self
            .offered_incompatible_type_status
            .lock()
            .map_err(|e| DdsError::Error(e.to_string()))?;
        let result = status_guard.clone();

        // 1. Reset total_count_change
        status_guard.total_count_change = 0;

        self.set_communication_status_propagation(&StatusKind::OFFERED_INCOMPATIBLE_TYPE, false)?;

        Ok(result)
    }

    fn get_publication_matched_status(&self) -> DdsResult<PublicationMatchedStatus> {
        // out: DdsError_t, status: PublicationMatchedStatus
        /*
            This operation provides access to the PUBLICATION_MATCHED communication status.
            Refer to Section 2.2.4.1 Communication Status for a description of communication status.
        */
        let _operation = self.lifecycle.begin_operation()?;

        let mut status_guard =
            self.publication_matched_status.lock().map_err(|e| DdsError::Error(e.to_string()))?;
        let result = *status_guard;

        status_guard.total_count_change = 0;
        status_guard.current_count_change = 0;

        self.set_communication_status_propagation(&StatusKind::PUBLICATION_MATCHED, false)?;

        Ok(result)
    }

    fn get_topic(&self) -> DdsResult<Topic> {
        let _operation = self.lifecycle.begin_operation()?;
        if let Some(weak_ref) = self.topic.as_ref() {
            // Attempt to upgrade Weak<T> to Arc<T>
            if let Some(topic_arc) = weak_ref.upgrade() {
                return Ok((*topic_arc).clone());
            }
        }

        // topic is None or reference has expired
        Err(DdsError::Error("Topic reference is invalid or expired".to_string()))
    }

    fn get_publisher(&self) -> DdsResult<Publisher> {
        let _operation = self.lifecycle.begin_operation()?;
        if let Some(weak_ref) = self.publisher.as_ref() {
            // Attempt to upgrade Weak<T> to Arc<T>
            if let Some(publisher_arc) = weak_ref.upgrade() {
                return Ok((*publisher_arc).clone());
            }
        }

        // publisher is None or reference has expired
        Err(DdsError::Error("Publisher reference is invalid or expired".to_string()))
    }

    fn get_matched_subscriptions(&self) -> DdsResult<Vec<InstanceHandle>> {
        // subscription_handles: InstanceHandle[]
        // out: DdsError_t, subscription_handles: InstanceHandle[]
        /*
            This operation retrieves the list of subscriptions "associated" with the current DataWriter. "Associated" means subscriptions of the same Topic with compatible QoS,
            which the application has not specified to ignore through the DomainParticipant's ignore_subscription operation.
            The handles in the subscription_handles list are the handles used by the DDS implementation to locally identify the corresponding matched DataReader entities.
            These handles match the values that appear in the instance_handle field of SampleInfo when reading the "DCPSSubscriptions" Builtin Topic.
            If the DDS middleware does not maintain connection information locally, this operation may fail.
        */
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;
        let matched_readers_guids;
        {
            let rtps_writer = self.get_rtps_writer()?;
            matched_readers_guids = rtps_writer.matched_readers_guids();
        }
        let mut subscription_handles = Vec::new();
        for guid in matched_readers_guids {
            subscription_handles.push(InstanceHandle::from_guid(&guid));
        }
        Ok(subscription_handles)
    }

    fn get_matched_subscription_data(
        &self,
        subscription_handle: InstanceHandle,
    ) -> DdsResult<SubscriptionBuiltinTopicData> {
        // in: subscription_data: SubscriptionBuiltinTopicData, subscription_handle: InstanceHandle
        // out: DdsError_t, subscription_data: SubscriptionBuiltinTopicData
        /*
            This operation retrieves information about a subscription "associated" with the current DataWriter.
            "Associated" means a subscription of the same Topic with compatible QoS,
            which the application has not specified to ignore through the DomainParticipant's ignore_subscription operation.
            The subscription_handle must represent a subscription associated with the current DataWriter; otherwise, this operation fails and returns BAD_PARAMETER.
            The get_matched_subscriptions operation can be used to find subscriptions associated with the current DataWriter.
            Additionally, if the middleware does not internally possess the information needed to populate subscription_data, this operation may fail and return UNSUPPORTED.
        */
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;
        let reader_guid = subscription_handle.to_guid();
        {
            let rtps_writer = self.get_rtps_writer()?;
            if let Ok(data) = rtps_writer.get_matched_subscription_data(reader_guid) {
                return Ok(data);
            }
        }
        Err(DdsError::BadParameter)
    }

    fn wait_for_acknowledgments(&self, max_wait: Duration) -> DdsResult<()> {
        // in: max_wait: Duration
        // out: DdsError_t
        /*
        This operation is intended to be used only when the DataWriter's RELIABILITY QoS kind is set to RELIABLE.
        Otherwise, this operation returns RETCODE_OK immediately.
        The wait_for_acknowledgments operation blocks the calling thread,
        waiting until all data written by the DataWriter has been acknowledged by all matched DataReader entities with RELIABILITY QoS kind set to RELIABLE, or until the period specified by the max_wait parameter elapses.
        It terminates when whichever of the two conditions is reached first.
        An OK return value means all written samples have been acknowledged by all reliable matched data readers.
        A TIMEOUT return value indicates that max_wait has elapsed but some data has not yet been acknowledged.
        */
        let _operation = self.lifecycle.begin_operation()?;
        self.is_enabled()?;
        let reliability = self.get_qos_arc()?.reliability;
        if reliability.kind != ReliabilityQosPolicyKind::Reliable {
            return Ok(());
        }

        let rtps_writer = self.get_rtps_writer()?;
        if !rtps_writer.wait_for_all_acked(max_wait) {
            return Err(DdsError::Timeout);
        }

        Ok(())
    }
}

impl<Foo: 'static + Clone> DataWriterInternal for DataWriter<Foo> {
    fn has_rtps_writer(&self) -> bool {
        self.get_rtps_writer().is_ok()
    }

    fn clone_boxed(&self) -> Box<dyn DataWriterInternal<Qos = DataWriterQos> + Send> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_type_id(&self) -> TypeId {
        TypeId::of::<Foo>()
    }

    fn disable(&self) -> DdsResult<()> {
        self.set_listener(None, StatusMask::default())
    }

    fn delete(&self) {
        // Shutdown deadline monitor
        let monitor_to_drop = if let Ok(mut monitor_guard) = self.deadline_monitor.lock() {
            monitor_guard.take() // Take ownership, will drop after lock is released
        } else {
            None
        };
        drop(monitor_to_drop);

        let value_to_drop = self.self_ref.lock().ok().and_then(|mut guard| guard.take());
        drop(value_to_drop);

        self.lifecycle.mark_deleted_and_await_operation_completion();
    }

    fn mark_deleted_and_await_operation_completion(&self) {
        self.lifecycle.mark_deleted_and_await_operation_completion();
    }

    fn is_builtin(&self) -> bool {
        self.is_builtin
    }

    // Mark the end of this writer's coherent set with a payload-less marker. Under GROUP scope it
    // is an End Coherent Set carrying the group inline QoS, sent even by a writer that wrote nothing.
    fn end_coherent_set(&self, presentation_info: Option<&PresentationInfo>) -> DdsResult<()> {
        // Held until the marker's sequence number is allocated, so writes order around the marker.
        let mut coherent_start =
            self.current_coherent_start.lock().map_err(|e| DdsError::Error(e.to_string()))?;
        let coherent_set_start = coherent_start.take();

        // No open set and no group inline QoS to carry: nothing to mark.
        if coherent_set_start.is_none() && presentation_info.is_none() {
            return Ok(());
        }

        // A writer with no rtps writer announced nothing, so it has no end to mark.
        let Ok(rtps_writer) = self.get_rtps_writer() else {
            return Ok(());
        };

        let timestamp = self.publisher_arc()?.participant_arc()?.get_current_time()?;
        let mut change = {
            let mut cache =
                self.datawriter_cache.lock().map_err(|e| DdsError::Error(e.to_string()))?;
            cache.acquire_change()
        };
        let seq_num = rtps_writer.allocate_sequence_number();

        change.reset(
            ChangeKind::Alive,
            rtps_writer.guid(),
            InstanceHandle::NIL,
            seq_num,
            Some(timestamp.into()),
        );

        // Let go of `current_coherent_start` only once the cache is held, so a concurrent
        // write cannot enter the history ahead of this marker's sequence number.
        let mut cache = self.datawriter_cache.lock().map_err(|e| DdsError::Error(e.to_string()))?;
        drop(coherent_start);
        let Some(presentation_info) = presentation_info else {
            cache.add_change_with_cleanup(Arc::new(change), false)?;
            return Ok(());
        };

        change.set_presentation_info(PresentationInfo {
            coherent_set: coherent_set_start,
            ..presentation_info.clone()
        });
        cache.add_end_coherent_set(Arc::new(change))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::domain_participant_factory::DomainParticipantFactory;
    use crate::domain::qos::DomainParticipantQos;
    use crate::infrastructure::qos_policy::HistoryQosPolicyKind;
    use crate::publication::qos::PublisherQos;
    use crate::rtps::messages::submessages::{gap, heartbeat};
    use crate::topic::qos::TopicQos;
    use std::{sync::atomic::AtomicUsize, thread};

    use super::*;

    // Test struct - for detecting drop
    use crate::dcps::topic::type_support::DdsType;

    #[derive(DdsType)]
    pub struct TestData {
        #[dds(key)]
        id: u32,
    }

    // Releases the user handle first and the write path's participant handle last.
    // The factory must still own the participant afterwards.
    #[test]
    fn participant_stays_owned_after_writer_accessor_releases_last_handle() {
        let domain_id = crate::test_utils::unique_domain_id();
        let factory = DomainParticipantFactory::get_instance();
        let participant = factory
            .create_participant(
                domain_id,
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let topic = participant
            .create_topic::<TestData>(
                "ParticipantOwnershipTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let publisher = participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();
        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        // The handle the write path uses. Taking it before dropping the user's handle is what
        // makes the accessor's value the last strong reference a moment later.
        let internal = writer.publisher_arc().unwrap().participant_arc().unwrap();

        drop(participant);
        assert!(
            factory.lookup_participant(domain_id).unwrap().is_some(),
            "participant must stay alive while the write path still holds it"
        );

        drop(internal);
        assert!(
            factory.lookup_participant(domain_id).unwrap().is_some(),
            "participant was destroyed when the write path released the last user-side handle"
        );

        drop(writer);
        drop(publisher);
        drop(topic);
        let participant = factory.lookup_participant(domain_id).unwrap().unwrap();
        participant.delete_contained_entities().unwrap();
        factory.delete_participant(participant).unwrap();
    }

    #[test]
    fn writer_without_an_owner_is_freed() {
        let domain_id = crate::test_utils::unique_domain_id();
        let factory = DomainParticipantFactory::get_instance();
        let participant = factory
            .create_participant(
                domain_id,
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<TestData>(
                "UnownedWriterTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let publisher = participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();

        let topic_arc = participant.find_internal_topic(&topic).unwrap();
        let publisher_arc = publisher.self_ref.clone().unwrap();
        let type_support = participant.find_typesupport("TestData").unwrap();
        let guid = participant
            .get_dcps_bridge()
            .unwrap()
            .as_ref()
            .unwrap()
            .next_entity_guid(EntityKind::USER_DEFINED_WRITER_WITH_KEY);

        // Built without registering it in the publisher, so no parent owns it.
        let writer_arc = DataWriter::<TestData>::new(
            false,
            guid,
            type_support,
            &topic_arc,
            DataWriterQos::default(),
            None,
            StatusMask::default(),
            &publisher_arc,
            None,
        )
        .unwrap();
        let writer_weak = Arc::downgrade(&writer_arc);
        drop(writer_arc);

        assert!(writer_weak.upgrade().is_none(), "Writer that no parent owns was not freed");

        drop(publisher_arc);
        drop(topic_arc);
        drop(publisher);
        drop(topic);
        participant.delete_contained_entities().unwrap();
        factory.delete_participant(participant).unwrap();
    }

    #[test]
    fn writer_stays_reachable_while_delete_drains_in_flight_calls() {
        let factory = DomainParticipantFactory::get_instance();
        let participant = factory
            .create_participant(
                crate::test_utils::unique_domain_id(),
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<TestData>(
                "DrainingWriterTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let publisher = participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();
        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        // Stands in for an API call admitted before the delete starts.
        let lifecycle = writer.lifecycle.clone();
        let in_flight_call = lifecycle.begin_operation().unwrap();

        let deleting_writer = writer.clone();
        let deleting_publisher = publisher.clone();
        let delete_thread =
            std::thread::spawn(move || deleting_publisher.delete_datawriter(deleting_writer));

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !lifecycle.is_deleted() {
            assert!(std::time::Instant::now() < deadline, "delete never reached the drain");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }

        let upgraded_writer = writer.self_ref.lock().unwrap().as_ref().and_then(Weak::upgrade);
        assert!(upgraded_writer.is_some(), "Writer freed before the drain finished");
        drop(upgraded_writer);

        drop(in_flight_call);
        delete_thread.join().unwrap().unwrap();

        drop(writer);
        drop(topic);
        participant.delete_contained_entities().unwrap();
        factory.delete_participant(participant).unwrap();
    }

    #[test]
    fn test_writer_drop_without_delete() {
        println!("=== Test: Writer drop without delete_writer ===");

        // Standard DDS creation process
        let domain_participant_factory = DomainParticipantFactory::get_instance();
        let domain_participant = domain_participant_factory
            .create_participant(0, DomainParticipantQos::default(), None, StatusMask::default())
            .unwrap();

        let topic = domain_participant
            .create_topic::<TestData>(
                "TestTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let publisher = domain_participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();

        let initial_writers_count = {
            let writers = publisher.get_data_writers().unwrap();
            writers.len()
        };
        println!("Initial writers count: {}", initial_writers_count);

        // Create DataWriter and verify HashMap registration
        {
            let _test_data = TestData { id: 1 };
            let writer = publisher
                .create_datawriter::<TestData>(
                    &topic,
                    DataWriterQos::default(),
                    None,
                    StatusMask::default(),
                )
                .unwrap();

            let topic_name = writer.get_topic().unwrap().get_name().to_string();
            let _writer_handle = writer.get_instance_handle().unwrap();

            // Verify registered in HashMap
            let registered_in_name_map = publisher.lookup_datawriter::<TestData>(&topic_name);

            assert!(registered_in_name_map.is_ok(), "Writer should be registered in HashMap");

            // Here, writer goes out of scope and is dropped - without calling delete_writer
            println!("Writer going out of scope without delete_writer...");
        }

        let writers;
        let final_writers_count = {
            writers = publisher.get_data_writers().unwrap();
            writers.len()
        };
        println!("Final writers count: {}", final_writers_count);

        assert_eq!(
            final_writers_count,
            initial_writers_count + 1,
            "Writer should stay in the publisher after its handle is dropped"
        );

        domain_participant.delete_contained_entities().unwrap();
        domain_participant_factory.delete_participant(domain_participant).unwrap();
    }

    #[test]
    fn test_writer_proper_delete() {
        println!("=== Test: Proper delete_writer usage ===");

        // Standard DDS creation process
        let domain_participant_factory = DomainParticipantFactory::get_instance();
        let domain_participant = domain_participant_factory
            .create_participant(0, DomainParticipantQos::default(), None, StatusMask::default())
            .unwrap();

        let topic = domain_participant
            .create_topic::<TestData>(
                "TestTopic2",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let publisher = domain_participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();

        let initial_writers_count = {
            let writers = publisher.get_data_writers().unwrap();
            writers.len()
        };

        // Create DataWriter and properly call delete_writer
        {
            let _test_data = TestData { id: 2 };
            let writer = publisher
                .create_datawriter::<TestData>(
                    &topic,
                    DataWriterQos::default(),
                    None,
                    StatusMask::default(),
                )
                .unwrap();

            let topic_name = writer.get_topic().unwrap().get_name().to_string();

            // Verify registered in HashMap
            let registered_in_name_map =
                publisher.lookup_datawriter::<TestData>(&topic_name).is_ok();
            assert!(registered_in_name_map, "Writer doesn't registered before delete");

            // Properly call delete_writer - removed from HashMap here
            let delete_result = publisher.delete_datawriter(writer);
            println!("Delete result: {:?}", delete_result);
            assert!(delete_result.is_ok(), "delete_writer should succeed");

            // Verify removed from HashMap
            let registered_after_delete =
                publisher.lookup_datawriter::<TestData>(&topic_name).is_ok();
            println!("Writer still registered after delete: {}", registered_after_delete);
            assert!(!registered_after_delete, "Writer should be removed from HashMap after delete");

            println!("Writer going out of scope after delete...");
        }

        let final_writers_count = {
            let writers = publisher.get_data_writers().unwrap();
            writers.len()
        };
        println!("Final writers count: {}", final_writers_count);

        assert_eq!(
            final_writers_count, initial_writers_count,
            "A deleted writer should not stay in the publisher"
        );

        domain_participant.delete_contained_entities().unwrap();
        domain_participant_factory.delete_participant(domain_participant).unwrap();
    }

    #[test]
    fn test_delete_writer() {
        let domain_participant_factory = DomainParticipantFactory::get_instance();
        let domain_participant = domain_participant_factory
            .create_participant(0, DomainParticipantQos::default(), None, StatusMask::default())
            .unwrap();

        let topic = domain_participant
            .create_topic::<TestData>(
                "TestTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let publisher = domain_participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();
        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        {
            let rtps_writer = writer.get_rtps_writer();
            assert!(rtps_writer.is_ok());
        }
        {
            let mut dcps_bridge = domain_participant.get_dcps_bridge().unwrap();
            let dcps_bridge = dcps_bridge.as_mut().unwrap();
            dcps_bridge
                .delete_rtps_writer(
                    "TestTopic".to_string(),
                    writer.get_instance_handle().unwrap().to_guid().entity_id(),
                )
                .unwrap();
        }
        let rtps_writer = writer.get_rtps_writer();
        assert!(rtps_writer.is_err());

        drop(writer);
        domain_participant.delete_contained_entities().unwrap();
        domain_participant_factory.delete_participant(domain_participant).unwrap();
    }

    // Listener for DeadlineQos testing
    struct DeadlineTestListener {
        miss_count: Arc<AtomicUsize>,
    }

    impl DataWriterListener for DeadlineTestListener {
        type Foo = TestData;

        fn on_offered_deadline_missed(
            &self,
            _writer: &DataWriter<Self::Foo>,
            _status: &OfferedDeadlineMissedStatus,
        ) {
            self.miss_count.fetch_add(1, Ordering::SeqCst);
            println!("Deadline missed detected!");
        }
    }

    #[test]
    fn test_deadline_qos_with_writer() {
        let domain_participant_factory = DomainParticipantFactory::get_instance();
        let domain_participant = domain_participant_factory
            .create_participant(0, DomainParticipantQos::default(), None, StatusMask::default())
            .unwrap();

        let topic = domain_participant
            .create_topic::<TestData>(
                "DeadlineTestTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let publisher = domain_participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();

        // QoS settings with 500ms deadline (large margin for CI)
        let mut writer_qos = DataWriterQos::default();
        writer_qos.deadline.period = Duration::from_millis(500);

        let deadline_miss_count = Arc::new(AtomicUsize::new(0));
        let listener =
            Arc::new(DeadlineTestListener { miss_count: Arc::clone(&deadline_miss_count) });

        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                writer_qos,
                Some(listener),
                StatusMask::OFFERED_DEADLINE_MISSED,
            )
            .unwrap();

        // Test data
        let data = TestData { id: 1 };

        // First write - refresh deadline
        writer.write(&data, InstanceHandle::NIL).unwrap();
        println!("First write completed");

        // Write again before deadline - miss should not occur
        thread::sleep(std::time::Duration::from_millis(200));
        writer.write(&data, InstanceHandle::NIL).unwrap();
        println!("Second write completed (within deadline)");

        // Verify after short wait
        thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(
            deadline_miss_count.load(Ordering::SeqCst),
            0,
            "No deadline miss should occur when writing within deadline"
        );

        // Wait to exceed deadline - miss should occur
        println!("Waiting for deadline to expire...");
        thread::sleep(std::time::Duration::from_millis(600));

        // Verify deadline miss
        let miss_count = deadline_miss_count.load(Ordering::SeqCst);
        println!("Deadline miss count: {}", miss_count);
        assert!(
            miss_count >= 1,
            "At least one deadline miss should be detected, got {}",
            miss_count
        );

        domain_participant.delete_contained_entities().unwrap();
        domain_participant_factory.delete_participant(domain_participant).unwrap();
    }

    #[test]
    fn test_deadline_qos_infinite() {
        // Verify that no errors occur when deadline is infinite
        let domain_participant_factory = DomainParticipantFactory::get_instance();
        let domain_participant = domain_participant_factory
            .create_participant(0, DomainParticipantQos::default(), None, StatusMask::default())
            .unwrap();

        let topic = domain_participant
            .create_topic::<TestData>(
                "InfiniteDeadlineTestTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let publisher = domain_participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();

        // QoS with infinite deadline (default value)
        let writer_qos = DataWriterQos::default();
        assert!(writer_qos.deadline.period.is_infinite());

        let writer = publisher
            .create_datawriter::<TestData>(&topic, writer_qos, None, StatusMask::default())
            .unwrap();

        let data = TestData { id: 1 };

        // Write, register, dispose, unregister should all work without errors
        let handle = writer.register_instance(&data).unwrap();
        assert!(!handle.is_nil());

        writer.write(&data, InstanceHandle::NIL).unwrap();
        writer.write(&data, handle).unwrap();

        writer.dispose(&data, handle).unwrap();

        // Register again and unregister
        let handle2 = writer.register_instance(&data).unwrap();
        writer.write(&data, handle2).unwrap();
        writer.unregister_instance(&data, handle2).unwrap();

        println!("All operations completed without error with infinite deadline");

        domain_participant.delete_contained_entities().unwrap();
        domain_participant_factory.delete_participant(domain_participant).unwrap();
    }

    #[test]
    fn test_deadline_qos_with_register_dispose() {
        let domain_participant_factory = DomainParticipantFactory::get_instance();
        let domain_participant = domain_participant_factory
            .create_participant(0, DomainParticipantQos::default(), None, StatusMask::default())
            .unwrap();

        let topic = domain_participant
            .create_topic::<TestData>(
                "RegisterDisposeDeadlineTestTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let publisher = domain_participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();

        let mut writer_qos = DataWriterQos::default();
        writer_qos.deadline.period = Duration::from_millis(150);

        let deadline_miss_count = Arc::new(AtomicUsize::new(0));
        let listener =
            Arc::new(DeadlineTestListener { miss_count: Arc::clone(&deadline_miss_count) });

        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                writer_qos,
                Some(listener),
                StatusMask::OFFERED_DEADLINE_MISSED,
            )
            .unwrap();

        let data = TestData { id: 42 };

        // Start tracking instance with register_instance
        let handle = writer.register_instance(&data).unwrap();
        println!("Instance registered with handle: {}", handle);

        // Wait for deadline - miss should occur
        thread::sleep(std::time::Duration::from_millis(200));
        assert!(
            deadline_miss_count.load(Ordering::SeqCst) >= 1,
            "Deadline miss should occur after registration"
        );

        // Cancel tracking with dispose
        writer.dispose(&data, handle).unwrap();
        println!("Instance disposed");

        // After dispose, deadline miss should no longer occur
        let count_before_dispose = deadline_miss_count.load(Ordering::SeqCst);
        thread::sleep(std::time::Duration::from_millis(200));
        let count_after_dispose = deadline_miss_count.load(Ordering::SeqCst);

        println!(
            "Count before dispose: {}, after dispose: {}",
            count_before_dispose, count_after_dispose
        );

        // After dispose, count should not increase or increase very slightly
        // (may increase about once due to timing issues)
        assert!(
            count_after_dispose - count_before_dispose <= 1,
            "Deadline miss should not occur after dispose"
        );

        domain_participant.delete_contained_entities().unwrap();
        domain_participant_factory.delete_participant(domain_participant).unwrap();
    }

    #[test]
    fn test_deadline_qos_multiple_instances() {
        let domain_participant_factory = DomainParticipantFactory::get_instance();
        let domain_participant = domain_participant_factory
            .create_participant(0, DomainParticipantQos::default(), None, StatusMask::default())
            .unwrap();

        let topic = domain_participant
            .create_topic::<TestData>(
                "MultiInstanceDeadlineTestTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let publisher = domain_participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();

        let mut writer_qos = DataWriterQos::default();
        writer_qos.deadline.period = Duration::from_millis(150);

        let deadline_miss_count = Arc::new(AtomicUsize::new(0));
        let listener =
            Arc::new(DeadlineTestListener { miss_count: Arc::clone(&deadline_miss_count) });

        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                writer_qos,
                Some(listener),
                StatusMask::OFFERED_DEADLINE_MISSED,
            )
            .unwrap();

        // Register multiple instances
        let data1 = TestData { id: 1 };
        let data2 = TestData { id: 2 };
        let data3 = TestData { id: 3 };

        writer.write(&data1, InstanceHandle::NIL).unwrap();
        writer.write(&data2, InstanceHandle::NIL).unwrap();
        writer.write(&data3, InstanceHandle::NIL).unwrap();

        println!("Three instances written");

        // Wait for all instances' deadlines to expire
        thread::sleep(std::time::Duration::from_millis(200));

        // Deadline miss should occur for all 3 instances
        let miss_count = deadline_miss_count.load(Ordering::SeqCst);
        println!("Deadline miss count for 3 instances: {}", miss_count);
        assert!(
            miss_count >= 3,
            "At least 3 deadline misses expected (one per instance), got {}",
            miss_count
        );

        domain_participant.delete_contained_entities().unwrap();
        domain_participant_factory.delete_participant(domain_participant).unwrap();
    }

    #[test]
    fn test_deadline_qos_retrack_on_write() {
        let domain_participant_factory = DomainParticipantFactory::get_instance();
        let domain_participant = domain_participant_factory
            .create_participant(0, DomainParticipantQos::default(), None, StatusMask::default())
            .unwrap();

        let topic = domain_participant
            .create_topic::<TestData>(
                "RetrackDeadlineTestTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let publisher = domain_participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();

        let mut writer_qos = DataWriterQos::default();
        writer_qos.deadline.period = Duration::from_millis(120);

        let deadline_miss_count = Arc::new(AtomicUsize::new(0));
        let listener =
            Arc::new(DeadlineTestListener { miss_count: Arc::clone(&deadline_miss_count) });

        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                writer_qos,
                Some(listener),
                StatusMask::OFFERED_DEADLINE_MISSED,
            )
            .unwrap();

        let data = TestData { id: 100 };

        // Refresh deadline by writing repeatedly
        for i in 0..5 {
            writer.write(&data, InstanceHandle::NIL).unwrap();
            println!("Write iteration {}", i);
            thread::sleep(std::time::Duration::from_millis(80));
        }

        // Wrote 5 times at 80ms intervals, so deadline (120ms) is not exceeded
        assert_eq!(
            deadline_miss_count.load(Ordering::SeqCst),
            0,
            "No deadline miss should occur when writing regularly within deadline"
        );

        // Now wait to exceed the deadline
        thread::sleep(std::time::Duration::from_millis(150));

        // Deadline miss occurs
        assert!(
            deadline_miss_count.load(Ordering::SeqCst) >= 1,
            "Deadline miss should occur after stopping writes"
        );

        domain_participant.delete_contained_entities().unwrap();
        domain_participant_factory.delete_participant(domain_participant).unwrap();
    }

    #[test]
    fn test_deadline_qos_shutdown_on_delete() {
        let domain_participant_factory = DomainParticipantFactory::get_instance();
        let domain_participant = domain_participant_factory
            .create_participant(0, DomainParticipantQos::default(), None, StatusMask::default())
            .unwrap();

        let topic = domain_participant
            .create_topic::<TestData>(
                "ShutdownTestTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let publisher = domain_participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();

        let mut writer_qos = DataWriterQos::default();
        writer_qos.deadline.period = Duration::from_millis(100);

        let deadline_miss_count = Arc::new(AtomicUsize::new(0));
        let listener =
            Arc::new(DeadlineTestListener { miss_count: Arc::clone(&deadline_miss_count) });

        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                writer_qos,
                Some(listener),
                StatusMask::OFFERED_DEADLINE_MISSED,
            )
            .unwrap();

        let data = TestData { id: 99 };

        // Register instance
        writer.register_instance(&data).unwrap();
        println!("Instance registered");

        // Wait briefly then call delete (trigger shutdown)
        thread::sleep(std::time::Duration::from_millis(50));
        publisher.delete_datawriter(writer).unwrap();
        println!("Writer deleted (shutdown called)");

        let count_before_delete = deadline_miss_count.load(Ordering::SeqCst);

        // Wait to exceed deadline after delete
        thread::sleep(std::time::Duration::from_millis(200));

        let count_after_delete = deadline_miss_count.load(Ordering::SeqCst);

        println!(
            "Count before delete: {}, after delete: {}",
            count_before_delete, count_after_delete
        );

        // After delete, deadline miss should not occur
        assert_eq!(
            count_before_delete, count_after_delete,
            "Deadline miss should not occur after delete (shutdown)"
        );

        domain_participant.delete_contained_entities().unwrap();
        domain_participant_factory.delete_participant(domain_participant).unwrap();
    }

    // ========================================================================
    // Listener mask tests - verify that individual StatusKind mask correctly
    // gates listener callback invocation.
    //
    // These tests call update_status() directly with a specific StatusKind mask
    // to verify that the corresponding listener callback is invoked.
    // Before the fix, handle_offered_incompatible_qos_status and
    // handle_publication_matched_status checked StatusKind::SAMPLE_LOST
    // instead of their correct StatusKind, so callbacks never fired
    // with individual masks.
    // ========================================================================

    use std::sync::atomic::{AtomicBool, Ordering};

    struct MaskTestListener {
        offered_deadline_missed_called: AtomicBool,
        offered_incompatible_qos_called: AtomicBool,
        liveliness_lost_called: AtomicBool,
        publication_matched_called: AtomicBool,
    }

    impl MaskTestListener {
        fn new() -> Self {
            Self {
                offered_deadline_missed_called: AtomicBool::new(false),
                offered_incompatible_qos_called: AtomicBool::new(false),
                liveliness_lost_called: AtomicBool::new(false),
                publication_matched_called: AtomicBool::new(false),
            }
        }
    }

    impl DataWriterListener for MaskTestListener {
        type Foo = TestData;

        fn on_offered_deadline_missed(
            &self,
            _writer: &DataWriter<TestData>,
            _status: &OfferedDeadlineMissedStatus,
        ) {
            self.offered_deadline_missed_called.store(true, Ordering::SeqCst);
        }

        fn on_offered_incompatible_qos(
            &self,
            _writer: &DataWriter<TestData>,
            _status: &OfferedIncompatibleQosStatus,
        ) {
            self.offered_incompatible_qos_called.store(true, Ordering::SeqCst);
        }

        fn on_liveliness_lost(
            &self,
            _writer: &DataWriter<TestData>,
            _status: &LivelinessLostStatus,
        ) {
            self.liveliness_lost_called.store(true, Ordering::SeqCst);
        }

        fn on_publication_matched(
            &self,
            _writer: &DataWriter<TestData>,
            _status: &PublicationMatchedStatus,
        ) {
            self.publication_matched_called.store(true, Ordering::SeqCst);
        }
    }

    fn setup_mask_test() -> (
        crate::domain::domain_participant::DomainParticipant,
        crate::publication::publisher::Publisher,
        crate::topic::topic::Topic,
    ) {
        let factory = DomainParticipantFactory::get_instance();
        let participant = factory
            .create_participant(0, DomainParticipantQos::default(), None, StatusMask::default())
            .unwrap();
        let topic = participant
            .create_topic::<TestData>(
                "MaskTestTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let publisher = participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();
        (participant, publisher, topic)
    }

    #[test]
    fn test_mask_offered_incompatible_qos() {
        let (participant, publisher, topic) = setup_mask_test();

        let listener = Arc::new(MaskTestListener::new());
        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                Some(listener.clone() as Arc<dyn DataWriterListener<Foo = TestData>>),
                StatusKind::OFFERED_INCOMPATIBLE_QOS,
            )
            .unwrap();

        let status = Arc::new(OfferedIncompatibleQosStatus::default());
        writer.update_status(StatusKind::OFFERED_INCOMPATIBLE_QOS, Some(status)).unwrap();

        assert!(
            listener
                .offered_incompatible_qos_called
                .load(Ordering::SeqCst),
            "on_offered_incompatible_qos should be called when mask contains OFFERED_INCOMPATIBLE_QOS"
        );

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    #[test]
    fn test_mask_publication_matched() {
        let (participant, publisher, topic) = setup_mask_test();

        let listener = Arc::new(MaskTestListener::new());
        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                Some(listener.clone() as Arc<dyn DataWriterListener<Foo = TestData>>),
                StatusKind::PUBLICATION_MATCHED,
            )
            .unwrap();

        let status = Arc::new(PublicationMatchedStatus {
            total_count: 0,
            total_count_change: 1,
            current_count: 0,
            current_count_change: 1,
            last_subscription_handle: InstanceHandle::default(),
        });
        writer.update_status(StatusKind::PUBLICATION_MATCHED, Some(status)).unwrap();

        assert!(
            listener.publication_matched_called.load(Ordering::SeqCst),
            "on_publication_matched should be called when mask contains PUBLICATION_MATCHED"
        );

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    #[test]
    fn test_get_publication_matched_status_resets_change_counts() {
        let (participant, publisher, topic) = setup_mask_test();
        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let delta = |d: i32| {
            Arc::new(PublicationMatchedStatus {
                total_count: 0,
                total_count_change: 0,
                current_count: 0,
                current_count_change: d,
                last_subscription_handle: InstanceHandle::default(),
            })
        };

        writer.update_status(StatusKind::PUBLICATION_MATCHED, Some(delta(1))).unwrap();
        let s = writer.get_publication_matched_status().unwrap();
        assert_eq!((s.current_count, s.current_count_change), (1, 1));
        assert_eq!((s.total_count, s.total_count_change), (1, 1));

        let s = writer.get_publication_matched_status().unwrap();
        assert_eq!((s.current_count, s.current_count_change), (1, 0));
        assert_eq!((s.total_count, s.total_count_change), (1, 0));

        writer.update_status(StatusKind::PUBLICATION_MATCHED, Some(delta(-1))).unwrap();
        let s = writer.get_publication_matched_status().unwrap();
        assert_eq!((s.current_count, s.current_count_change), (0, -1));
        assert_eq!((s.total_count, s.total_count_change), (1, 0));

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    #[test]
    fn test_listener_consumed_status_leaves_condition_untriggered() {
        let (participant, publisher, topic) = setup_mask_test();
        let listener = Arc::new(MaskTestListener::new());
        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                Some(listener.clone() as Arc<dyn DataWriterListener<Foo = TestData>>),
                StatusKind::PUBLICATION_MATCHED,
            )
            .unwrap();
        let condition = writer.get_statuscondition().unwrap();
        condition.set_enabled_statuses(StatusKind::PUBLICATION_MATCHED).unwrap();
        let wait_set = crate::dcps::infrastructure::wait_set::WaitSet::new();
        wait_set.attach_condition(condition).unwrap();

        let status = Arc::new(PublicationMatchedStatus {
            total_count: 0,
            total_count_change: 0,
            current_count: 0,
            current_count_change: 1,
            last_subscription_handle: InstanceHandle::default(),
        });
        writer.update_status(StatusKind::PUBLICATION_MATCHED, Some(status)).unwrap();

        assert!(listener.publication_matched_called.load(Ordering::SeqCst));
        assert_eq!(
            wait_set.wait(crate::core::time::Duration::from_millis(300)).unwrap_err(),
            DdsError::Timeout,
        );

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    /// Records what the writer reports from inside the listener, then keeps it busy.
    struct InspectingListener {
        seen: std::sync::Mutex<Option<(bool, i32)>>,
    }

    impl DataWriterListener for InspectingListener {
        type Foo = TestData;

        fn on_publication_matched(
            &self,
            writer: &DataWriter<TestData>,
            _status: &PublicationMatchedStatus,
        ) {
            let flag =
                writer.get_status_changes().unwrap().contains(StatusKind::PUBLICATION_MATCHED);
            let change = writer.get_publication_matched_status().unwrap().current_count_change();
            *self.seen.lock().unwrap() = Some((flag, change));
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
    }

    /// (flag after, current_count_change after, flag/change seen inside the listener,
    /// waiter blocked before the event woke, waiter started after the event woke)
    type StatusRow = (bool, i32, Option<(bool, i32)>, Option<bool>, bool);

    /// Delivers one PUBLICATION_MATCHED event, optionally after an earlier event that no
    /// listener consumed, and with or without a listener installed for the second one.
    fn publication_matched_row(flag_before: bool, with_listener: bool) -> StatusRow {
        use crate::core::time::Duration;
        let (participant, publisher, topic) = setup_mask_test();
        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let condition = writer.get_statuscondition().unwrap();
        condition.set_enabled_statuses(StatusKind::PUBLICATION_MATCHED).unwrap();
        let wait_set = Arc::new(crate::dcps::infrastructure::wait_set::WaitSet::new());
        wait_set.attach_condition(condition).unwrap();
        let event = || {
            Arc::new(PublicationMatchedStatus {
                total_count: 0,
                total_count_change: 0,
                current_count: 0,
                current_count_change: 1,
                last_subscription_handle: InstanceHandle::default(),
            })
        };

        if flag_before {
            writer.update_status(StatusKind::PUBLICATION_MATCHED, Some(event())).unwrap();
        }
        let listener = Arc::new(InspectingListener { seen: std::sync::Mutex::new(None) });
        if with_listener {
            writer
                .set_listener(
                    Some(listener.clone() as Arc<dyn DataWriterListener<Foo = TestData>>),
                    StatusKind::PUBLICATION_MATCHED,
                )
                .unwrap();
        }
        // A waiter can only block while the flag is FALSE.
        let early_waiter = (!flag_before).then(|| {
            let wait_set = wait_set.clone();
            std::thread::spawn(move || wait_set.wait(Duration::from_millis(1000)).is_ok())
        });
        std::thread::sleep(std::time::Duration::from_millis(100));

        writer.update_status(StatusKind::PUBLICATION_MATCHED, Some(event())).unwrap();

        let early_woke = early_waiter.map(|waiter| waiter.join().unwrap());
        let flag_after =
            writer.get_status_changes().unwrap().contains(StatusKind::PUBLICATION_MATCHED);
        let late_woke = wait_set.wait(Duration::from_millis(200)).is_ok();
        let change_after = writer.get_publication_matched_status().unwrap().current_count_change();
        let seen = *listener.seen.lock().unwrap();

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
        (flag_after, change_after, seen, early_woke, late_woke)
    }

    #[test]
    fn test_publication_matched_flag_for_each_starting_state() {
        // No listener: the flag rises and the change accumulates.
        assert_eq!(publication_matched_row(false, false), (true, 1, None, Some(true), true));
        assert_eq!(publication_matched_row(true, false), (true, 2, None, None, true));
        // DDS 1.4 2.2.4.2.1: the listener sees the status already reset, and the flag ends
        // FALSE even when an earlier unconsumed event had raised it.
        assert_eq!(
            publication_matched_row(false, true),
            (false, 0, Some((false, 0)), Some(false), false)
        );
        assert_eq!(publication_matched_row(true, true), (false, 0, Some((false, 0)), None, false));
    }

    #[test]
    fn test_mask_liveliness_lost() {
        let (participant, publisher, topic) = setup_mask_test();

        let listener = Arc::new(MaskTestListener::new());
        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                Some(listener.clone() as Arc<dyn DataWriterListener<Foo = TestData>>),
                StatusKind::LIVELINESS_LOST,
            )
            .unwrap();

        writer.update_status(StatusKind::LIVELINESS_LOST, None).unwrap();

        assert!(
            listener.liveliness_lost_called.load(Ordering::SeqCst),
            "on_liveliness_lost should be called when mask contains LIVELINESS_LOST"
        );

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    #[test]
    fn test_mask_offered_deadline_missed() {
        let (participant, publisher, topic) = setup_mask_test();

        let listener = Arc::new(MaskTestListener::new());
        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                Some(listener.clone() as Arc<dyn DataWriterListener<Foo = TestData>>),
                StatusKind::OFFERED_DEADLINE_MISSED,
            )
            .unwrap();

        let status = Arc::new(OfferedDeadlineMissedStatus::default());
        writer.update_status(StatusKind::OFFERED_DEADLINE_MISSED, Some(status)).unwrap();

        assert!(
            listener
                .offered_deadline_missed_called
                .load(Ordering::SeqCst),
            "on_offered_deadline_missed should be called when mask contains OFFERED_DEADLINE_MISSED"
        );

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    // Builds a writer with KeepLast(depth) and returns it plus a way to read the pool size.
    fn create_pool_test_writer(topic_name: &str, depth: i32) -> DataWriter<TestData> {
        let factory = DomainParticipantFactory::get_instance();
        let participant = factory
            .create_participant(0, DomainParticipantQos::default(), None, StatusMask::default())
            .unwrap();
        let topic = participant
            .create_topic::<TestData>(
                topic_name,
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let publisher = participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();

        let mut writer_qos = DataWriterQos::default();
        writer_qos.history.kind = HistoryQosPolicyKind::KeepLast(depth);
        publisher
            .create_datawriter::<TestData>(&topic, writer_qos, None, StatusMask::default())
            .unwrap()
    }

    // Repeated serialized writes must reuse the pool so the free list stays at the
    // working-set size. A non-pooled path never acquires, leaving the pre-filled pool
    // pinned at `depth`; the balanced path drains it well below `depth`.
    #[test]
    fn write_serialized_keeps_pool_at_working_set() {
        let depth = 4;
        let writer = create_pool_test_writer("PoolSerializedTopic", depth);

        // 4-byte encapsulation header + body; content is not parsed for alive writes
        let serialized = vec![0u8, 1, 0, 0, 42, 0, 0, 0];
        for _ in 0..50 {
            writer.write_serialized(&serialized, None).unwrap();
        }

        let cache = writer.get_datawriter_cache().unwrap();
        let pool_len = cache.lock().unwrap().pool_len();
        assert!(
            pool_len < depth as usize,
            "serialized path should keep pool at working-set size, got {pool_len} (depth {depth})"
        );
    }

    // Typed writes already go through the pooled path; included as the balanced-path
    // counterpart to the serialized regression above.
    #[test]
    fn write_keeps_pool_at_working_set() {
        let depth = 4;
        let writer = create_pool_test_writer("PoolTypedTopic", depth);

        let data = TestData { id: 7 };
        for _ in 0..50 {
            writer.write(&data, InstanceHandle::NIL).unwrap();
        }

        let cache = writer.get_datawriter_cache().unwrap();
        let pool_len = cache.lock().unwrap().pool_len();
        assert!(
            pool_len < depth as usize,
            "typed path should keep pool at working-set size, got {pool_len} (depth {depth})"
        );
    }

    // Inline QoS set on the change the writer stored under its own sequence number.
    fn get_presentation_info_of_change(
        writer: &DataWriter<TestData>,
        writer_seq_num: i64,
    ) -> PresentationInfo {
        let rtps_writer = writer.get_rtps_writer().unwrap();
        let writer_cache = rtps_writer.writer_cache();
        let change =
            writer_cache.lock().unwrap().get_change(SequenceNumber::from_i64(writer_seq_num));
        change.unwrap().presentation_info().clone()
    }

    #[test]
    fn writes_under_group_scope_carry_group_seq_num_shared_across_the_publisher() {
        use crate::infrastructure::qos_policy::PresentationQosAccessScopeKind;

        let participant = DomainParticipantFactory::get_instance()
            .create_participant(
                crate::test_utils::unique_domain_id(),
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<TestData>(
                "GroupSeqNumTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let mut publisher_qos = PublisherQos::default();
        publisher_qos.presentation.access_scope = PresentationQosAccessScopeKind::Group;
        let publisher =
            participant.create_publisher(publisher_qos, None, StatusMask::default()).unwrap();
        let mut writer_qos = DataWriterQos::default();
        writer_qos.history.kind = HistoryQosPolicyKind::KeepAll;
        let first_writer = publisher
            .create_datawriter::<TestData>(&topic, writer_qos.clone(), None, StatusMask::default())
            .unwrap();
        let second_writer = publisher
            .create_datawriter::<TestData>(&topic, writer_qos, None, StatusMask::default())
            .unwrap();

        first_writer.write(&TestData { id: 1 }, InstanceHandle::NIL).unwrap();
        second_writer.write(&TestData { id: 2 }, InstanceHandle::NIL).unwrap();
        first_writer.write(&TestData { id: 3 }, InstanceHandle::NIL).unwrap();

        let expected = |group_seq_num: i64| PresentationInfo {
            coherent_set: None,
            group_seq_num: Some(SequenceNumber::from_i64(group_seq_num)),
            group_coherent_set: None,
            writer_group_info: None,
        };
        assert_eq!(get_presentation_info_of_change(&first_writer, 1), expected(1));
        assert_eq!(get_presentation_info_of_change(&second_writer, 1), expected(2));
        assert_eq!(get_presentation_info_of_change(&first_writer, 2), expected(3));

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    #[test]
    fn writes_inside_a_group_coherent_set_carry_writer_and_group_set_ids() {
        use crate::infrastructure::qos_policy::PresentationQosAccessScopeKind;

        let participant = DomainParticipantFactory::get_instance()
            .create_participant(
                crate::test_utils::unique_domain_id(),
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<TestData>(
                "GroupCoherentSetTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let mut publisher_qos = PublisherQos::default();
        publisher_qos.presentation.access_scope = PresentationQosAccessScopeKind::Group;
        publisher_qos.presentation.coherent_access = true;
        let publisher =
            participant.create_publisher(publisher_qos, None, StatusMask::default()).unwrap();
        let mut writer_qos = DataWriterQos::default();
        writer_qos.history.kind = HistoryQosPolicyKind::KeepAll;
        let first_writer = publisher
            .create_datawriter::<TestData>(&topic, writer_qos.clone(), None, StatusMask::default())
            .unwrap();
        let second_writer = publisher
            .create_datawriter::<TestData>(&topic, writer_qos, None, StatusMask::default())
            .unwrap();

        // GSN 1 is consumed outside the set, so the set opens at GSN 2.
        first_writer.write(&TestData { id: 1 }, InstanceHandle::NIL).unwrap();
        publisher.begin_coherent_changes().unwrap();
        second_writer.write(&TestData { id: 2 }, InstanceHandle::NIL).unwrap();
        first_writer.write(&TestData { id: 3 }, InstanceHandle::NIL).unwrap();
        first_writer.write(&TestData { id: 4 }, InstanceHandle::NIL).unwrap();
        publisher.end_coherent_changes().unwrap();

        assert_eq!(
            get_presentation_info_of_change(&first_writer, 1),
            PresentationInfo {
                coherent_set: None,
                group_seq_num: Some(SequenceNumber::from_i64(1)),
                group_coherent_set: None,
                writer_group_info: None,
            }
        );
        let group_set_start = Some(SequenceNumber::from_i64(2));
        assert_eq!(
            get_presentation_info_of_change(&second_writer, 1),
            PresentationInfo {
                coherent_set: Some(SequenceNumber::from_i64(1)),
                group_seq_num: Some(SequenceNumber::from_i64(2)),
                group_coherent_set: group_set_start,
                writer_group_info: None,
            }
        );
        assert_eq!(
            get_presentation_info_of_change(&first_writer, 2),
            PresentationInfo {
                coherent_set: Some(SequenceNumber::from_i64(2)),
                group_seq_num: Some(SequenceNumber::from_i64(3)),
                group_coherent_set: group_set_start,
                writer_group_info: None,
            }
        );
        assert_eq!(
            get_presentation_info_of_change(&first_writer, 3),
            PresentationInfo {
                coherent_set: Some(SequenceNumber::from_i64(2)),
                group_seq_num: Some(SequenceNumber::from_i64(4)),
                group_coherent_set: group_set_start,
                writer_group_info: None,
            }
        );

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    #[test]
    fn ending_a_group_coherent_set_sends_an_end_coherent_set_from_every_writer() {
        use crate::infrastructure::qos_policy::PresentationQosAccessScopeKind;
        use crate::rtps::common::guid::GroupDigest;

        let participant = DomainParticipantFactory::get_instance()
            .create_participant(
                crate::test_utils::unique_domain_id(),
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<TestData>(
                "GroupEcsTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let mut publisher_qos = PublisherQos::default();
        publisher_qos.presentation.access_scope = PresentationQosAccessScopeKind::Group;
        publisher_qos.presentation.coherent_access = true;
        let publisher =
            participant.create_publisher(publisher_qos, None, StatusMask::default()).unwrap();
        let mut writer_qos = DataWriterQos::default();
        writer_qos.history.kind = HistoryQosPolicyKind::KeepAll;
        let first_writer = publisher
            .create_datawriter::<TestData>(&topic, writer_qos.clone(), None, StatusMask::default())
            .unwrap();
        let second_writer = publisher
            .create_datawriter::<TestData>(&topic, writer_qos, None, StatusMask::default())
            .unwrap();

        // Members take GSN 1 and 2, so both markers carry GSN 3 and close the set opened at 1.
        publisher.begin_coherent_changes().unwrap();
        first_writer.write(&TestData { id: 1 }, InstanceHandle::NIL).unwrap();
        second_writer.write(&TestData { id: 2 }, InstanceHandle::NIL).unwrap();
        publisher.end_coherent_changes().unwrap();

        let writer_set = GroupDigest::from_entity_ids(&[
            first_writer.get_instance_handle().unwrap().to_guid().entity_id(),
            second_writer.get_instance_handle().unwrap().to_guid().entity_id(),
        ]);
        let expected_marker = PresentationInfo {
            coherent_set: Some(SequenceNumber::from_i64(1)),
            group_seq_num: Some(SequenceNumber::from_i64(3)),
            group_coherent_set: Some(SequenceNumber::from_i64(1)),
            writer_group_info: Some(writer_set),
        };
        assert_eq!(get_presentation_info_of_change(&first_writer, 2), expected_marker);
        assert_eq!(get_presentation_info_of_change(&second_writer, 2), expected_marker);

        // The marker is stored but excluded from the resource-limit sample count.
        let first_cache = first_writer.get_datawriter_cache().unwrap();
        let first_cache = first_cache.lock().unwrap();
        assert_eq!(first_cache.changes_len(), 2);
        assert_eq!(first_cache.sample_count().unwrap(), 1);
        drop(first_cache);

        // The next write continues after the marker's group sequence number.
        first_writer.write(&TestData { id: 3 }, InstanceHandle::NIL).unwrap();
        assert_eq!(
            get_presentation_info_of_change(&first_writer, 3).group_seq_num,
            Some(SequenceNumber::from_i64(4))
        );

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    #[test]
    fn a_writer_that_wrote_nothing_in_a_group_coherent_set_sends_a_marker_without_a_coherent_set() {
        use crate::infrastructure::qos_policy::PresentationQosAccessScopeKind;
        use crate::rtps::common::guid::GroupDigest;

        let participant = DomainParticipantFactory::get_instance()
            .create_participant(
                crate::test_utils::unique_domain_id(),
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<TestData>(
                "GroupEcsSilentWriterTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let mut publisher_qos = PublisherQos::default();
        publisher_qos.presentation.access_scope = PresentationQosAccessScopeKind::Group;
        publisher_qos.presentation.coherent_access = true;
        let publisher =
            participant.create_publisher(publisher_qos, None, StatusMask::default()).unwrap();
        let mut writer_qos = DataWriterQos::default();
        writer_qos.history.kind = HistoryQosPolicyKind::KeepAll;
        let writing_writer = publisher
            .create_datawriter::<TestData>(&topic, writer_qos.clone(), None, StatusMask::default())
            .unwrap();
        let silent_writer = publisher
            .create_datawriter::<TestData>(&topic, writer_qos, None, StatusMask::default())
            .unwrap();

        // Only one writer writes, so the single member takes GSN 1 and both markers carry GSN 2.
        publisher.begin_coherent_changes().unwrap();
        writing_writer.write(&TestData { id: 1 }, InstanceHandle::NIL).unwrap();
        publisher.end_coherent_changes().unwrap();

        let writer_set = GroupDigest::from_entity_ids(&[
            writing_writer.get_instance_handle().unwrap().to_guid().entity_id(),
            silent_writer.get_instance_handle().unwrap().to_guid().entity_id(),
        ]);

        assert_eq!(
            get_presentation_info_of_change(&writing_writer, 2),
            PresentationInfo {
                coherent_set: Some(SequenceNumber::from_i64(1)),
                group_seq_num: Some(SequenceNumber::from_i64(2)),
                group_coherent_set: Some(SequenceNumber::from_i64(1)),
                writer_group_info: Some(writer_set),
            }
        );

        // The silent writer has no first sequence number in the set, so it omits PID_COHERENT_SET.
        assert_eq!(
            get_presentation_info_of_change(&silent_writer, 1),
            PresentationInfo {
                coherent_set: None,
                group_seq_num: Some(SequenceNumber::from_i64(2)),
                group_coherent_set: Some(SequenceNumber::from_i64(1)),
                writer_group_info: Some(writer_set),
            }
        );

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    // Heartbeat group info the writer would send for its own sequence numbers first..=last.
    fn get_heartbeat_group_info_of_writer(
        writer: &DataWriter<TestData>,
        first_sn: i64,
        last_sn: i64,
    ) -> Option<heartbeat::GroupInfo> {
        let rtps_writer = writer.get_rtps_writer().unwrap();
        let stateful_writer = rtps_writer.as_any().downcast_ref::<StatefulWriter>().unwrap();
        let writer_cache = stateful_writer.writer_cache();
        let history_cache = writer_cache.lock().unwrap();
        stateful_writer.create_heartbeat_group_info(
            &history_cache,
            SequenceNumber::from_i64(first_sn),
            SequenceNumber::from_i64(last_sn),
        )
    }

    // Gap group info the writer would send for its own sequence numbers gap_start..=gap_end.
    fn get_gap_group_info_of_writer(
        writer: &DataWriter<TestData>,
        gap_start: i64,
        gap_end: i64,
    ) -> Option<gap::GroupInfo> {
        let rtps_writer = writer.get_rtps_writer().unwrap();
        let stateful_writer = rtps_writer.as_any().downcast_ref::<StatefulWriter>().unwrap();
        let writer_cache = stateful_writer.writer_cache();
        let history_cache = writer_cache.lock().unwrap();
        stateful_writer.create_gap_group_info(
            &history_cache,
            SequenceNumber::from_i64(gap_start),
            SequenceNumber::from_i64(gap_end),
        )
    }

    // A writer that is not enabled has no publication in discovery, so a receiver comparing the
    // announced writerSet against what it discovered must not see it.
    #[test]
    fn the_writer_set_counts_only_the_writers_announced_in_discovery() {
        use crate::infrastructure::qos_policy::PresentationQosAccessScopeKind;
        use crate::rtps::common::guid::GroupDigest;

        let participant = DomainParticipantFactory::get_instance()
            .create_participant(
                crate::test_utils::unique_domain_id(),
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<TestData>(
                "WriterSetTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let mut publisher_qos = PublisherQos::default();
        publisher_qos.presentation.access_scope = PresentationQosAccessScopeKind::Group;
        publisher_qos.entity_factory.autoenable_created_entities = false;
        let publisher =
            participant.create_publisher(publisher_qos, None, StatusMask::default()).unwrap();

        let first_writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let second_writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let writer_set = || *publisher.get_writer_set_arc().read().unwrap();
        let entity_id_of = |writer: &DataWriter<TestData>| {
            writer.get_instance_handle().unwrap().to_guid().entity_id()
        };

        assert_eq!(writer_set(), GroupDigest::EMPTY, "neither writer is announced yet");

        first_writer.enable().unwrap();
        assert_eq!(writer_set(), GroupDigest::from_entity_ids(&[entity_id_of(&first_writer)]));

        second_writer.enable().unwrap();
        assert_eq!(
            writer_set(),
            GroupDigest::from_entity_ids(&[
                entity_id_of(&first_writer),
                entity_id_of(&second_writer)
            ])
        );

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    // Enabling a writer announces it into the writer set, which has to stay fixed for as long as
    // a coherent set is open.
    #[test]
    fn enabling_a_writer_while_a_coherent_set_is_open_is_refused() {
        use crate::infrastructure::qos_policy::PresentationQosAccessScopeKind;

        let participant = DomainParticipantFactory::get_instance()
            .create_participant(
                crate::test_utils::unique_domain_id(),
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<TestData>(
                "WriterSetLockTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let mut publisher_qos = PublisherQos::default();
        publisher_qos.presentation.access_scope = PresentationQosAccessScopeKind::Group;
        publisher_qos.presentation.coherent_access = true;
        publisher_qos.entity_factory.autoenable_created_entities = false;
        let publisher =
            participant.create_publisher(publisher_qos, None, StatusMask::default()).unwrap();

        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        publisher.begin_coherent_changes().unwrap();
        assert_eq!(writer.enable(), Err(DdsError::PreconditionNotMet));

        publisher.end_coherent_changes().unwrap();
        writer.enable().unwrap();

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    #[test]
    fn group_scope_writers_report_group_info_from_their_publisher() {
        use crate::infrastructure::qos_policy::PresentationQosAccessScopeKind;
        use crate::rtps::common::guid::GroupDigest;

        let participant = DomainParticipantFactory::get_instance()
            .create_participant(
                crate::test_utils::unique_domain_id(),
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<TestData>(
                "GroupInfoTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let mut publisher_qos = PublisherQos::default();
        publisher_qos.presentation.access_scope = PresentationQosAccessScopeKind::Group;
        let publisher =
            participant.create_publisher(publisher_qos, None, StatusMask::default()).unwrap();
        let mut writer_qos = DataWriterQos::default();
        writer_qos.history.kind = HistoryQosPolicyKind::KeepAll;
        let first_writer = publisher
            .create_datawriter::<TestData>(&topic, writer_qos.clone(), None, StatusMask::default())
            .unwrap();
        let second_writer = publisher
            .create_datawriter::<TestData>(&topic, writer_qos, None, StatusMask::default())
            .unwrap();

        // first_writer holds seq 1, 2, 3 at GSN 1, 3, 5; second_writer took GSN 2 and 4.
        first_writer.write(&TestData { id: 1 }, InstanceHandle::NIL).unwrap();
        second_writer.write(&TestData { id: 2 }, InstanceHandle::NIL).unwrap();
        first_writer.write(&TestData { id: 3 }, InstanceHandle::NIL).unwrap();
        second_writer.write(&TestData { id: 4 }, InstanceHandle::NIL).unwrap();
        first_writer.write(&TestData { id: 5 }, InstanceHandle::NIL).unwrap();

        let expected_writer_set = GroupDigest::from_entity_ids(&[
            first_writer.get_instance_handle().unwrap().to_guid().entity_id(),
            second_writer.get_instance_handle().unwrap().to_guid().entity_id(),
        ]);
        let expected_group_info = |first_gsn: i64, last_gsn: i64| heartbeat::GroupInfo {
            current_gsn: SequenceNumber::from_i64(5),
            first_gsn: SequenceNumber::from_i64(first_gsn),
            last_gsn: SequenceNumber::from_i64(last_gsn),
            writer_set: expected_writer_set,
            secure_writer_set: GroupDigest::EMPTY,
        };

        // Both writers report the publisher's current GSN and writerSet, each with its own range.
        assert_eq!(
            get_heartbeat_group_info_of_writer(&first_writer, 1, 2),
            Some(expected_group_info(1, 3))
        );
        assert_eq!(
            get_heartbeat_group_info_of_writer(&second_writer, 1, 2),
            Some(expected_group_info(2, 4))
        );
        // What a writer sends has to survive the rules a receiver checks it against.
        assert!(expected_group_info(1, 3).validate().is_ok());

        // Gapping seq 1..=2 stops at GSN 4, one before the GSN 5 sample still to be sent.
        assert_eq!(
            get_gap_group_info_of_writer(&first_writer, 1, 2),
            Some(gap::GroupInfo {
                gap_start_gsn: SequenceNumber::from_i64(1),
                gap_end_gsn: SequenceNumber::from_i64(4),
            })
        );

        // Gapping the last sample it holds leaves nothing beyond, so the range ends on it.
        assert_eq!(
            get_gap_group_info_of_writer(&first_writer, 3, 3),
            Some(gap::GroupInfo {
                gap_start_gsn: SequenceNumber::from_i64(5),
                gap_end_gsn: SequenceNumber::from_i64(5),
            })
        );

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    #[test]
    fn topic_scope_writer_reports_no_group_info() {
        let participant = DomainParticipantFactory::get_instance()
            .create_participant(
                crate::test_utils::unique_domain_id(),
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<TestData>(
                "NoGroupInfoTopic",
                "TestData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let publisher = participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();
        let writer = publisher
            .create_datawriter::<TestData>(
                &topic,
                DataWriterQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        writer.write(&TestData { id: 1 }, InstanceHandle::NIL).unwrap();

        assert_eq!(get_heartbeat_group_info_of_writer(&writer, 1, 1), None);
        assert_eq!(get_gap_group_info_of_writer(&writer, 1, 1), None);

        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }
}

#[cfg(test)]
mod write_order_tests {
    use super::*;
    use crate::common::builtin::topic::subscription_builtin_topic_data::SubscriptionBuiltinTopicData;
    use crate::dcps::topic::type_support::DdsType;
    use crate::domain::domain_participant::DomainParticipant;
    use crate::domain::domain_participant_factory::DomainParticipantFactory;
    use crate::domain::qos::DomainParticipantQos;
    use crate::infrastructure::qos_policy::{
        HistoryQosPolicy, HistoryQosPolicyKind, ReliabilityQosPolicy, ReliabilityQosPolicyKind,
    };
    use crate::publication::qos::PublisherQos;
    use crate::rtps::common::entity_id::EntityId;
    use crate::rtps::common::entity_kind::EntityKind;
    use crate::rtps::common::locator::Locator;
    use crate::rtps::entities::writer::reader_locator::ReaderLocator;
    use crate::rtps::entities::writer::reader_proxy::ReaderProxy;
    use crate::rtps::entities::writer::StatelessWriter;
    use crate::subscription::qos::{DataReaderQos, SubscriberQos};
    use crate::topic::qos::TopicQos;
    use std::net::{Ipv4Addr, UdpSocket};
    use std::sync::mpsc;
    use std::time::Duration as StdDuration;

    #[derive(DdsType)]
    pub struct OrderData {
        #[dds(key)]
        id: u32,
    }

    const DATA: u8 = 0x15;
    const DATA_FRAG: u8 = 0x16;
    const GAP: u8 = 0x08;

    /// DATA writerSNs and GAP starts seen on the socket, in arrival order.
    #[derive(Default, Debug)]
    struct Wire {
        data_sns: Vec<i64>,
        gap_starts: Vec<i64>,
    }

    fn read_sn(b: &[u8], little: bool) -> i64 {
        let (hi, lo) = if little {
            (
                i32::from_le_bytes(b[0..4].try_into().unwrap()),
                u32::from_le_bytes(b[4..8].try_into().unwrap()),
            )
        } else {
            (
                i32::from_be_bytes(b[0..4].try_into().unwrap()),
                u32::from_be_bytes(b[4..8].try_into().unwrap()),
            )
        };
        (i64::from(hi) << 32) | i64::from(lo)
    }

    /// Drains the socket on its own thread while the test writes, so a burst of small
    /// datagrams never overflows the default receive buffer.
    struct Capture {
        stop: Arc<std::sync::atomic::AtomicBool>,
        handle: std::thread::JoinHandle<Wire>,
    }

    impl Capture {
        fn finish(self) -> Wire {
            std::thread::sleep(StdDuration::from_millis(200));
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            self.handle.join().unwrap()
        }
    }

    fn start_capture(socket: UdpSocket) -> Capture {
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_reader = stop.clone();
        let handle = std::thread::spawn(move || {
            let mut wire = Wire::default();
            let mut buf = vec![0u8; 70_000];
            loop {
                match socket.recv(&mut buf) {
                    Ok(n) => parse_datagram(&buf[..n], &mut wire),
                    Err(_) if stop_reader.load(std::sync::atomic::Ordering::SeqCst) => break,
                    Err(_) => {}
                }
            }
            wire
        });
        Capture { stop, handle }
    }

    fn parse_datagram(msg: &[u8], wire: &mut Wire) {
        {
            let mut off = 20; // RTPS header
            while off + 4 <= msg.len() {
                let id = msg[off];
                let little = msg[off + 1] & 1 == 1;
                let len_bytes = [msg[off + 2], msg[off + 3]];
                let len = if little {
                    u16::from_le_bytes(len_bytes)
                } else {
                    u16::from_be_bytes(len_bytes)
                } as usize;
                let body = &msg[off + 4..];
                match id {
                    DATA | DATA_FRAG => wire.data_sns.push(read_sn(&body[12..20], little)),
                    GAP => wire.gap_starts.push(read_sn(&body[8..16], little)),
                    _ => {}
                }
                if len == 0 {
                    break;
                }
                off += 4 + len;
            }
        }
    }

    fn wire_socket() -> (UdpSocket, Locator) {
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        socket.set_read_timeout(Some(StdDuration::from_millis(50))).unwrap();
        let port = socket.local_addr().unwrap().port();
        (socket, Locator::from_ip(Ipv4Addr::LOCALHOST, u32::from(port)))
    }

    fn subscription(kind: ReliabilityQosPolicyKind) -> SubscriptionBuiltinTopicData {
        let qos = DataReaderQos {
            reliability: ReliabilityQosPolicy {
                kind,
                max_blocking_time: Duration::from_millis(100),
            },
            ..DataReaderQos::default()
        };
        SubscriptionBuiltinTopicData::new(&qos, &SubscriberQos::default(), &TopicQos::default())
    }

    fn writer_with(
        writer_reliability: ReliabilityQosPolicyKind,
    ) -> (DomainParticipant, DataWriter<OrderData>) {
        let factory = DomainParticipantFactory::get_instance();
        let participant = factory
            .create_participant(
                crate::test_utils::unique_domain_id(),
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<OrderData>(
                "WriteOrderTopic",
                "OrderData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let publisher = participant
            .create_publisher(PublisherQos::default(), None, StatusMask::default())
            .unwrap();
        let qos = DataWriterQos {
            history: HistoryQosPolicy { kind: HistoryQosPolicyKind::KeepLast(10), strict: true },
            reliability: ReliabilityQosPolicy {
                kind: writer_reliability,
                max_blocking_time: Duration::from_millis(100),
            },
            ..Default::default()
        };
        let writer = publisher
            .create_datawriter::<OrderData>(&topic, qos, None, StatusMask::default())
            .unwrap();
        (participant, writer)
    }

    fn remote_reader_guid() -> Guid {
        Guid::new([7; 12], EntityId::new([0, 0, 1], EntityKind::USER_DEFINED_READER_WITH_KEY))
    }

    fn add_proxy(writer: &DataWriter<OrderData>, locator: Locator, kind: ReliabilityQosPolicyKind) {
        let rtps_writer = writer.get_rtps_writer().unwrap();
        let stateful = rtps_writer.as_any().downcast_ref::<StatefulWriter>().unwrap();
        stateful.matched_reader_add(ReaderProxy::new(
            remote_reader_guid(),
            EntityId::UNKNOWN,
            vec![locator],
            Vec::new(),
            SequenceNumber::new(0, 0),
            SequenceNumber::new(0, 0),
            false,
            true,
            subscription(kind),
            SequenceNumber::new(0, 0),
        ));
    }

    fn add_locator(writer: &DataWriter<OrderData>, locator: Locator) {
        let rtps_writer = writer.get_rtps_writer().unwrap();
        let stateless = rtps_writer.as_any().downcast_ref::<StatelessWriter>().unwrap();
        let guid = remote_reader_guid();
        stateless.reader_locator_add(ReaderLocator::new(
            locator,
            None,
            false,
            guid.prefix(),
            guid.entity_id(),
            subscription(ReliabilityQosPolicyKind::BestEffort),
        ));
    }

    /// T1 allocates its sequence number, then parks inside its fill until T2 has finished a
    /// whole write. Returns once both writes have returned.
    fn write_with_first_parked_in_fill(writer: &DataWriter<OrderData>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        std::thread::scope(|s| {
            let t1 = s.spawn(move || {
                writer.add_change_pooled_with(ChangeKind::Alive, InstanceHandle::NIL, None, |buf| {
                    entered_tx.send(()).unwrap();
                    let _ = release_rx.recv_timeout(StdDuration::from_secs(2));
                    buf.extend_from_slice(&[0, 1, 0, 0, 1, 0, 0, 0]);
                    Ok(())
                })
            });
            entered_rx.recv_timeout(StdDuration::from_secs(2)).unwrap();
            let t2 = s.spawn(|| {
                writer.add_change_pooled_with(ChangeKind::Alive, InstanceHandle::NIL, None, |buf| {
                    buf.extend_from_slice(&[0, 1, 0, 0, 2, 0, 0, 0]);
                    Ok(())
                })
            });
            t2.join().unwrap().unwrap();
            release_tx.send(()).unwrap();
            t1.join().unwrap().unwrap();
        });
    }

    fn teardown(participant: DomainParticipant) {
        participant.delete_contained_entities().unwrap();
        DomainParticipantFactory::get_instance().delete_participant(participant).unwrap();
    }

    fn loan_commit(writer: &DataWriter<OrderData>, id: u32) -> DdsResult<()> {
        let bytes = [0u8, 1, 0, 0, id as u8, 0, 0, 0];
        let mut loan = writer.prepare_serialized_write(bytes.len())?;
        // SAFETY: the loan was prepared with at least `bytes.len()` capacity.
        unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), loan.as_mut_ptr(), bytes.len()) };
        writer.commit_serialized_write(loan, bytes.len(), None)
    }

    #[test]
    fn mixed_concurrent_ops_emit_contiguous_data() {
        let (participant, writer) = writer_with(ReliabilityQosPolicyKind::Reliable);
        let (socket, locator) = wire_socket();
        add_proxy(&writer, locator, ReliabilityQosPolicyKind::Reliable);
        let capture = start_capture(socket);

        let writer = &writer;
        std::thread::scope(|s| {
            for t in 0..4u32 {
                s.spawn(move || {
                    let data = OrderData { id: t };
                    for i in 0..50 {
                        match i % 4 {
                            0 => writer.write(&data, InstanceHandle::NIL).unwrap(),
                            1 => loan_commit(writer, t).unwrap(),
                            2 => writer.dispose(&data, InstanceHandle::NIL).unwrap(),
                            _ => writer.write(&data, InstanceHandle::NIL).unwrap(),
                        }
                    }
                });
            }
        });

        // A dispose of an already disposed instance returns Ok without a change, so the
        // expected range ends at the last SN the writer allocated; writes and loans always add.
        let last = writer.get_rtps_writer().unwrap().last_change_sequence_number().to_i64();
        assert!(last >= 150, "writes and loan commits alone allocate 150 SNs, got {last}");
        let wire = capture.finish();
        assert_eq!(wire.data_sns, (1..=last).collect::<Vec<i64>>(), "contiguous, in order");
        assert!(wire.gap_starts.is_empty(), "no GAP for a written SN: {:?}", wire.gap_starts);
        teardown(participant);
    }

    #[test]
    fn blocking_write_timeout_not_extended_and_other_writer_unblocked() {
        let factory = DomainParticipantFactory::get_instance();
        let participant = factory
            .create_participant(
                crate::test_utils::unique_domain_id(),
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<OrderData>(
                "BlockingOrderTopic",
                "OrderData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let mut publisher_qos = PublisherQos::default();
        publisher_qos.presentation.access_scope =
            crate::infrastructure::qos_policy::PresentationQosAccessScopeKind::Group;
        let publisher =
            participant.create_publisher(publisher_qos, None, StatusMask::default()).unwrap();
        let blocking_qos = DataWriterQos {
            history: HistoryQosPolicy { kind: HistoryQosPolicyKind::KeepAll, strict: true },
            reliability: ReliabilityQosPolicy {
                kind: ReliabilityQosPolicyKind::Reliable,
                max_blocking_time: Duration::from_millis(100),
            },
            resource_limits: crate::infrastructure::qos_policy::ResourceLimitsQosPolicy {
                max_samples: 1,
                max_instances: 1,
                max_samples_per_instance: 1,
            },
            ..Default::default()
        };
        let blocked = publisher
            .create_datawriter::<OrderData>(&topic, blocking_qos, None, StatusMask::default())
            .unwrap();
        let other = publisher
            .create_datawriter::<OrderData>(
                &topic,
                DataWriterQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let (_socket, locator) = wire_socket();
        add_proxy(&blocked, locator, ReliabilityQosPolicyKind::Reliable);
        blocked.write(&OrderData { id: 1 }, InstanceHandle::NIL).unwrap();

        let (blocked, other) = (&blocked, &other);
        std::thread::scope(|s| {
            let waiters: Vec<_> = (0..2)
                .map(|_| {
                    s.spawn(move || {
                        let start = std::time::Instant::now();
                        let result = blocked.write(&OrderData { id: 1 }, InstanceHandle::NIL);
                        (result, start.elapsed())
                    })
                })
                .collect();
            std::thread::sleep(StdDuration::from_millis(20));
            let start = std::time::Instant::now();
            other.write(&OrderData { id: 2 }, InstanceHandle::NIL).unwrap();
            assert!(
                start.elapsed() < StdDuration::from_millis(50),
                "another writer of the GROUP publisher waited {:?}",
                start.elapsed()
            );
            for waiter in waiters {
                let (result, elapsed) = waiter.join().unwrap();
                assert_eq!(result, Err(DdsError::Timeout));
                assert!(elapsed < StdDuration::from_millis(400), "blocked for {elapsed:?}");
            }
        });
        teardown(participant);
    }

    #[test]
    fn group_scope_end_coherent_concurrent_with_write_no_deadlock() {
        let factory = DomainParticipantFactory::get_instance();
        let participant = factory
            .create_participant(
                crate::test_utils::unique_domain_id(),
                DomainParticipantQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let topic = participant
            .create_topic::<OrderData>(
                "CoherentOrderTopic",
                "OrderData",
                TopicQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();
        let mut publisher_qos = PublisherQos::default();
        publisher_qos.presentation.access_scope =
            crate::infrastructure::qos_policy::PresentationQosAccessScopeKind::Group;
        publisher_qos.presentation.coherent_access = true;
        let publisher =
            participant.create_publisher(publisher_qos, None, StatusMask::default()).unwrap();
        let writer = publisher
            .create_datawriter::<OrderData>(
                &topic,
                DataWriterQos::default(),
                None,
                StatusMask::default(),
            )
            .unwrap();

        let (done_tx, done_rx) = mpsc::channel();
        let coherent_done = done_tx.clone();
        let (publisher_c, writer_c) = (publisher.clone(), writer.clone());
        std::thread::spawn(move || {
            for i in 0..50 {
                publisher_c.begin_coherent_changes().unwrap();
                writer_c.write(&OrderData { id: i }, InstanceHandle::NIL).unwrap();
                publisher_c.end_coherent_changes().unwrap();
            }
            coherent_done.send(()).unwrap();
        });
        let writer_w = writer.clone();
        std::thread::spawn(move || {
            for i in 0..50 {
                writer_w.write(&OrderData { id: 100 + i }, InstanceHandle::NIL).unwrap();
            }
            done_tx.send(()).unwrap();
        });
        for _ in 0..2 {
            done_rx.recv_timeout(StdDuration::from_secs(5)).expect("writers deadlocked");
        }
        teardown(participant);
    }

    #[test]
    fn rpc_identity_callback_parked_keeps_sn_order() {
        let (participant, writer) = writer_with(ReliabilityQosPolicyKind::Reliable);
        let (socket, locator) = wire_socket();
        add_proxy(&writer, locator, ReliabilityQosPolicyKind::Reliable);
        let capture = start_capture(socket);

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let writer = &writer;
        let rpc_sn = std::thread::scope(|s| {
            let t1 = s.spawn(move || {
                let mut data = OrderData { id: 1 };
                writer.write_and_obtain_sample_identity(
                    &mut data,
                    InstanceHandle::NIL,
                    |_, _, _| {
                        entered_tx.send(()).unwrap();
                        let _ = release_rx.recv_timeout(StdDuration::from_secs(2));
                    },
                )
            });
            entered_rx.recv_timeout(StdDuration::from_secs(2)).unwrap();
            let t2 = s.spawn(|| writer.write(&OrderData { id: 2 }, InstanceHandle::NIL));
            // Long enough for an unordered write to finish ahead of the parked one.
            std::thread::sleep(StdDuration::from_millis(200));
            release_tx.send(()).unwrap();
            let (_, rpc_sn) = t1.join().unwrap().unwrap();
            t2.join().unwrap().unwrap();
            rpc_sn
        });

        let wire = capture.finish();
        assert_eq!(wire.data_sns, vec![1, 2], "every written SN goes out as DATA, in order");
        assert!(wire.gap_starts.is_empty(), "no GAP for a written SN: {:?}", wire.gap_starts);
        assert_eq!(rpc_sn, SequenceNumber::new(0, 1), "the identity names the SN on the wire");
        teardown(participant);
    }

    #[test]
    fn concurrent_write_parked_in_fill_keeps_sn_order_reliable() {
        let (participant, writer) = writer_with(ReliabilityQosPolicyKind::Reliable);
        let (socket, locator) = wire_socket();
        add_proxy(&writer, locator, ReliabilityQosPolicyKind::Reliable);
        let capture = start_capture(socket);

        write_with_first_parked_in_fill(&writer);

        let wire = capture.finish();
        assert_eq!(wire.data_sns, vec![1, 2], "every written SN goes out as DATA, in order");
        assert!(wire.gap_starts.is_empty(), "no GAP for a written SN: {:?}", wire.gap_starts);
        teardown(participant);
    }

    #[test]
    fn concurrent_write_parked_in_fill_keeps_sn_order_best_effort_proxy() {
        let (participant, writer) = writer_with(ReliabilityQosPolicyKind::Reliable);
        let (socket, locator) = wire_socket();
        add_proxy(&writer, locator, ReliabilityQosPolicyKind::BestEffort);
        let capture = start_capture(socket);

        write_with_first_parked_in_fill(&writer);

        assert_eq!(capture.finish().data_sns, vec![1, 2]);
        teardown(participant);
    }

    #[test]
    fn concurrent_write_parked_in_fill_keeps_sn_order_stateless() {
        let (participant, writer) = writer_with(ReliabilityQosPolicyKind::BestEffort);
        let (socket, locator) = wire_socket();
        add_locator(&writer, locator);
        let capture = start_capture(socket);

        write_with_first_parked_in_fill(&writer);

        assert_eq!(capture.finish().data_sns, vec![1, 2]);
        teardown(participant);
    }
}
