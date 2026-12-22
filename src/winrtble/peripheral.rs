// btleplug Source Code File
//
// Copyright 2020 Nonpolynomial Labs LLC. All rights reserved.
//
// Licensed under the BSD 3-Clause license. See LICENSE file in the project root
// for full license information.
//
// Some portions of this file are taken and/or modified from Rumble
// (https://github.com/mwylde/rumble), using a dual MIT/Apache License under the
// following copyright:
//
// Copyright (c) 2014 The Rust Project Developers

use super::{
    advertisement_data_type, ble::characteristic::BLECharacteristic,
    ble::descriptor::BLEDescriptor, ble::device::BLEDevice, ble::service::BLEService, utils,
};
use crate::{
    Error, Result,
    api::{
        self, AddressType, BDAddr, CentralEvent, Characteristic, ConnectionParameterPreset,
        ConnectionParameters, Descriptor, PairingEvent, PairingRequest, PairingRequestId,
        PairingResponse, Peripheral as ApiPeripheral, PeripheralProperties, Service,
        ValueNotification, WriteType,
        bleuuid::{uuid_from_u16, uuid_from_u32},
    },
    common::{
        adapter_manager::AdapterManager,
        util::{NOTIFICATIONS_CHANNEL_CAPACITY, stream_from_broadcast_receiver},
    },
    winrtble::errors,
};
use async_trait::async_trait;
use futures::{
    future::{Either, select},
    stream::Stream,
};
use log::{debug, trace, warn};
#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};
#[cfg(feature = "serde")]
use serde_cr as serde;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fmt::{self, Debug, Display, Formatter},
    pin::{Pin, pin},
    sync::atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering},
    sync::{Arc, Mutex, OnceLock, RwLock, Weak},
    time::Duration,
};
use tokio::sync::{broadcast, watch};
use tokio::time::timeout;
use uuid::Uuid;

use windows::Devices::Bluetooth::{
    Advertisement::*, BluetoothAddressType, GenericAttributeProfile::GattCharacteristic,
};
use windows::Devices::Enumeration::DevicePairingRequestedEventArgs;
use windows::Foundation::Deferral;
use windows::core::{GUID, HSTRING};

#[cfg_attr(
    feature = "serde",
    derive(Serialize, Deserialize),
    serde(crate = "serde_cr")
)]
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PeripheralId(BDAddr);

impl PeripheralId {
    pub(crate) fn address(&self) -> BDAddr {
        self.0
    }
}

impl Display for PeripheralId {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        Display::fmt(&self.0, f)
    }
}

/// Implementation of [api::Peripheral](crate::api::Peripheral).
#[derive(Clone)]
pub struct Peripheral {
    shared: Arc<Shared>,
}

#[derive(Default)]
struct ConnectionState {
    active_id: Option<u64>,
    next_id: u64,
    connected: bool,
}

impl ConnectionState {
    fn allocate_attempt_id(&mut self) -> u64 {
        self.next_id = self.next_id.wrapping_add(1);
        self.next_id
    }
}

struct Shared {
    device: tokio::sync::Mutex<Option<BLEDevice>>,
    connection_state: Mutex<ConnectionState>,
    /// Bumped only by `disconnect()` to cancel in-flight `connect()` attempts.
    disconnect_gen: watch::Sender<u64>,
    /// Bumped by `disconnect()` and active-device link loss to cancel `discover_services()`.
    link_lost_gen: watch::Sender<u64>,
    adapter: Weak<AdapterManager<Peripheral>>,
    address: BDAddr,
    mtu: AtomicU16,
    // Connection state. Neither of these allocates until it is first used, so that a peripheral
    // that is only ever seen advertising does not pay for them.
    ble_services: RwLock<HashMap<Uuid, BLEService>>,
    notifications_channel: OnceLock<broadcast::Sender<ValueNotification>>,
    pairing_channel: broadcast::Sender<PairingEvent>,
    // Holds the live WinRT handles for whichever pairing request is currently awaiting a
    // response from the application. `Accept`/`AcceptWithPin` must be called on this exact
    // `DevicePairingRequestedEventArgs` before completing its `Deferral` - they can't be
    // reconstructed from the `PairingRequestId` alone.
    pending_pairing: Mutex<Option<(PairingRequestId, DevicePairingRequestedEventArgs, Deferral)>>,
    next_pairing_id: AtomicU64,
    // Serializes pairing attempts so concurrent read/write/subscribe calls that all hit
    // PermissionDenied at once don't each kick off their own PairAsync ceremony.
    pairing_lock: tokio::sync::Mutex<()>,

    // Mutable, advertised, state...
    address_type: RwLock<Option<AddressType>>,
    local_name: RwLock<Option<String>>,
    has_complete_local_name: AtomicBool,
    advertisement_name: RwLock<Option<String>>,
    last_tx_power_level: RwLock<Option<i16>>, // XXX: would be nice to avoid lock here!
    last_rssi: RwLock<Option<i16>>,           // XXX: would be nice to avoid lock here!
    latest_manufacturer_data: RwLock<HashMap<u16, Vec<u8>>>,
    latest_service_data: RwLock<HashMap<Uuid, Vec<u8>>>,
    services: RwLock<HashSet<Uuid>>,
    appearance: RwLock<Option<u16>>,
    class: RwLock<Option<u32>>,
}

/// Upper bound on the advertised service UUIDs tracked per peripheral. They are a union over
/// every advertisement received, so a device that keeps advertising new UUIDs would otherwise
/// grow the set, and each `ServicesAdvertisement` event copied from it, without limit.
const MAX_ADVERTISED_SERVICES: usize = 1024;

struct AdvertisedName {
    value: String,
    is_complete: bool,
}

fn parse_advertised_name(data: &[u8], is_complete: bool) -> Option<AdvertisedName> {
    let value = std::str::from_utf8(data)
        .ok()?
        .trim_end_matches('\0')
        .to_string();
    (!value.is_empty()).then_some(AdvertisedName { value, is_complete })
}

fn should_accept_name(has_complete_name: bool, new_name_is_complete: bool) -> bool {
    !has_complete_name || new_name_is_complete
}

/// Adds the advertised service UUIDs to the tracked ones, ignoring new UUIDs once
/// `MAX_ADVERTISED_SERVICES` are tracked. Returns whether any UUID was added.
fn add_advertised_services(
    tracked: &mut HashSet<Uuid>,
    advertised: impl IntoIterator<Item = Uuid>,
) -> bool {
    let mut added = false;
    for uuid in advertised {
        if tracked.len() >= MAX_ADVERTISED_SERVICES {
            break;
        }
        added |= tracked.insert(uuid);
    }
    added
}

impl Shared {
    fn is_connected(&self) -> bool {
        self.connection_state.lock().unwrap().connected
    }

    fn bump_disconnect(&self) {
        self.disconnect_gen
            .send_modify(|count| *count = count.wrapping_add(1));
    }

    fn bump_link_lost(&self) {
        self.link_lost_gen
            .send_modify(|count| *count = count.wrapping_add(1));
    }

    fn emit_event(&self, event: CentralEvent) {
        if let Some(manager) = self.adapter.upgrade() {
            manager.emit(event);
        } else {
            trace!("Could not emit an event. AdapterManager has been dropped");
        }
    }

    fn handle_connection_status_changed(
        &self,
        attempt_id: u64,
        attempt_link_lost: &AtomicBool,
        is_connected: bool,
    ) {
        let emit_disconnected = {
            let mut state = self.connection_state.lock().unwrap();
            if state.active_id != Some(attempt_id) {
                if !is_connected {
                    attempt_link_lost.store(true, Ordering::Release);
                }
                return;
            }
            state.connected = is_connected;
            if !is_connected {
                self.bump_link_lost();
                true
            } else {
                false
            }
        };

        if emit_disconnected {
            self.emit_event(CentralEvent::DeviceDisconnected(self.address.into()));
        }
    }

    fn handle_max_pdu_size_changed(&self, attempt_id: u64, attempt_mtu: &AtomicU16, mtu: u16) {
        let state = self.connection_state.lock().unwrap();
        if state.active_id == Some(attempt_id) {
            self.mtu.store(mtu, Ordering::Relaxed);
        } else {
            attempt_mtu.store(mtu, Ordering::Relaxed);
        }
    }

    fn try_activate_attempt<R>(
        &self,
        attempt_id: u64,
        attempt_link_lost: &AtomicBool,
        attempt_mtu: &AtomicU16,
        install_device: impl FnOnce() -> R,
    ) -> Result<R> {
        let mut state = self.connection_state.lock().unwrap();
        if attempt_link_lost.load(Ordering::Acquire) {
            return Err(Error::NotConnected);
        }
        state.active_id = Some(attempt_id);
        state.connected = true;
        let mtu = attempt_mtu.load(Ordering::Relaxed);
        if mtu != 0 {
            self.mtu.store(mtu, Ordering::Relaxed);
        }
        self.ble_services.write().unwrap().clear();
        let replaced = install_device();
        self.emit_event(CentralEvent::DeviceConnected(self.address.into()));
        Ok(replaced)
    }
}

impl Peripheral {
    pub(crate) fn new(adapter: Weak<AdapterManager<Self>>, address: BDAddr) -> Self {
        let (pairing_sender, _) = broadcast::channel(4);
        Peripheral {
            shared: Arc::new(Shared {
                adapter,
                device: tokio::sync::Mutex::new(None),
                connection_state: Mutex::new(ConnectionState::default()),
                disconnect_gen: watch::Sender::new(0),
                link_lost_gen: watch::Sender::new(0),
                address,
                mtu: AtomicU16::new(api::DEFAULT_MTU_SIZE),
                ble_services: RwLock::new(HashMap::new()),
                notifications_channel: OnceLock::new(),
                pairing_channel: pairing_sender,
                pending_pairing: Mutex::new(None),
                next_pairing_id: AtomicU64::new(0),
                pairing_lock: tokio::sync::Mutex::new(()),
                address_type: RwLock::new(None),
                local_name: RwLock::new(None),
                has_complete_local_name: AtomicBool::new(false),
                advertisement_name: RwLock::new(None),
                appearance: RwLock::new(None),
                last_tx_power_level: RwLock::new(None),
                last_rssi: RwLock::new(None),
                latest_manufacturer_data: RwLock::new(HashMap::new()),
                latest_service_data: RwLock::new(HashMap::new()),
                services: RwLock::new(HashSet::new()),
                class: RwLock::new(None),
            }),
        }
    }

    // TODO: see if the other backends can also be similarly decoupled from PeripheralProperties
    // so it can potentially be replaced by individial state getters
    fn derive_properties(&self) -> PeripheralProperties {
        PeripheralProperties {
            address: self.address(),
            address_type: *self.shared.address_type.read().unwrap(),
            local_name: self.shared.local_name.read().unwrap().clone(),
            advertisement_name: self.shared.advertisement_name.read().unwrap().clone(),
            appearance: *self.shared.appearance.read().unwrap(),
            tx_power_level: *self.shared.last_tx_power_level.read().unwrap(),
            rssi: *self.shared.last_rssi.read().unwrap(),
            manufacturer_data: self.shared.latest_manufacturer_data.read().unwrap().clone(),
            service_data: self.shared.latest_service_data.read().unwrap().clone(),
            services: self
                .shared
                .services
                .read()
                .unwrap()
                .iter()
                .copied()
                .collect(),
            class: *self.shared.class.read().unwrap(),
        }
    }

    pub(crate) fn update_properties(&self, args: &BluetoothLEAdvertisementReceivedEventArgs) {
        let advertisement = args.Advertisement().unwrap();

        // Advertisements are cumulative: set/replace data only if it's set
        let projected_local_name = advertisement
            .LocalName()
            .ok()
            .map(|name| name.to_string())
            .filter(|name| !name.is_empty());
        if let Some(name) = &projected_local_name {
            *self.shared.advertisement_name.write().unwrap() = Some(name.clone());
        }
        if let Ok(manufacturer_data) = advertisement.ManufacturerData()
            && manufacturer_data.Size().unwrap() > 0
        {
            let mut manufacturer_data_guard = self.shared.latest_manufacturer_data.write().unwrap();
            *manufacturer_data_guard = manufacturer_data
                .into_iter()
                .map(|d| {
                    let manufacturer_id = d.CompanyId().unwrap();
                    let data = utils::to_vec(&d.Data().unwrap());

                    (manufacturer_id, data)
                })
                .collect();

            // Emit event of newly received advertisement
            self.emit_event(CentralEvent::ManufacturerDataAdvertisement {
                id: self.shared.address.into(),
                manufacturer_data: manufacturer_data_guard.clone(),
            });
        }

        // The Windows Runtime API (as of 19041) does not directly expose Service Data as a friendly API (like Manufacturer Data above)
        // Instead they provide data sections for access to raw advertising data. That is processed here.
        if let Ok(data_sections) = advertisement.DataSections() {
            let mut found_service_data = false;
            let mut advertised_name = None;
            let mut appearance = None;
            for section in &data_sections {
                let Ok(data_type) = section.DataType() else {
                    continue;
                };
                match data_type {
                    advertisement_data_type::SERVICE_DATA_16_BIT_UUID
                    | advertisement_data_type::SERVICE_DATA_32_BIT_UUID
                    | advertisement_data_type::SERVICE_DATA_128_BIT_UUID => {
                        found_service_data = true;
                    }
                    advertisement_data_type::COMPLETE_LOCAL_NAME => {
                        if let Some(name) =
                            parse_advertised_name(&utils::to_vec(&section.Data().unwrap()), true)
                        {
                            advertised_name = Some(name);
                        }
                    }
                    advertisement_data_type::SHORT_LOCAL_NAME if advertised_name.is_none() => {
                        advertised_name =
                            parse_advertised_name(&utils::to_vec(&section.Data().unwrap()), false);
                    }
                    crate::advertisement::APPEARANCE_DATA_TYPE => {
                        if let Ok(data) = section.Data()
                            && let Some(parsed) =
                                crate::advertisement::parse_appearance(&utils::to_vec(&data))
                        {
                            appearance = Some(parsed);
                        }
                    }
                    _ => {}
                }
            }

            let has_complete_name = self.shared.has_complete_local_name.load(Ordering::Relaxed);
            let name = advertised_name.or_else(|| {
                (!has_complete_name)
                    .then(|| projected_local_name.clone())
                    .flatten()
                    .map(|value| AdvertisedName {
                        value,
                        is_complete: false,
                    })
            });
            if let Some(name) = name
                && should_accept_name(has_complete_name, name.is_complete)
            {
                *self.shared.local_name.write().unwrap() = Some(name.value);
                if name.is_complete {
                    self.shared
                        .has_complete_local_name
                        .store(true, Ordering::Relaxed);
                }
            }

            if let Some(appearance) = appearance {
                *self.shared.appearance.write().unwrap() = Some(appearance);
            }

            if found_service_data {
                let mut service_data_guard = self.shared.latest_service_data.write().unwrap();

                *service_data_guard = data_sections
                    .into_iter()
                    .filter_map(|d| {
                        let data = utils::to_vec(&d.Data().ok()?);
                        let data_type = d.DataType().ok()?;
                        parse_service_data(data_type, &data)
                    })
                    .collect();

                // Emit event of newly received advertisement
                self.emit_event(CentralEvent::ServiceDataAdvertisement {
                    id: self.shared.address.into(),
                    service_data: service_data_guard.clone(),
                });
            }
        }

        if let Ok(services) = advertisement.ServiceUuids() {
            let mut found_new_service = false;

            // Limited scope for read-only lock...
            {
                let services_guard_ro = self.shared.services.read().unwrap();

                // In all likelihood we've already seen all the advertised services before so lets
                // check to see if we can avoid taking the write lock and emitting an event...
                if services_guard_ro.len() < MAX_ADVERTISED_SERVICES {
                    for uuid in &services {
                        if !services_guard_ro.contains(&utils::to_uuid(&uuid)) {
                            found_new_service = true;
                            break;
                        }
                    }
                }
            }

            if found_new_service {
                let mut services_guard = self.shared.services.write().unwrap();

                // ServicesUuids combines all the 16, 32 and 128 bit, 'complete' and 'incomplete'
                // service IDs that may be part of this advertisement into one single list with
                // a consistent (128bit) format. Considering that we don't practically know
                // whether the aggregate list is ever complete we always union the IDs with the
                // IDs already tracked. The number of tracked IDs is bounded, so the event is
                // only emitted if this advertisement actually added one.
                let advertised = services.into_iter().map(|uuid| utils::to_uuid(&uuid));
                if add_advertised_services(&mut services_guard, advertised) {
                    let event_services = services_guard.iter().copied().collect();
                    drop(services_guard);
                    self.emit_event(CentralEvent::ServicesAdvertisement {
                        id: self.shared.address.into(),
                        services: event_services,
                    });
                }
            }
        }

        if let Ok(address_type) = args.BluetoothAddressType() {
            let mut address_type_guard = self.shared.address_type.write().unwrap();
            *address_type_guard = match address_type {
                BluetoothAddressType::Public => Some(AddressType::Public),
                BluetoothAddressType::Random => Some(AddressType::Random),
                _ => None,
            };
        }

        if let Ok(tx_reference) = args.TransmitPowerLevelInDBm() {
            // IReference is (ironically) a crazy foot gun in Rust since it very easily
            // panics if you look at it wrong. Calling GetInt16(), IsNumericScalar() or Type()
            // all panic here without returning a Result as documented.
            // Value() is apparently the _right_ way to extract something from an IReference<T>...
            if let Ok(tx) = tx_reference.Value() {
                let mut tx_power_level_guard = self.shared.last_tx_power_level.write().unwrap();
                *tx_power_level_guard = Some(tx);
            }
        }
        if let Ok(rssi) = args.RawSignalStrengthInDBm() {
            let mut rssi_guard = self.shared.last_rssi.write().unwrap();
            let old_rssi = *rssi_guard;
            *rssi_guard = Some(rssi);
            drop(rssi_guard);
            // Emit RssiUpdate event when RSSI changes
            if old_rssi != Some(rssi) {
                self.emit_event(CentralEvent::RssiUpdate {
                    id: self.shared.address.into(),
                    rssi,
                });
            }
        }
    }

    /// Looks up a characteristic by service and characteristic UUID.
    fn get_ble_characteristic(
        &self,
        service_uuid: Uuid,
        characteristic_uuid: Uuid,
        context: &str,
    ) -> Result<Arc<BLECharacteristic>> {
        let ble_services = self.shared.ble_services.read().unwrap();
        let ble_service = ble_services
            .get(&service_uuid)
            .ok_or_else(|| Error::NotSupported(format!("Service not found for {context}")))?;
        ble_service
            .characteristics
            .get(&characteristic_uuid)
            .cloned()
            .ok_or_else(|| Error::NotSupported(format!("Characteristic not found for {context}")))
    }

    /// Returns the sender of the notification channel, creating the channel on first use.
    fn notifications_sender(&self) -> &broadcast::Sender<ValueNotification> {
        self.shared
            .notifications_channel
            .get_or_init(|| broadcast::channel(NOTIFICATIONS_CHANNEL_CAPACITY).0)
    }

    /// Runs `operation` until it completes, the link is lost, or `disconnect()` is called,
    /// whichever comes first. Dropping `operation` releases the device lock if it holds it.
    async fn until_link_lost<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        let mut link_lost_rx = self.shared.link_lost_gen.subscribe();
        let link_lost = pin!(link_lost_rx.changed());
        let operation = pin!(operation);
        match select(link_lost, operation).await {
            Either::Left(_) => Err(Error::NotConnected),
            Either::Right((result, _)) => result,
        }
    }

    async fn discover_services_inner(&self) -> Result<()> {
        let mut device = self.shared.device.lock().await;
        if !self.shared.is_connected() {
            return Err(Error::NotConnected);
        }
        if let Some(ref mut device) = *device {
            let gatt_services = device.discover_services().await?;
            for service in gatt_services {
                let uuid = utils::to_uuid(&service.Uuid().unwrap());
                if !self.shared.ble_services.read().unwrap().contains_key(&uuid) {
                    match BLEDevice::get_characteristics(service).await {
                        Ok(characteristics) => {
                            let characteristics = characteristics
                                .into_iter()
                                .fold(
                                    // Only consider the first characteristic of each UUID
                                    // This "should" be unique, but of course it's not enforced
                                    HashMap::<GUID, GattCharacteristic>::new(),
                                    |mut map, gatt_characteristic| {
                                        let uuid = gatt_characteristic.Uuid().unwrap_or_default();
                                        map.entry(uuid).or_insert(gatt_characteristic);
                                        map
                                    },
                                )
                                .into_values()
                                .map(|characteristic| async {
                                    let c = characteristic.clone();
                                    let descriptors =
                                        match BLEDevice::get_characteristic_descriptors(&c).await {
                                            Err(Error::NotConnected) => {
                                                return Err(Error::NotConnected);
                                            }
                                            Ok(descriptors) => descriptors,
                                            Err(_) => Vec::new(),
                                        };
                                    Ok((
                                        characteristic,
                                        descriptors
                                            .into_iter()
                                            .map(|descriptor| {
                                                let descriptor = BLEDescriptor::new(descriptor);
                                                (descriptor.uuid(), descriptor)
                                            })
                                            .collect(),
                                    ))
                                });

                            let characteristics = futures::future::try_join_all(characteristics)
                                .await?
                                .into_iter()
                                .map(|(characteristic, descriptors)| {
                                    let characteristic =
                                        BLECharacteristic::new(characteristic, descriptors);
                                    (characteristic.uuid(), Arc::new(characteristic))
                                })
                                .collect();

                            self.shared.ble_services.write().unwrap().insert(
                                uuid,
                                BLEService {
                                    uuid,
                                    characteristics,
                                },
                            );
                        }
                        Err(Error::NotConnected) => return Err(Error::NotConnected),
                        Err(e) => {
                            warn!("get_characteristics_async {:?}", e);
                        }
                    }
                }
            }
            return Ok(());
        }
        Err(Error::NotConnected)
    }

    fn emit_event(&self, event: CentralEvent) {
        self.shared.emit_event(event);
    }

    /// Pairs if necessary, serializing concurrent callers so that if several read/write/
    /// subscribe calls all hit `PermissionDenied` around the same time, only one of them
    /// actually drives a pairing ceremony; the rest just wait on this lock and then find
    /// `pair()` is a no-op once it's their turn.
    async fn ensure_paired(&self) -> Result<()> {
        let _guard = self.shared.pairing_lock.lock().await;
        debug!("ensure_paired: starting pair()");
        let result = self.pair().await;
        debug!("ensure_paired: pair() returned {:?}", result);
        result
    }

    /// Builds the `PairingRequestedHandler` that funnels WinRT pairing-ceremony events into
    /// `pairing_requests()`/`respond_to_pairing_request()`.
    fn build_pairing_handler(&self) -> super::ble::device::PairingRequestedHandler {
        let shared = self.shared.clone();
        Box::new(move |kind, args, deferral| {
            let id = PairingRequestId(shared.next_pairing_id.fetch_add(1, Ordering::SeqCst));
            if let Ok(mut guard) = shared.pending_pairing.lock() {
                *guard = Some((id, args, deferral));
            }
            // Ignore send errors, which just mean nobody's listening on pairing_requests()
            // right now; the deferral is still safely stashed for whenever someone calls
            // respond_to_pairing_request with the right id.
            let _ = shared
                .pairing_channel
                .send(PairingEvent::Request(PairingRequest { id, kind }));
        })
    }

    /// Clears the pending-pairing slot and returns the id it held, if any. `pair()` needs this
    /// id to correlate the ceremony's outcome with the request(s) that preceded it on the
    /// `pairing_requests()` stream - it's not available any other way once cleared, since the
    /// live WinRT handles being dropped here are the only thing that knows it.
    ///
    /// If a deferral is still stashed (the ceremony ended without `respond_to_pairing_request`
    /// ever being called for it - e.g. WinRT's own authentication timeout fired before the
    /// extension answered), it's explicitly completed here rather than silently dropped.
    /// Dropping an incomplete `Deferral` leaves WinRT's side of the ceremony in an undefined
    /// state.
    fn clear_pending_pairing(&self) -> Option<PairingRequestId> {
        let pending = if let Ok(mut guard) = self.shared.pending_pairing.lock() {
            guard.take()
        } else {
            None
        };
        pending.map(|(id, _args, deferral)| {
            if let Err(err) = deferral.Complete() {
                debug!("clear_pending_pairing: deferral.Complete failed: {:?}", err);
            }
            id
        })
    }

    async fn write_inner(
        &self,
        characteristic: &Characteristic,
        data: &[u8],
        write_type: WriteType,
    ) -> Result<()> {
        let ble_characteristic =
            self.get_ble_characteristic(characteristic.service_uuid, characteristic.uuid, "write")?;
        ble_characteristic.write_value(data, write_type).await
    }

    async fn subscribe_inner(&self, characteristic: &Characteristic) -> Result<()> {
        let ble_characteristic = self.get_ble_characteristic(
            characteristic.service_uuid,
            characteristic.uuid,
            "subscribe",
        )?;
        let notifications_sender = self.notifications_sender().clone();
        let uuid = characteristic.uuid;
        let service_uuid = characteristic.service_uuid;
        ble_characteristic
            .subscribe(Box::new(move |value| {
                let notification = ValueNotification {
                    uuid,
                    service_uuid,
                    value,
                };
                // Note: we ignore send errors here which may happen while there are no
                // receivers...
                let _ = notifications_sender.send(notification);
            }))
            .await
    }

    async fn read_inner(&self, characteristic: &Characteristic) -> Result<Vec<u8>> {
        let ble_characteristic =
            self.get_ble_characteristic(characteristic.service_uuid, characteristic.uuid, "read")?;
        ble_characteristic.read_value().await
    }

    async fn write_descriptor_inner(&self, descriptor: &Descriptor, data: &[u8]) -> Result<()> {
        let ble_characteristic = self.get_ble_characteristic(
            descriptor.service_uuid,
            descriptor.characteristic_uuid,
            "write",
        )?;
        let ble_descriptor = ble_characteristic
            .descriptors
            .get(&descriptor.uuid)
            .ok_or_else(|| Error::NotSupported("Descriptor not found for write".into()))?;
        ble_descriptor.write_value(data).await
    }

    async fn read_descriptor_inner(&self, descriptor: &Descriptor) -> Result<Vec<u8>> {
        let ble_characteristic = self.get_ble_characteristic(
            descriptor.service_uuid,
            descriptor.characteristic_uuid,
            "read",
        )?;
        let ble_descriptor = ble_characteristic
            .descriptors
            .get(&descriptor.uuid)
            .ok_or_else(|| Error::NotSupported("Descriptor not found for read".into()))?;
        ble_descriptor.read_value().await
    }
}

fn parse_service_data(data_type: u8, data: &[u8]) -> Option<(Uuid, Vec<u8>)> {
    match data_type {
        advertisement_data_type::SERVICE_DATA_16_BIT_UUID => {
            let (uuid_bytes, rest) = data.split_first_chunk::<2>()?;
            let uuid = uuid_from_u16(u16::from_le_bytes(*uuid_bytes));
            Some((uuid, rest.to_owned()))
        }
        advertisement_data_type::SERVICE_DATA_32_BIT_UUID => {
            let (uuid_bytes, rest) = data.split_first_chunk::<4>()?;
            let uuid = uuid_from_u32(u32::from_le_bytes(*uuid_bytes));
            Some((uuid, rest.to_owned()))
        }
        advertisement_data_type::SERVICE_DATA_128_BIT_UUID => {
            let (uuid_bytes, rest) = data.split_first_chunk::<16>()?;
            let uuid = Uuid::from_u128(u128::from_le_bytes(*uuid_bytes));
            Some((uuid, rest.to_owned()))
        }
        _ => None,
    }
}

impl Display for Peripheral {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        let connected = if self.shared.is_connected() {
            " connected"
        } else {
            ""
        };
        // The name is chosen by the device. Print it quoted and escaped so that it cannot break
        // up a log record or send control sequences to a terminal.
        write!(
            f,
            "{} {}{}",
            self.shared.address,
            self.shared
                .local_name
                .read()
                .unwrap()
                .as_ref()
                .map(|name| format!("{:?}", name))
                .unwrap_or_else(|| "(unknown)".to_string()),
            connected
        )
    }
}

impl Debug for Peripheral {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        let connected = if self.shared.is_connected() {
            " connected"
        } else {
            ""
        };
        let properties = self.derive_properties();
        let ble_services = self.shared.ble_services.read().unwrap();
        write!(
            f,
            "{} properties: {:?}, services: {:?} {}",
            self.shared.address, properties, ble_services, connected
        )
    }
}

// Windows BLE connection attempts can occasionally get stuck with the underlying WinRT
// IAsyncOperation never resolving (this is a known real-world Windows Bluetooth stack
// behavior, not specific to btleplug. Without a bound here, that hangs this call forever with
// no error ever reaching the caller. On timeout we deliberately do NOT attempt any cleanup
// (e.g. calling disconnect()) since the underlying operation may genuinely still be running;
// interfering with it could disrupt a connection that would otherwise still succeed, or a
// later reconnect attempt initiated by the caller. connection_status_changed will still
// fire and update connected/emit the right CentralEvent if/when the operation does resolve
// on its own, independent of this function having already given up and returned an error.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

#[async_trait]
impl ApiPeripheral for Peripheral {
    fn id(&self) -> PeripheralId {
        PeripheralId(self.shared.address)
    }

    /// Returns the address of the peripheral.
    fn address(&self) -> BDAddr {
        self.shared.address
    }

    /// Returns the currently negotiated mtu size
    fn mtu(&self) -> u16 {
        self.shared.mtu.load(Ordering::Relaxed)
    }

    /// Returns the set of properties associated with the peripheral. These may be updated over time
    /// as additional advertising reports are received.
    async fn properties(&self) -> Result<Option<PeripheralProperties>> {
        Ok(Some(self.derive_properties()))
    }

    fn services(&self) -> BTreeSet<Service> {
        self.shared
            .ble_services
            .read()
            .unwrap()
            .values()
            .map(|service| service.to_service())
            .collect()
    }

    /// Returns true iff we are currently connected to the device.
    async fn is_connected(&self) -> Result<bool> {
        Ok(self.shared.is_connected())
    }

    /// Creates a connection to the device. This is a synchronous operation; if this method returns
    /// Ok there has been successful connection. Note that peripherals allow only one connection at
    /// a time. Operations that attempt to communicate with a device will fail until it is connected.
    async fn connect(&self) -> Result<()> {
        let (attempt_id, mut disconnect_rx, attempt_link_lost, attempt_mtu) = {
            let mut device_guard = self.shared.device.lock().await;
            if let Some(d) = &*device_guard
                && matches!(d.is_connected().await, Ok(true))
            {
                self.shared.connection_state.lock().unwrap().connected = true;
                return Ok(());
            }

            // The previous connection was lost. Release its services, notification handlers,
            // and BLEDevice before starting over so they cannot outlive a failed or cancelled
            // reconnect attempt.
            self.shared.ble_services.write().unwrap().clear();
            let stale_device = device_guard.take();
            let (was_connected, attempt_id) = {
                let mut state = self.shared.connection_state.lock().unwrap();
                let was_connected = if stale_device.is_some() {
                    state.active_id = None;
                    std::mem::replace(&mut state.connected, false)
                } else {
                    false
                };
                (was_connected, state.allocate_attempt_id())
            };
            if stale_device.is_some() {
                self.shared.bump_link_lost();
            }
            drop(stale_device);
            if was_connected {
                self.emit_event(CentralEvent::DeviceDisconnected(self.shared.address.into()));
            }

            let disconnect_rx = self.shared.disconnect_gen.subscribe();
            (
                attempt_id,
                disconnect_rx,
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicU16::new(0)),
            )
        };

        let connection_status_changed = Box::new({
            let shared_clone = Arc::downgrade(&self.shared);
            let attempt_link_lost = attempt_link_lost.clone();
            move |is_connected| {
                if let Some(shared) = shared_clone.upgrade() {
                    shared.handle_connection_status_changed(
                        attempt_id,
                        &attempt_link_lost,
                        is_connected,
                    );
                }
            }
        });

        let max_pdu_size_changed = Box::new({
            let shared_clone = Arc::downgrade(&self.shared);
            let attempt_mtu = attempt_mtu.clone();
            move |mtu| {
                if let Some(shared) = shared_clone.upgrade() {
                    shared.handle_max_pdu_size_changed(attempt_id, &attempt_mtu, mtu);
                }
            }
        });

        let connecting = pin!(async {
            let device = BLEDevice::new(
                self.shared.address,
                connection_status_changed,
                max_pdu_size_changed,
            )
            .await?;

            match timeout(CONNECT_TIMEOUT, device.connect()).await {
                Ok(result) => result?,
                Err(_) => {
                    return Err(Error::Other(
                        format!(
                            "Timed out after {:?} waiting for the device to connect",
                            CONNECT_TIMEOUT
                        )
                        .into(),
                    ));
                }
            }
            Ok::<_, Error>(device)
        });
        let device = match select(pin!(disconnect_rx.changed()), connecting).await {
            Either::Left(_) => return Err(Error::NotConnected),
            Either::Right((device, _)) => device?,
        };

        let mut d = self.shared.device.lock().await;
        if !matches!(device.is_connected().await, Ok(true))
            || disconnect_rx.has_changed().unwrap_or(true)
        {
            drop(d);
            drop(device);
            return Err(Error::NotConnected);
        }

        // Query the system-cached device name (GAP name) and update local_name
        if let Ok(name) = device.name() {
            let name_str = name.to_string();
            if !name_str.is_empty() {
                let mut local_name_guard = self.shared.local_name.write().unwrap();
                *local_name_guard = Some(name_str);
            }
        }

        let mut pending_device = Some(device);
        let replaced_device =
            self.shared
                .try_activate_attempt(attempt_id, &attempt_link_lost, &attempt_mtu, || {
                    d.replace(pending_device.take().unwrap())
                });
        drop(d);
        drop(pending_device);
        match replaced_device {
            Ok(replaced) => {
                drop(replaced);
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    /// Terminates a connection to the device. This is a synchronous operation.
    async fn disconnect(&self) -> Result<()> {
        // Wake any in-flight connect() or discover_services() immediately so they drop
        // their attempt or release the device lock without waiting for pending GATT I/O.
        self.shared.bump_disconnect();
        self.shared.bump_link_lost();

        let mut device = self.shared.device.lock().await;
        // Bump again under the device lock to close the window where connect() or
        // discover_services() subscribed just before we acquired the lock.
        self.shared.bump_disconnect();
        self.shared.bump_link_lost();

        // We need to clear the services because if this device is re-connected,
        // the cached service objects will no longer be valid (they must be refreshed).
        // Cleared under the lock before dropping BLEDevice so discovery cannot leave
        // services behind on a disconnected peripheral.
        self.shared.ble_services.write().unwrap().clear();
        {
            let mut state = self.shared.connection_state.lock().unwrap();
            state.active_id = None;
            state.connected = false;
        }
        *device = None;
        self.emit_event(CentralEvent::DeviceDisconnected(self.shared.address.into()));
        Ok(())
    }

    /// Discovers all characteristics for the device. This is a synchronous operation.
    async fn discover_services(&self) -> Result<()> {
        self.until_link_lost(self.discover_services_inner()).await
    }

    /// Write some data to the characteristic. Returns an error if the write couldn't be send or (in
    /// the case of a write-with-response) if the device returns an error.
    async fn write(
        &self,
        characteristic: &Characteristic,
        data: &[u8],
        write_type: WriteType,
    ) -> Result<()> {
        match self.write_inner(characteristic, data, write_type).await {
            Err(Error::PermissionDenied) => {
                self.ensure_paired().await?;
                self.write_inner(characteristic, data, write_type).await
            }
            other => other,
        }
    }

    /// Enables either notify or indicate (depending on support) for the specified characteristic.
    /// This is a synchronous call.
    async fn subscribe(&self, characteristic: &Characteristic) -> Result<()> {
        match self.subscribe_inner(characteristic).await {
            Err(Error::PermissionDenied) => {
                self.ensure_paired().await?;
                self.subscribe_inner(characteristic).await
            }
            other => other,
        }
    }

    /// Disables either notify or indicate (depending on support) for the specified characteristic.
    /// This is a synchronous call.
    async fn unsubscribe(&self, characteristic: &Characteristic) -> Result<()> {
        let ble_characteristic = self.get_ble_characteristic(
            characteristic.service_uuid,
            characteristic.uuid,
            "unsubscribe",
        )?;
        ble_characteristic.unsubscribe().await
    }

    async fn read(&self, characteristic: &Characteristic) -> Result<Vec<u8>> {
        match self.read_inner(characteristic).await {
            Err(Error::PermissionDenied) => {
                debug!("read: got PermissionDenied, calling ensure_paired then retrying");
                self.ensure_paired().await?;
                self.read_inner(characteristic).await
            }
            other => {
                if let Err(ref e) = other {
                    debug!(
                        "read: read_inner failed with non-PermissionDenied error: {:?}",
                        e
                    );
                }
                other
            }
        }
    }

    async fn notifications(&self) -> Result<Pin<Box<dyn Stream<Item = ValueNotification> + Send>>> {
        let receiver = self.notifications_sender().subscribe();
        Ok(stream_from_broadcast_receiver(receiver))
    }

    async fn write_descriptor(&self, descriptor: &Descriptor, data: &[u8]) -> Result<()> {
        match self.write_descriptor_inner(descriptor, data).await {
            Err(Error::PermissionDenied) => {
                self.ensure_paired().await?;
                self.write_descriptor_inner(descriptor, data).await
            }
            other => other,
        }
    }

    async fn read_descriptor(&self, descriptor: &Descriptor) -> Result<Vec<u8>> {
        match self.read_descriptor_inner(descriptor).await {
            Err(Error::PermissionDenied) => {
                self.ensure_paired().await?;
                self.read_descriptor_inner(descriptor).await
            }
            other => other,
        }
    }

    async fn read_rssi(&self) -> Result<i16> {
        self.shared
            .last_rssi
            .read()
            .unwrap()
            .ok_or(Error::NotConnected)
    }

    async fn connection_parameters(&self) -> Result<Option<ConnectionParameters>> {
        let device = self.shared.device.lock().await;
        match &*device {
            Some(device) => Ok(Some(device.get_connection_parameters()?)),
            None => Err(Error::NotConnected),
        }
    }

    async fn request_connection_parameters(&self, preset: ConnectionParameterPreset) -> Result<()> {
        let mut device = self.shared.device.lock().await;
        match &mut *device {
            Some(device) => device.request_connection_parameters(preset),
            None => Err(Error::NotConnected),
        }
    }

    async fn pairing_requests(&self) -> Result<Pin<Box<dyn Stream<Item = PairingEvent> + Send>>> {
        let receiver = self.shared.pairing_channel.subscribe();
        Ok(stream_from_broadcast_receiver(receiver))
    }

    async fn respond_to_pairing_request(
        &self,
        id: PairingRequestId,
        response: PairingResponse,
    ) -> Result<()> {
        let winrt_error = |e| Error::Other(format!("{:?}", e).into());

        let (args, deferral) = {
            let guard = self
                .shared
                .pending_pairing
                .lock()
                .map_err(|_| Error::Other("Pairing state lock poisoned".into()))?;
            let (stored_id, args, deferral) = guard
                .as_ref()
                .ok_or_else(|| Error::Other("No pending pairing request".into()))?;

            if *stored_id != id {
                return Err(Error::Other(
                    "Pairing request id does not match the currently pending request".into(),
                ));
            }

            (args.clone(), deferral.clone())
        };

        match response {
            PairingResponse::Accept => args.Accept().map_err(winrt_error)?,
            PairingResponse::Pin(pin) => args
                .AcceptWithPin(&HSTRING::from(pin))
                .map_err(winrt_error)?,
            // Leave the request un-accepted; completing the deferral without calling
            // Accept/AcceptWithPin causes Windows to treat this as a rejection.
            PairingResponse::Reject => {}
        }

        // Complete the deferral on a best-effort basis: log failures rather than propagating
        // them with `?`. If `Complete()` fails, Windows has very likely already resolved the
        // ceremony on its own (timeout, disconnect, OS-level cancellation), so there's nothing
        // left for the caller to retry - but `pending_pairing` still needs to be cleared below
        // either way, or this slot stays stuck holding a dead handle forever.
        if let Err(err) = deferral.Complete() {
            warn!(
                "respond_to_pairing_request: deferral.Complete failed: {:?}",
                err
            );
        }

        let mut guard = self
            .shared
            .pending_pairing
            .lock()
            .map_err(|_| Error::Other("Pairing state lock poisoned".into()))?;
        if guard
            .as_ref()
            .is_some_and(|(stored_id, _, _)| *stored_id == id)
        {
            *guard = None;
        }
        Ok(())
    }

    /// Builds the `PairingRequestedHandler` that funnels WinRT pairing-ceremony events into
    /// `pairing_requests()`/`respond_to_pairing_request()`.
    async fn pair(&self) -> Result<()> {
        let device_guard = self.shared.device.lock().await;
        let device = device_guard.as_ref().ok_or(Error::NotConnected)?;

        let handler = self.build_pairing_handler();
        let pair_result = device.start_pairing(handler).await;
        let cleared_id = self.clear_pending_pairing();

        match pair_result {
            Ok(status) => {
                // Report the outcome on pairing_requests() before translating it into this
                // function's Result<()>, so listeners learn the ceremony ended even when the
                // caller of `pair()` itself doesn't propagate the error onward.
                if let Some(id) = cleared_id {
                    let _ = self.shared.pairing_channel.send(PairingEvent::Outcome {
                        id,
                        status: errors::pairing_status_to_outcome(status),
                    });
                }
                errors::pairing_status_to_error(status)
            }
            // We never got as far as a WinRT pairing result (not connected, pairing not
            // supported for this device, etc.) - there's no DevicePairingResultStatus to
            // report, and nothing was ever added to pairing_requests() for this attempt, so
            // there's no PairingEvent::Outcome to send either.
            Err(err) => Err(err),
        }
    }
}

impl From<BDAddr> for PeripheralId {
    fn from(address: BDAddr) -> Self {
        PeripheralId(address)
    }
}

impl From<PeripheralId> for BDAddr {
    fn from(id: PeripheralId) -> Self {
        id.0
    }
}

#[cfg(test)]
mod tests;
