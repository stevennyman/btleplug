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

use std::time::Duration;

use crate::common::pending_query::wait_for_query;
use crate::{
    Error, Result,
    api::{BDAddr, PairingRequestKind},
    winrtble::errors,
};
use log::{debug, trace, warn};
use windows::{
    Devices::Bluetooth::{
        BluetoothCacheMode, BluetoothConnectionStatus, BluetoothLEDevice,
        BluetoothLEPreferredConnectionParameters, BluetoothLEPreferredConnectionParametersRequest,
        GenericAttributeProfile::{
            GattCharacteristic, GattCommunicationStatus, GattDescriptor, GattDeviceService,
            GattDeviceServicesResult, GattSession, GattSharingMode,
        },
    },
    Devices::Enumeration::{
        DeviceInformationCustomPairing, DevicePairingKinds, DevicePairingRequestedEventArgs,
        DevicePairingResultStatus,
    },
    Foundation::{Deferral, TypedEventHandler},
};

/// Per-operation timeout for service opening and both discovery attempts.
/// Some Windows BLE drivers hang indefinitely on uncached requests (see #325).
const GATT_CACHE_TIMEOUT: Duration = Duration::from_secs(5);

async fn wait_for_gatt<T: windows::core::RuntimeType + 'static>(
    operation: windows_future::IAsyncOperation<T>,
) -> std::result::Result<windows::core::Result<T>, tokio::time::error::Elapsed> {
    wait_for_query(
        GATT_CACHE_TIMEOUT,
        operation.clone().into_future(),
        move || {
            if let Err(error) = operation.Cancel() {
                debug!("Failed to cancel GATT query: {error:?}");
            }
        },
    )
    .await
}

pub type ConnectedEventHandler = Box<dyn Fn(bool) + Send>;
pub type MaxPduSizeChangedEventHandler = Box<dyn Fn(u16) + Send>;

/// Called whenever Windows fires a `PairingRequested` event during an in-progress pairing
/// ceremony. The handler must stash the `DevicePairingRequestedEventArgs`/`Deferral` somewhere
/// it can be retrieved later (see `Shared::pending_pairing` in `winrtble/peripheral.rs`) - they
/// can't be reconstructed from a plain enum value, and `Accept`/`AcceptWithPin` must be called
/// on this exact `args` instance before completing the deferral.
pub type PairingRequestedHandler =
    Box<dyn Fn(PairingRequestKind, DevicePairingRequestedEventArgs, Deferral) + Send>;

pub struct BLEDevice {
    device: BluetoothLEDevice,
    gatt_session: GattSession,
    connection_token: i64,
    pdu_change_token: i64,
    services: Vec<GattDeviceService>,
    /// Service objects of earlier discoveries on this connection. Cached characteristics may
    /// still belong to them, so Drop must close them as well.
    replaced_services: Vec<GattDeviceService>,
    preferred_parameters_request: Option<BluetoothLEPreferredConnectionParametersRequest>,
}

impl BLEDevice {
    pub async fn new(
        address: BDAddr,
        connection_status_changed: ConnectedEventHandler,
        max_pdu_size_changed: MaxPduSizeChangedEventHandler,
    ) -> Result<Self> {
        let async_op = BluetoothLEDevice::FromBluetoothAddressAsync(address.into())
            .map_err(|_| Error::DeviceNotFound)?;
        let device = async_op.await.map_err(|_| Error::DeviceNotFound)?;

        let async_op = GattSession::FromDeviceIdAsync(&device.BluetoothDeviceId()?)
            .map_err(|_| Error::DeviceNotFound)?;
        let gatt_session = async_op.await.map_err(|_| Error::DeviceNotFound)?;

        let connection_status_handler =
            TypedEventHandler::<BluetoothLEDevice, _>::new(move |sender, _| {
                if let Some(sender) = sender.as_ref() {
                    let is_connected = sender.ConnectionStatus().ok()
                        == Some(BluetoothConnectionStatus::Connected);
                    connection_status_changed(is_connected);
                    trace!("state {:?}", sender.ConnectionStatus());
                }
                Ok(())
            });
        let connection_token = device
            .ConnectionStatusChanged(&connection_status_handler)
            .map_err(|_| Error::Other("Could not add connection status handler".into()))?;

        if let Ok(mtu) = gatt_session.MaxPduSize() {
            max_pdu_size_changed(mtu);
        }
        let max_pdu_size_changed_handler =
            TypedEventHandler::<GattSession, _>::new(move |sender, _| {
                if let Some(sender) = sender.as_ref()
                    && let Ok(mtu) = sender.MaxPduSize()
                {
                    max_pdu_size_changed(mtu);
                }
                Ok(())
            });
        let pdu_change_token = gatt_session
            .MaxPduSizeChanged(&max_pdu_size_changed_handler)
            .map_err(|_| Error::Other("Could not add max pdu size changed handler".into()))?;

        Ok(BLEDevice {
            device,
            gatt_session,
            connection_token,
            pdu_change_token,
            services: vec![],
            replaced_services: vec![],
            preferred_parameters_request: None,
        })
    }

    async fn get_gatt_services(
        &self,
        cache_mode: BluetoothCacheMode,
    ) -> Result<GattDeviceServicesResult> {
        let winrt_error = |e| Error::Other(format!("{:?}", e).into());
        let async_op = self
            .device
            .GetGattServicesWithCacheModeAsync(cache_mode)
            .map_err(winrt_error)?;
        let service_result = async_op.await.map_err(winrt_error)?;
        Ok(service_result)
    }

    pub fn name(&self) -> windows::core::Result<windows::core::HSTRING> {
        self.device.Name()
    }

    pub async fn connect(&self) -> Result<()> {
        if self.is_connected().await? {
            return Ok(());
        }

        let service_result = self.get_gatt_services(BluetoothCacheMode::Uncached).await?;
        let status = service_result.Status().map_err(|_| Error::DeviceNotFound)?;
        errors::check_gatt("connect", &status)
    }

    pub(crate) async fn is_connected(&self) -> Result<bool> {
        let winrt_error = |e| Error::Other(format!("{:?}", e).into());
        let status = self.device.ConnectionStatus().map_err(winrt_error)?;

        Ok(status == BluetoothConnectionStatus::Connected)
    }

    pub async fn get_characteristics(
        service: &GattDeviceService,
    ) -> Result<Vec<GattCharacteristic>> {
        // Some services refuse characteristic discovery (AccessDenied) until they have been
        // opened. Opening shared doesn't stop other apps using the service, and if it fails
        // discovery is still tried as before.
        match service.OpenAsync(GattSharingMode::SharedReadAndWrite) {
            Ok(op) => match wait_for_gatt(op).await {
                Ok(Ok(status)) => trace!("service open status {:?}", status),
                Ok(Err(e)) => debug!("service open failed {:?}", e),
                Err(_) => warn!("service open timed out, continuing with characteristic discovery"),
            },
            Err(e) => debug!("service open failed {:?}", e),
        }
        let async_result = match wait_for_gatt(
            service.GetCharacteristicsWithCacheModeAsync(BluetoothCacheMode::Uncached)?,
        )
        .await
        {
            Ok(result) => result?,
            Err(_) => {
                warn!("Uncached characteristic discovery timed out, falling back to cached mode");
                wait_for_gatt(
                    service.GetCharacteristicsWithCacheModeAsync(BluetoothCacheMode::Cached)?,
                )
                .await
                .map_err(|_| Error::TimedOut(GATT_CACHE_TIMEOUT))??
            }
        };

        match async_result.Status() {
            Ok(GattCommunicationStatus::Success) => {
                let results = async_result.Characteristics()?;
                debug!("characteristics {:?}", results.Size());
                Ok(results.into_iter().collect())
            }
            Ok(GattCommunicationStatus::ProtocolError) => Err(Error::Other(
                format!(
                    "get_characteristics for {:?} encountered a protocol error",
                    service
                )
                .into(),
            )),
            Ok(GattCommunicationStatus::Unreachable) => Err(Error::NotConnected),
            Ok(status) => {
                debug!("characteristic read failed due to {:?}", status);
                Ok(vec![])
            }
            Err(e) => Err(Error::Other(
                format!("get_characteristics for {:?} failed: {:?}", service, e).into(),
            )),
        }
    }

    pub async fn get_characteristic_descriptors(
        characteristic: &GattCharacteristic,
    ) -> Result<Vec<GattDescriptor>> {
        let async_result = match wait_for_gatt(
            characteristic.GetDescriptorsWithCacheModeAsync(BluetoothCacheMode::Uncached)?,
        )
        .await
        {
            Ok(result) => result?,
            Err(_) => {
                warn!("Uncached descriptor discovery timed out, falling back to cached mode");
                wait_for_gatt(
                    characteristic.GetDescriptorsWithCacheModeAsync(BluetoothCacheMode::Cached)?,
                )
                .await
                .map_err(|_| Error::TimedOut(GATT_CACHE_TIMEOUT))??
            }
        };
        match async_result.Status() {
            Ok(GattCommunicationStatus::Success) => {
                let results = async_result.Descriptors()?;
                debug!("descriptors {:?}", results.Size());
                Ok(results.into_iter().collect())
            }
            Ok(GattCommunicationStatus::Unreachable) => Err(Error::NotConnected),
            status => Err(Error::Other(
                format!(
                    "get_characteristic_descriptors for {:?} failed: {:?}",
                    characteristic, status
                )
                .into(),
            )),
        }
    }

    pub fn get_connection_parameters(&self) -> Result<crate::api::ConnectionParameters> {
        let winrt_error = |e| Error::Other(format!("{:?}", e).into());
        let params = self.device.GetConnectionParameters().map_err(winrt_error)?;
        // ConnectionInterval is in units of 1.25ms, convert to microseconds
        let interval_us = (params.ConnectionInterval().map_err(winrt_error)? as u32) * 1250;
        let latency = params.ConnectionLatency().map_err(winrt_error)?;
        // LinkTimeout is in units of 10ms, convert to microseconds
        let supervision_timeout_us = (params.LinkTimeout().map_err(winrt_error)? as u32) * 10_000;
        Ok(crate::api::ConnectionParameters {
            interval_us,
            latency,
            supervision_timeout_us,
        })
    }

    pub fn request_connection_parameters(
        &mut self,
        preset: crate::api::ConnectionParameterPreset,
    ) -> Result<()> {
        let winrt_error = |e| Error::Other(format!("{:?}", e).into());
        let params = match preset {
            crate::api::ConnectionParameterPreset::Balanced => {
                BluetoothLEPreferredConnectionParameters::Balanced()
            }
            crate::api::ConnectionParameterPreset::ThroughputOptimized => {
                BluetoothLEPreferredConnectionParameters::ThroughputOptimized()
            }
            crate::api::ConnectionParameterPreset::PowerOptimized => {
                BluetoothLEPreferredConnectionParameters::PowerOptimized()
            }
        }
        .map_err(winrt_error)?;
        let result = self
            .device
            .RequestPreferredConnectionParameters(&params)
            .map_err(winrt_error)?;
        let status = result.Status().map_err(winrt_error)?;
        // BluetoothLEPreferredConnectionParametersRequestStatus:
        //   Unspecified = 0, Success = 1, DeviceNotAvailable = 2, AccessDenied = 3
        match status.0 {
            1 => {
                if let Some(previous) = self.preferred_parameters_request.replace(result) {
                    let _ = previous.Close();
                }
                Ok(())
            }
            2 | 3 => Err(Error::NotSupported(format!(
                "request_connection_parameters not supported (status {:?})",
                status
            ))),
            _ => Err(Error::Other(
                format!(
                    "RequestPreferredConnectionParameters failed with status {:?}",
                    status
                )
                .into(),
            )),
        }
    }

    pub async fn discover_services(&mut self) -> Result<&[GattDeviceService]> {
        let winrt_error = |e| Error::Other(format!("{:?}", e).into());
        let service_result = self.get_gatt_services(BluetoothCacheMode::Cached).await?;
        let status = service_result.Status().map_err(winrt_error)?;
        if status == GattCommunicationStatus::Success {
            // We need to convert the IVectorView to a Vec, because IVectorView is not Send and so
            // can't be help past the await point below.
            let services: Vec<_> = service_result
                .Services()
                .map_err(winrt_error)?
                .into_iter()
                .collect();
            self.replaced_services.append(&mut self.services);
            self.services = services;
            debug!("services {:?}", self.services.len());
        } else {
            // Do not turn an unreachable/protocol failure into an empty service
            // list and a misleading "missing characteristic" error in callers.
            errors::check_gatt("discover services", &status)?;
        }
        Ok(self.services.as_slice())
    }

    /// Pairs with the device if it isn't already paired. `on_pairing_requested` is invoked
    /// (possibly multiple times, once per ceremony step) whenever Windows needs the application
    /// to confirm a PIN or otherwise acknowledge the pairing request. This call doesn't return
    /// until the ceremony completes one way or another - successfully, rejected, or timed out -
    /// since the corresponding `PairAsync` WinRT call doesn't resolve until then.
    ///
    /// Returns the raw [`DevicePairingResultStatus`] from WinRT rather than folding it into an
    /// `Err` itself; the caller (`Peripheral::pair` in `winrtble/peripheral.rs`) is responsible
    /// for both mapping it to a [`crate::Error`] via [`errors::pairing_status_to_error`] *and*
    /// reporting it on the `pairing_requests()` stream, correlated to the request id that's only
    /// known to the caller (it's tracked alongside the live WinRT pairing handles, not visible
    /// from here). An `Err` from this function means we never got as far as a WinRT pairing
    /// result at all (e.g. not connected, or pairing unsupported for this device).
    pub async fn start_pairing(
        &self,
        on_pairing_requested: PairingRequestedHandler,
    ) -> Result<DevicePairingResultStatus> {
        let winrt_error = |e| Error::Other(format!("{:?}", e).into());

        let device_information = self.device.DeviceInformation().map_err(winrt_error)?;
        let pairing = device_information.Pairing().map_err(winrt_error)?;

        let is_paired = pairing.IsPaired().unwrap_or(false);
        let can_pair = pairing.CanPair().unwrap_or(true);
        debug!("start_pairing: IsPaired={} CanPair={}", is_paired, can_pair);

        if is_paired {
            debug!("start_pairing: already paired, nothing to do");
            return Ok(DevicePairingResultStatus::AlreadyPaired);
        }

        if !can_pair {
            return Err(Error::NotSupported(
                "Device cannot be paired from this connection; pair it via Windows Settings \
                 (Settings > Bluetooth & devices) first, then retry"
                    .to_string(),
            ));
        }

        let custom_pairing = pairing.Custom().map_err(winrt_error)?;

        debug!("start_pairing: obtained custom pairing object");

        let pairing_requested_token =
            register_pairing_requested_handler(&custom_pairing, on_pairing_requested)
                .map_err(winrt_error)?;

        debug!("start_pairing: registered PairingRequested handler");

        let kinds = DevicePairingKinds::ConfirmOnly
            | DevicePairingKinds::ProvidePin
            | DevicePairingKinds::DisplayPin
            | DevicePairingKinds::ConfirmPinMatch;

        debug!("start_pairing: calling PairAsync(kinds={:?})", kinds);

        let pair_result = custom_pairing
            .PairAsync(kinds)
            .map_err(winrt_error)?
            .await
            .map_err(winrt_error)?;

        let status = pair_result.Status().map_err(winrt_error)?;

        debug!("start_pairing: PairAsync returned {:?}", status);

        debug!(
            "start_pairing: after pair IsPaired={} CanPair={}",
            pairing.IsPaired().unwrap_or(false),
            pairing.CanPair().unwrap_or(false),
        );

        if let Err(err) = custom_pairing.RemovePairingRequested(pairing_requested_token) {
            debug!("start_pairing: RemovePairingRequested failed: {:?}", err);
        }

        Ok(status)
    }
}

fn register_pairing_requested_handler(
    custom_pairing: &DeviceInformationCustomPairing,
    on_pairing_requested: PairingRequestedHandler,
) -> windows::core::Result<i64> {
    let pairing_requested_handler = TypedEventHandler::<
        DeviceInformationCustomPairing,
        DevicePairingRequestedEventArgs,
    >::new(move |_, args| {
        if let Some(args) = args.as_ref() {
            let deferral = args.GetDeferral()?;
            let kind = match args.PairingKind() {
                Ok(DevicePairingKinds::DisplayPin) => PairingRequestKind::DisplayPin(
                    args.Pin().map(|pin| pin.to_string()).unwrap_or_default(),
                ),
                Ok(DevicePairingKinds::ConfirmPinMatch) => PairingRequestKind::ConfirmPinMatch(
                    args.Pin().map(|pin| pin.to_string()).unwrap_or_default(),
                ),
                Ok(DevicePairingKinds::ProvidePin) => PairingRequestKind::ProvidePin,
                // ConfirmOnly, and anything we don't explicitly recognize, is treated as
                // a plain yes/no confirmation.
                _ => PairingRequestKind::ConfirmOnly,
            };

            debug!("PairingRequested fired");

            debug!("PairingRequested kind: {:?}", args.PairingKind()?);

            let pin = args.Pin()?;
            if !pin.is_empty() {
                debug!("PairingRequested pin: {}", pin);
            }

            on_pairing_requested(kind, args.clone(), deferral);
        }
        Ok(())
    });

    // TypedEventHandler wraps a raw COM pointer and is not Send. Keep it inside this synchronous
    // helper so it cannot be captured by the async state machine in `start_pairing`.
    custom_pairing.PairingRequested(&pairing_requested_handler)
}

impl Drop for BLEDevice {
    fn drop(&mut self) {
        if let Some(request) = self.preferred_parameters_request.take() {
            let _ = request.Close();
        }
        let result = self
            .gatt_session
            .RemoveMaxPduSizeChanged(self.pdu_change_token);
        if let Err(err) = result {
            debug!("Drop: remove_max_pdu_size_changed {:?}", err);
        }

        let result = self
            .device
            .RemoveConnectionStatusChanged(self.connection_token);
        if let Err(err) = result {
            debug!("Drop:remove_connection_status_changed {:?}", err);
        }

        for service in self.services.iter().chain(&self.replaced_services) {
            if let Err(err) = service.Close() {
                debug!("Drop:remove_gatt_Service {:?}", err);
            }
        }

        let result = self.device.Close();
        if let Err(err) = result {
            debug!("Drop:close {:?}", err);
        }
    }
}
