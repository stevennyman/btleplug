//! macOS system sleep notifications for the CoreBluetooth backend.
//!
//! IOKit delivers power notifications on a run loop, so this listener owns a
//! small dedicated thread. The callback asks the CoreBluetooth thread to
//! disconnect its active peripherals and waits for completion before allowing
//! sleep to continue.

use super::internal::CoreBluetoothMessage;
use futures::{SinkExt, channel::mpsc::Sender};
use log::{error, warn};
use std::{
    ffi::{c_long, c_void},
    ptr,
    sync::mpsc,
    thread::{self, JoinHandle},
    time::Duration,
};

const K_IO_MESSAGE_CAN_SYSTEM_SLEEP: u32 = 0xE0000270;
const K_IO_MESSAGE_SYSTEM_WILL_SLEEP: u32 = 0xE0000280;
const SLEEP_DISCONNECT_TIMEOUT: Duration = Duration::from_secs(5);

type IoObject = u32;
type IoConnect = u32;
type IoService = u32;
type IoReturn = i32;
type IoNotificationPort = *mut c_void;
type CfRunLoop = *mut c_void;

#[link(name = "IOKit", kind = "framework")]
unsafe extern "C" {
    fn IORegisterForSystemPower(
        refcon: *mut c_void,
        notification_port: *mut IoNotificationPort,
        callback: unsafe extern "C" fn(*mut c_void, IoService, u32, *mut c_void),
        notifier: *mut IoObject,
    ) -> IoConnect;
    fn IODeregisterForSystemPower(notifier: *mut IoObject) -> IoReturn;
    fn IONotificationPortGetRunLoopSource(notification_port: IoNotificationPort) -> *mut c_void;
    fn IONotificationPortDestroy(notification_port: IoNotificationPort);
    fn IOAllowPowerChange(root_port: IoConnect, notification_id: c_long) -> IoReturn;
    fn IOServiceClose(connection: IoConnect) -> IoReturn;
}

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    static kCFRunLoopDefaultMode: *const c_void;
    fn CFRunLoopGetCurrent() -> CfRunLoop;
    fn CFRunLoopAddSource(run_loop: CfRunLoop, source: *mut c_void, mode: *const c_void);
    fn CFRunLoopRun();
    fn CFRunLoopStop(run_loop: CfRunLoop);
    fn CFRunLoopWakeUp(run_loop: CfRunLoop);
}

struct CallbackContext {
    message_sender: Sender<CoreBluetoothMessage>,
    root_port: IoConnect,
}

/// Owns the IOKit listener thread for one CoreBluetooth adapter.
pub(super) struct PowerNotificationListener {
    run_loop: usize,
    thread: Option<JoinHandle<()>>,
}

impl PowerNotificationListener {
    pub(super) fn start(message_sender: Sender<CoreBluetoothMessage>) -> Option<Self> {
        let (ready_sender, ready_receiver) = mpsc::sync_channel(1);
        let listener_thread = match thread::Builder::new()
            .name("btleplug-power-notifications".to_string())
            .spawn(move || {
                let mut notification_port = ptr::null_mut();
                let mut notifier = 0;
                let mut context = CallbackContext {
                    message_sender,
                    root_port: 0,
                };
                let root_port = unsafe {
                    IORegisterForSystemPower(
                        &mut context as *mut CallbackContext as *mut c_void,
                        &mut notification_port,
                        power_callback,
                        &mut notifier,
                    )
                };
                if root_port == 0 || notification_port.is_null() {
                    let _ = ready_sender.send(Err("IORegisterForSystemPower failed"));
                    cleanup(root_port, notification_port, &mut notifier);
                    return;
                }
                context.root_port = root_port;

                let run_loop = unsafe { CFRunLoopGetCurrent() };
                let source = unsafe { IONotificationPortGetRunLoopSource(notification_port) };
                if source.is_null() || run_loop.is_null() {
                    let _ = ready_sender.send(Err("IOKit notification run loop setup failed"));
                    cleanup(root_port, notification_port, &mut notifier);
                    return;
                }
                unsafe {
                    CFRunLoopAddSource(run_loop, source, kCFRunLoopDefaultMode);
                }
                if ready_sender.send(Ok(run_loop as usize)).is_err() {
                    unsafe { CFRunLoopStop(run_loop) };
                } else {
                    unsafe { CFRunLoopRun() };
                }
                cleanup(root_port, notification_port, &mut notifier);
            }) {
            Ok(thread) => thread,
            Err(err) => {
                error!("Failed to start IOKit power notification thread: {err}");
                return None;
            }
        };

        match ready_receiver.recv() {
            Ok(Ok(run_loop)) => Some(Self {
                run_loop,
                thread: Some(listener_thread),
            }),
            Ok(Err(err)) => {
                error!("Failed to register IOKit power notifications: {err}");
                let _ = listener_thread.join();
                None
            }
            Err(err) => {
                error!("IOKit power notification thread exited during startup: {err}");
                let _ = listener_thread.join();
                None
            }
        }
    }
}

impl Drop for PowerNotificationListener {
    fn drop(&mut self) {
        let run_loop = self.run_loop as CfRunLoop;
        unsafe {
            CFRunLoopStop(run_loop);
            CFRunLoopWakeUp(run_loop);
        }
        if let Some(listener_thread) = self.thread.take() {
            if listener_thread.join().is_err() {
                error!("IOKit power notification thread panicked");
            }
        }
    }
}

unsafe extern "C" fn power_callback(
    refcon: *mut c_void,
    _service: IoService,
    message_type: u32,
    message_argument: *mut c_void,
) {
    if refcon.is_null() {
        return;
    }
    let context = unsafe { &mut *(refcon as *mut CallbackContext) };
    match message_type {
        K_IO_MESSAGE_CAN_SYSTEM_SLEEP => {
            // This notification is only a cancellable sleep check. Acknowledge
            // it without disconnecting; the definitive will-sleep event follows.
            unsafe { IOAllowPowerChange(context.root_port, message_argument as c_long) };
        }
        K_IO_MESSAGE_SYSTEM_WILL_SLEEP => {
            let (ack_sender, ack_receiver) = mpsc::channel();
            let queued = futures::executor::block_on(
                context
                    .message_sender
                    .send(CoreBluetoothMessage::PrepareForSleep { ack: ack_sender }),
            );
            match queued {
                Ok(()) => {
                    if ack_receiver.recv_timeout(SLEEP_DISCONNECT_TIMEOUT).is_err() {
                        warn!(
                            "Timed out waiting for CoreBluetooth peripherals to disconnect before sleep"
                        );
                    }
                }
                Err(err) => {
                    warn!("Could not queue CoreBluetooth sleep preparation: {err}");
                }
            }
            let result =
                unsafe { IOAllowPowerChange(context.root_port, message_argument as c_long) };
            if result != 0 {
                error!("IOAllowPowerChange failed with IOReturn {result}");
            }
        }
        _ => {}
    }
}

fn cleanup(root_port: IoConnect, notification_port: IoNotificationPort, notifier: *mut IoObject) {
    if !notifier.is_null() && unsafe { *notifier } != 0 {
        unsafe { IODeregisterForSystemPower(notifier) };
    }
    if !notification_port.is_null() {
        unsafe { IONotificationPortDestroy(notification_port) };
    }
    if root_port != 0 {
        unsafe { IOServiceClose(root_port) };
    }
}
