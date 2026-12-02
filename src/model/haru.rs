use std::cell::RefCell;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::path::Path;
use std::ptr::{NonNull, null_mut};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;
use libloading::Library;
use tokio::sync::{OwnedSemaphorePermit, oneshot};

use crate::config::{AppConfig, HaruConfig};
use crate::error::AppError;
use crate::metrics::Metrics;
use crate::model::{ModelEvent, ProviderCommand, VoiceModelHandle, provider_channels};
use crate::protocol::{SessionSpec, TranscriptRole};

pub(crate) const Q4_K_BYTES: u64 = 4_522_673_920;
pub(crate) const MAX_SESSION_SECONDS: u64 = 600;
type Raw = *mut c_void;
type OnFrame = unsafe extern "C" fn(*const f32, usize, *const c_char, Raw) -> c_int;
type Free = unsafe extern "C" fn(Raw);

macro_rules! speech_api {
    ($($function:ident: fn($($parameter:ty),*) $(-> $result:ty)?),+ $(,)?) => {
        struct SpeechApi {
            $($function: unsafe extern "C" fn($($parameter),*) $(-> $result)?,)+
            _library: Library,
        }

        impl SpeechApi {
            fn open(path: &Path) -> Result<Self, AppError> {
                // The operator supplies the speech.cpp library. The signatures
                // below are from speech.h for the 4.x C ABI.
                let library = unsafe { Library::new(path) }
                    .map_err(|error| AppError::Provider(format!("cannot load speech.cpp: {error}")))?;
                let api = unsafe {
                    Self {
                        $($function: *library.get(stringify!($function).as_bytes())
                            .map_err(|error| AppError::Provider(format!("invalid speech.cpp ABI: {error}")))?,)+
                        _library: library,
                    }
                };
                if unsafe { (api.speech_api_version_major)() != 4 || (api.speech_api_version_minor)() < 2 } {
                    return Err(AppError::Provider("speech.cpp ABI 4.2 or newer within major 4 is required".to_owned()));
                }
                Ok(api)
            }
        }
    };
}

speech_api!(
    speech_api_version_major: fn() -> c_int,
    speech_api_version_minor: fn() -> c_int,
    speech_last_error: fn() -> *const c_char,
    speech_load_params_new: fn(*mut Raw) -> c_int,
    speech_load_params_free: fn(Raw),
    speech_load_params_set_device: fn(Raw, *const c_char) -> c_int,
    speech_load_params_set_warmup: fn(Raw, c_int) -> c_int,
    speech_model_load: fn(*const c_char, Raw, *mut Raw) -> c_int,
    speech_model_free: fn(Raw),
    speech_model_get_info: fn(Raw, *mut Raw) -> c_int,
    speech_model_info_free: fn(Raw),
    speech_model_info_device: fn(Raw) -> *const c_char,
    speech_request_new: fn(Raw, *mut Raw) -> c_int,
    speech_request_free: fn(Raw),
    speech_option_from_name: fn(*const c_char, *mut c_int) -> c_int,
    speech_request_set_string: fn(Raw, c_int, *const c_char) -> c_int,
    speech_request_set_float: fn(Raw, c_int, f64) -> c_int,
    speech_request_set_bool: fn(Raw, c_int, c_int) -> c_int,
    speech_dialogue_start: fn(Raw, c_int, OnFrame, Raw, *mut Raw) -> c_int,
    speech_dialogue_push: fn(Raw, *const f32, usize) -> c_int,
    speech_dialogue_free: fn(Raw),
);

impl SpeechApi {
    fn check(&self, status: c_int, operation: &str) -> Result<(), AppError> {
        if status == 0 {
            return Ok(());
        }
        let error = unsafe { (self.speech_last_error)() };
        let detail = if error.is_null() {
            "unknown error".into()
        } else {
            // Error text is thread-local and read before the next native call.
            unsafe { CStr::from_ptr(error) }.to_string_lossy()
        };
        Err(AppError::Provider(format!(
            "Haru {operation}: {detail} ({status})"
        )))
    }

    fn option(&self, name: &CStr) -> Result<c_int, AppError> {
        let mut option = 0;
        self.check(
            unsafe { (self.speech_option_from_name)(name.as_ptr(), &mut option) },
            "resolve option",
        )?;
        Ok(option)
    }
}

struct NativeHandle {
    ptr: NonNull<c_void>,
    free: Free,
}

impl NativeHandle {
    fn new(
        api: &SpeechApi,
        name: &str,
        free: Free,
        create: impl FnOnce(*mut Raw) -> c_int,
    ) -> Result<Self, AppError> {
        let mut ptr = null_mut();
        let status = create(&mut ptr);
        let handle = NonNull::new(ptr).map(|ptr| Self { ptr, free });
        api.check(status, name)?;
        handle.ok_or_else(|| AppError::Provider(format!("Haru {name} returned a null handle")))
    }

    fn as_ptr(&self) -> Raw {
        self.ptr.as_ptr()
    }
}

impl Drop for NativeHandle {
    fn drop(&mut self) {
        unsafe { (self.free)(self.as_ptr()) };
    }
}

struct NativeModel {
    // The handle must be freed before the library is unloaded.
    model: NativeHandle,
    api: SpeechApi,
}

// speech.h permits a model to accept requests from different threads. The
// runtime mutex serializes all access and each dialogue stays on one thread.
unsafe impl Send for NativeModel {}

impl NativeModel {
    fn load(config: &HaruConfig) -> Result<Self, AppError> {
        let started = Instant::now();
        let api = SpeechApi::open(&config.library)?;
        let path = config
            .model
            .to_str()
            .ok_or_else(|| AppError::Provider("Haru model path must be UTF-8".to_owned()))?;
        let path = c_string(path)?;
        let device = c_string(&config.device)?;
        let params = NativeHandle::new(
            &api,
            "create load parameters",
            api.speech_load_params_free,
            |out| unsafe { (api.speech_load_params_new)(out) },
        )?;
        api.check(
            unsafe { (api.speech_load_params_set_device)(params.as_ptr(), device.as_ptr()) },
            "select device",
        )?;
        api.check(
            unsafe { (api.speech_load_params_set_warmup)(params.as_ptr(), 1) },
            "enable warm-up",
        )?;
        let model = NativeHandle::new(
            &api,
            "load Q4_K model",
            api.speech_model_free,
            |out| unsafe { (api.speech_model_load)(path.as_ptr(), params.as_ptr(), out) },
        )?;
        let info = NativeHandle::new(
            &api,
            "read model info",
            api.speech_model_info_free,
            |out| unsafe { (api.speech_model_get_info)(model.as_ptr(), out) },
        )?;
        let name = unsafe { (api.speech_model_info_device)(info.as_ptr()) };
        if !name.is_null() {
            tracing::info!(
                device = %unsafe { CStr::from_ptr(name) }.to_string_lossy(),
                load_ms = started.elapsed().as_millis(),
                "Haru Q4_K loaded in the voice backend"
            );
        }
        drop(info);
        drop(params);
        Ok(Self { model, api })
    }

    fn start(
        &self,
        spec: &SessionSpec,
        max_seconds: f64,
        frames: &RefCell<Vec<Frame>>,
    ) -> Result<NativeHandle, AppError> {
        let api = &self.api;
        let request = NativeHandle::new(
            api,
            "create request",
            api.speech_request_free,
            |out| unsafe { (api.speech_request_new)(self.model.as_ptr(), out) },
        )?;
        let language = spec.language.as_deref().unwrap_or("en");
        let language = language
            .split('-')
            .next()
            .unwrap_or("en")
            .to_ascii_lowercase();
        let persona = spec
            .instructions
            .as_deref()
            .unwrap_or("A friendly, concise conversation partner.");
        for (name, value) in [
            (c"language", language.as_str()),
            (c"name", "Haru"),
            (c"persona", persona),
        ] {
            let option = api.option(name)?;
            let value = c_string(value)?;
            api.check(
                unsafe {
                    (api.speech_request_set_string)(request.as_ptr(), option, value.as_ptr())
                },
                "set character option",
            )?;
        }
        let max_seconds_option = api.option(c"max_seconds")?;
        api.check(
            unsafe {
                (api.speech_request_set_float)(request.as_ptr(), max_seconds_option, max_seconds)
            },
            "set session duration",
        )?;
        let speak_first = api.option(c"speak_first")?;
        api.check(
            unsafe { (api.speech_request_set_bool)(request.as_ptr(), speak_first, 0) },
            "disable opening speech",
        )?;
        NativeHandle::new(
            api,
            "start dialogue",
            api.speech_dialogue_free,
            |out| unsafe {
                (api.speech_dialogue_start)(
                    request.as_ptr(),
                    spec.audio.input_sample_rate as c_int,
                    on_frame,
                    std::ptr::from_ref(frames).cast_mut().cast(),
                    out,
                )
            },
        )
    }
}

fn c_string(value: &str) -> Result<CString, AppError> {
    CString::new(value)
        .map_err(|_| AppError::BadRequest("Haru options cannot contain NUL".to_owned()))
}

struct Frame {
    pcm: Bytes,
    text: String,
}

unsafe extern "C" fn on_frame(
    samples: *const f32,
    count: usize,
    text: *const c_char,
    output: Raw,
) -> c_int {
    // speech.cpp invokes this synchronously during start/push with borrowed
    // audio and text. Copy both out before the callback returns.
    if samples.is_null() || count != 3200 || output.is_null() {
        return 1;
    }
    let samples = unsafe { std::slice::from_raw_parts(samples, count) };
    let pcm: Vec<u8> = samples
        .iter()
        .flat_map(|sample| ((sample * 32768.0) as i16).to_le_bytes())
        .collect();
    let text = if text.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(text) }
            .to_string_lossy()
            .into_owned()
    };
    unsafe { &*output.cast::<RefCell<Vec<Frame>>>() }
        .borrow_mut()
        .push(Frame {
            pcm: pcm.into(),
            text,
        });
    0
}

#[derive(Default)]
pub(crate) struct HaruRuntime {
    model: Mutex<Option<NativeModel>>,
}

impl HaruRuntime {
    pub(crate) async fn connect(
        self: &Arc<Self>,
        config: &AppConfig,
        spec: &SessionSpec,
        permit: OwnedSemaphorePermit,
        metrics: Arc<Metrics>,
    ) -> Result<VoiceModelHandle, AppError> {
        let settings = config
            .haru
            .clone()
            .ok_or_else(|| AppError::Unavailable("Haru native runtime is disabled".to_owned()))?;
        let channels = provider_channels(config);
        let frame_metrics = metrics.clone();
        let events = channels.event_tx;
        let mut controls = channels.control_rx;
        let mut audio = channels.audio_rx;
        let queue_depth = channels.queue_depth.clone();
        let spec = spec.clone();
        let session_seconds = config
            .limits
            .max_session_duration
            .as_secs_f64()
            .min(MAX_SESSION_SECONDS as f64);
        let runtime = self.clone();
        let tokio = tokio::runtime::Handle::current();
        let (started, ready) = oneshot::channel();
        let task = tokio::task::spawn_blocking(move || {
            let frames = RefCell::new(Vec::new());
            let mut cache = match runtime.model.try_lock() {
                Ok(cache) => cache,
                Err(_) => {
                    let _ = started.send(Err(AppError::Unavailable(
                        "Haru is already in use".to_owned(),
                    )));
                    return;
                }
            };
            if cache.is_none() {
                match NativeModel::load(&settings) {
                    Ok(model) => *cache = Some(model),
                    Err(error) => {
                        let _ = started.send(Err(error));
                        return;
                    }
                }
            }
            let model = cache.as_ref().expect("Haru was loaded");
            let dialogue = match model.start(&spec, session_seconds, &frames) {
                Ok(dialogue) => dialogue,
                Err(error) => {
                    let _ = started.send(Err(error));
                    return;
                }
            };
            // The prompt-only frame precedes microphone capture.
            frames.borrow_mut().clear();
            if started.send(Ok(())).is_err() || events.blocking_send(ModelEvent::Ready).is_err() {
                return;
            }
            let response_id = uuid::Uuid::new_v4().to_string();
            let mut streaming = false;
            let mut samples = Vec::new();
            loop {
                let chunk = tokio.block_on(async {
                    loop {
                        tokio::select! {
                            biased;
                            command = controls.recv() => {
                                if matches!(command, None | Some(ProviderCommand::Close)) {
                                    return None;
                                }
                            }
                            command = audio.recv() => return command,
                        }
                    }
                });
                let Some(ProviderCommand::Audio(chunk)) = chunk else {
                    return;
                };
                queue_depth.fetch_sub(1, Ordering::Relaxed);
                samples.clear();
                samples.extend(
                    chunk.pcm.chunks_exact(2).map(|sample| {
                        f32::from(i16::from_le_bytes([sample[0], sample[1]])) / 32768.0
                    }),
                );
                let inference_started = Instant::now();
                let status = unsafe {
                    (model.api.speech_dialogue_push)(
                        dialogue.as_ptr(),
                        samples.as_ptr(),
                        samples.len(),
                    )
                };
                if let Err(error) = model.api.check(status, "process audio") {
                    tracing::warn!(%error, "Haru dialogue stopped");
                    let _ = events.blocking_send(ModelEvent::Error {
                        code: "haru_dialogue".to_owned(),
                        message: "Haru dialogue stopped".to_owned(),
                        fatal: true,
                    });
                    return;
                }
                let mut frames = frames.borrow_mut();
                if !frames.is_empty() {
                    let elapsed = inference_started.elapsed().as_micros() as u64;
                    let per_frame = elapsed / frames.len() as u64;
                    for _ in &*frames {
                        frame_metrics.stage_latency("haru_frame", per_frame);
                    }
                }
                if !streaming && !frames.is_empty() {
                    if events
                        .blocking_send(ModelEvent::ResponseStarted {
                            response_id: response_id.clone(),
                        })
                        .is_err()
                    {
                        return;
                    }
                    streaming = true;
                }
                for frame in frames.drain(..) {
                    if !frame.text.is_empty()
                        && events
                            .blocking_send(ModelEvent::Transcript {
                                response_id: Some(response_id.clone()),
                                role: TranscriptRole::Assistant,
                                text: frame.text,
                                final_chunk: false,
                            })
                            .is_err()
                    {
                        return;
                    }
                    if events
                        .blocking_send(ModelEvent::Audio {
                            response_id: Some(response_id.clone()),
                            pcm: frame.pcm,
                        })
                        .is_err()
                    {
                        return;
                    }
                }
            }
        });
        ready
            .await
            .map_err(|_| AppError::Provider("Haru inference worker stopped".to_owned()))??;
        Ok(VoiceModelHandle::new(
            channels.audio_tx,
            channels.control_tx,
            channels.event_rx,
            task,
            Some(permit),
            metrics,
            channels.queue_depth,
        ))
    }
}
