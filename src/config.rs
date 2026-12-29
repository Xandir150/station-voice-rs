use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;

pub const DEFAULT_WS_URL: &str = "wss://uniproxy.alice.yandex.net/uni.ws";
pub const DEFAULT_VOICE: &str = "shitova.us";
pub const WS_TIMEOUT: Duration = Duration::from_secs(25);
pub const LANG: &str = "ru-RU";
pub const TTS_FORMAT: &str = "audio/x-pcm;bit=16;rate=24000";
pub const TTS_RATE: u32 = 24_000;
pub const STT_FORMAT: &str = "audio/x-pcm;bit=16;rate=16000";
pub const STT_RATE: u32 = 16_000;
pub const STREAM_ID: u32 = 1;
pub const FRAME_SAMPLES: usize = 1600;
pub const CHUNK_CHARS: usize = 700;
pub const MAX_TEXT_CHARS: usize = 8000;

pub fn setting(settings: &Arc<Mutex<Value>>, key: &str, default: &str) -> String {
    settings
        .try_lock()
        .ok()
        .and_then(|s| s[key].as_str().filter(|v| !v.is_empty()).map(str::to_owned))
        .unwrap_or_else(|| default.to_owned())
}
