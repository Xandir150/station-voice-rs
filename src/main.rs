use jarvis_plugin_sdk::{process, Map, Plugin, Response};
use serde_json::{json, Value};
use station_voice_rs::config::{DEFAULT_VOICE, DEFAULT_WS_URL};
use station_voice_rs::handlers;
use std::sync::Arc;
use tokio::sync::Mutex;

pub struct StationVoice {
    settings: Arc<Mutex<Value>>,
}

impl Plugin for StationVoice {
    fn configure(&self, settings: Map<String, Value>) {
        if let Ok(mut s) = self.settings.try_lock() {
            *s = Value::Object(settings.into_iter().collect());
        }
    }

    fn request(&self, method: &str, params: Value) -> Response<'_> {
        let settings = self.settings.clone();
        let method = method.to_string();

        Box::pin(async move {
            let result = match method.as_str() {
                "speak" | "tts.speak" => handlers::handle_speak(params, settings).await,
                "transcribe" | "stt.transcribe" => {
                    handlers::handle_transcribe(params, settings).await
                }
                _ => {
                    eprintln!("[station-voice-rs] неизвестный метод: {method}");
                    Ok(Value::Null)
                }
            };
            if let Err(e) = &result {
                eprintln!("[station-voice-rs] {method}: {e}");
            }
            result
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    process::serve_rpc(|_init, _host| {
        Ok(Box::new(StationVoice {
            settings: Arc::new(Mutex::new(json!({
                "voice": DEFAULT_VOICE,
                "ws_url": DEFAULT_WS_URL
            }))),
        }))
    })
    .await
}
