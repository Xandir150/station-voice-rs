use jarvis_plugin_sdk::{process, Map, Plugin, Response};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::Mutex;

pub mod handlers;

pub struct StationVoice {
    settings: Arc<Mutex<Value>>,
}

impl Plugin for StationVoice {
    fn configure(&self, settings: Map<String, Value>) {
        let settings_value = Value::Object(settings.into_iter().collect());
        if let Ok(mut s) = self.settings.try_lock() {
            *s = settings_value;
        }
    }

    fn request(&self, method: &str, params: Value) -> Response<'_> {
        // КРИТИЧЕСКИ ВАЖНО: этот вывод появится в журнале YaJarvis!
        eprintln!("[station-voice-rs] === ВЫЗВАН МЕТОД: '{}' ===", method);
        eprintln!("[station-voice-rs] PARAMS: {:?}", params);

        let settings = self.settings.clone();
        let method_owned = method.to_string();

        Box::pin(async move {
            match method_owned.as_str() {
                // Поддерживаем оба варианта именования, которые могут быть в ядре
                "speak" | "tts.speak" => handlers::handle_speak(params, settings).await,
                "transcribe" | "stt.transcribe" => {
                    handlers::handle_transcribe(params, settings).await
                }
                _ => {
                    eprintln!("[station-voice-rs] Неизвестный метод, возвращаю Null");
                    Ok(Value::Null)
                }
            }
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    eprintln!("[station-voice-rs] Плагин запущен!");
    process::serve_rpc(|_init, _host| {
        Ok(Box::new(StationVoice {
            settings: Arc::new(Mutex::new(json!({
                "voice": "shitova.us",
                "ws_url": "wss://uniproxy.alice.yandex.net/uni.ws"
            }))),
        }))
    })
    .await
}
