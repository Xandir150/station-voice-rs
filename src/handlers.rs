use base64::{engine::general_purpose::STANDARD, Engine as _};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::{timeout, Duration};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use url::Url;

const DEFAULT_WS_URL: &str = "wss://uniproxy.alice.yandex.net/uni.ws";
const DEFAULT_VOICE: &str = "shitova.us"; // Можно изменить на список из
const WS_TIMEOUT_MS: u64 = 25_000; // Увеличено до 25с, как в PR #139 для длинных фраз
const STREAM_ID: u32 = 1;
const FORMAT_TTS: &str = "audio/x-pcm;bit=16;rate=24000";
const CHUNK_CHARS: usize = 700;
const MAX_TEXT_CHARS: usize = 8000;

fn get_ws_url(settings: &Arc<Mutex<Value>>) -> String {
    if let Ok(s) = settings.try_lock() {
        s["ws_url"]
            .as_str()
            .filter(|v| !v.is_empty())
            .unwrap_or(DEFAULT_WS_URL)
            .to_string()
    } else {
        DEFAULT_WS_URL.to_string()
    }
}

fn get_voice(settings: &Arc<Mutex<Value>>) -> String {
    if let Ok(s) = settings.try_lock() {
        s["voice"]
            .as_str()
            .filter(|v| !v.is_empty())
            .unwrap_or(DEFAULT_VOICE)
            .to_string()
    } else {
        DEFAULT_VOICE.to_string()
    }
}

fn message_id() -> String {
    format!(
        "msg-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    )
}

// Разбиение текста на части не длиннее max символов по концам предложений
fn split_text(text: &str, max: usize) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    for ch in text.chars() {
        cur.push(ch);
        if matches!(ch, '.' | '!' | '?' | '…' | '\n') {
            if cur.chars().count() > max {
                let chars: Vec<char> = cur.chars().collect();
                for part in chars.chunks(max) {
                    out.push(part.iter().collect::<String>().trim().to_string());
                }
            } else {
                out.push(cur.trim().to_string());
            }
            cur.clear();
        }
    }
    if !cur.trim().is_empty() {
        if cur.chars().count() > max {
            let chars: Vec<char> = cur.chars().collect();
            for part in chars.chunks(max) {
                out.push(part.iter().collect::<String>().trim().to_string());
            }
        } else {
            out.push(cur.trim().to_string());
        }
    }
    out
}

// --- TTS ---

pub async fn handle_speak(params: Value, settings: Arc<Mutex<Value>>) -> Result<Value, String> {
    eprintln!("[station-voice-rs] handle_speak: начало обработки");

    let text = params
        .get("text")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            eprintln!("[station-voice-rs] handle_speak: Ошибка - нет текста");
            "Missing or empty 'text'".to_string()
        })?
        .to_string();

    let text: String = text.chars().take(MAX_TEXT_CHARS).collect();
    let voice = get_voice(&settings);
    let ws_url = get_ws_url(&settings);

    eprintln!("[station-voice-rs] Подключение к: {}", ws_url);
    let url = Url::parse(&ws_url).map_err(|e| format!("Invalid ws_url: {}", e))?;

    let (ws_stream, _) = timeout(Duration::from_millis(WS_TIMEOUT_MS), connect_async(url))
        .await
        .map_err(|_| {
            eprintln!("[station-voice-rs] handle_speak: Таймаут подключения к WebSocket");
            "Connection timeout".to_string()
        })?
        .map_err(|e| {
            eprintln!("[station-voice-rs] handle_speak: Ошибка WebSocket: {}", e);
            format!("WebSocket error: {}", e)
        })?;

    eprintln!("[station-voice-rs] handle_speak: WebSocket подключен успешно!");

    let (mut write, mut read) = ws_stream.split();
    let msg_id = message_id();
    let lang = "ru-RU";

    let mut all_pcm = Vec::new();
    let parts = split_text(&text, CHUNK_CHARS);

    for part in parts {
        let req = json!({
            "event": {
                "header": {"namespace": "TTS", "name": "Generate", "messageId": msg_id},
                "payload": {"text": part, "voice": voice, "lang": lang, "format": FORMAT_TTS, "speed": 1.0}
            }
        });
        write
            .send(Message::Text(req.to_string()))
            .await
            .map_err(|e| format!("Send error: {}", e))?;

        let mut stream_id: Option<u32> = None;
        let mut pcm = Vec::new();
        let deadline = Duration::from_millis(WS_TIMEOUT_MS);

        loop {
            let msg = timeout(deadline, read.next())
                .await
                .map_err(|_| "Read timeout")?
                .ok_or("Connection closed")?
                .map_err(|e| format!("WebSocket error: {}", e))?;

            match msg {
                Message::Text(t) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&t) {
                        if let Some(sc) = v.get("streamcontrol") {
                            if sc["action"].as_u64() == Some(0) {
                                let sid = sc["streamId"].as_u64().unwrap_or(0) as u32;
                                if stream_id == Some(sid) {
                                    break; // Конец этого потока
                                }
                            }
                        } else if let Some(d) = v.get("directive") {
                            if d["header"]["name"].as_str() == Some("Speak")
                                && d["header"]["refMessageId"].as_str() == Some(&msg_id)
                            {
                                stream_id =
                                    Some(d["header"]["streamId"].as_u64().unwrap_or(0) as u32);
                            } else if d["header"]["name"].as_str() == Some("EventException")
                                || d["header"]["name"].as_str() == Some("Error")
                            {
                                let err_msg = d["payload"]["error"]["message"]
                                    .as_str()
                                    .unwrap_or("unknown error");
                                return Err(format!("TTS server error: {}", err_msg));
                            }
                        }
                    }
                }
                Message::Binary(data) => {
                    // КРИТИЧЕСКИ ВАЖНО: проверяем streamId, чтобы не собрать чужие кадры
                    if data.len() >= 4 {
                        let sid = u32::from_be_bytes([data[0], data[1], data[2], data[3]]);
                        if stream_id == Some(sid) {
                            pcm.extend_from_slice(&data[4..]);
                        }
                    }
                }
                Message::Close(_) => return Err("Connection closed by server".to_string()),
                _ => {}
            }
        }
        all_pcm.extend(pcm);
    }

    if all_pcm.is_empty() {
        return Ok(json!({"error": "Синтез Яндекса вернул пустой звук"}));
    }

    eprintln!(
        "[station-voice-rs] handle_speak: Успешно завершено, размер аудио: {} байт",
        all_pcm.len()
    );

    // Формат ответа, который ожидает ядро YaJarvis
    Ok(json!({
        "audio": STANDARD.encode(&all_pcm),
        "rate": 24000
    }))
}

// --- STT ---

pub async fn handle_transcribe(
    params: Value,
    _settings: Arc<Mutex<Value>>,
) -> Result<Value, String> {
    eprintln!("[station-voice-rs] handle_transcribe: начало обработки");
    let audio_b64 = params
        .get("audio_b64")
        .or_else(|| params.get("audio_base64"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Missing 'audio_b64'".to_string())?;

    let wav_data = STANDARD
        .decode(audio_b64)
        .map_err(|e| format!("Invalid base64: {}", e))?;
    let pcm = pcm_from_wav(&wav_data)?;

    if pcm.is_empty() {
        return Ok(json!({"text": ""}));
    }

    let ws_url = get_ws_url(&_settings);
    let url = Url::parse(&ws_url).map_err(|e| format!("Invalid ws_url: {}", e))?;

    let (ws_stream, _) = timeout(Duration::from_millis(WS_TIMEOUT_MS), connect_async(url))
        .await
        .map_err(|_| "Connection timeout")?
        .map_err(|e| format!("WebSocket error: {}", e))?;

    let (mut write, mut read) = ws_stream.split();
    let msg_id = message_id();

    let req = json!({
        "event": {
            "header": {"namespace": "ASR", "name": "Recognize", "messageId": msg_id, "streamId": STREAM_ID},
            "payload": {
                "lang": "ru-RU",
                "topic": "quasar-general",
                "format": "audio/x-pcm;bit=16;rate=16000",
                "punctuation": true,
                "advancedASROptions": {"partial_results": true}
            }
        }
    });
    write
        .send(Message::Text(req.to_string()))
        .await
        .map_err(|e| format!("Send error: {}", e))?;

    let frame_samples = 1600;
    for chunk in pcm.chunks(frame_samples) {
        let mut frame = STREAM_ID.to_be_bytes().to_vec();
        for sample in chunk {
            frame.extend_from_slice(&sample.to_le_bytes());
        }
        write
            .send(Message::Binary(frame))
            .await
            .map_err(|e| format!("Send chunk error: {}", e))?;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let end_req = json!({
        "streamcontrol": {"messageId": msg_id, "streamId": STREAM_ID, "action": 0, "reason": 0}
    });
    write
        .send(Message::Text(end_req.to_string()))
        .await
        .map_err(|e| format!("Send end error: {}", e))?;

    let deadline = Duration::from_millis(WS_TIMEOUT_MS);
    while let Some(msg) = timeout(deadline, read.next())
        .await
        .map_err(|_| "Read timeout")?
    {
        let msg = msg.map_err(|e| format!("WebSocket error: {}", e))?;
        if let Message::Text(t) = msg {
            if let Ok(val) = serde_json::from_str::<Value>(&t) {
                if let Some(d) = val.get("directive") {
                    if d["header"]["name"].as_str() == Some("Result") {
                        if d["payload"]["endOfUtt"].as_bool() == Some(true) {
                            let text = d["payload"]["recognition"][0]["normalized"]
                                .as_str()
                                .unwrap_or("")
                                .trim()
                                .to_string();
                            return Ok(json!({"text": text}));
                        }
                    } else if d["header"]["name"].as_str() == Some("EventException") {
                        return Err(format!(
                            "ASR error: {}",
                            d["payload"]["error"]["message"]
                                .as_str()
                                .unwrap_or("unknown")
                        ));
                    }
                }
            }
        }
    }

    Ok(json!({"text": ""}))
}

// --- WAV Parser ---

fn pcm_from_wav(wav: &[u8]) -> Result<Vec<i16>, String> {
    const BAD: &str = "Нужен WAV 16 бит";
    if wav.len() < 44 || &wav[..4] != b"RIFF" || &wav[8..12] != b"WAVE" {
        return Err(BAD.into());
    }
    let (mut channels, mut rate, mut bits, mut format) = (0u16, 0u32, 0u16, 0u16);
    let mut pos = 12;
    while pos + 8 <= wav.len() {
        let id = &wav[pos..pos + 4];
        let size = u32::from_le_bytes(wav[pos + 4..pos + 8].try_into().unwrap()) as usize;
        let body = pos + 8;
        if id == b"fmt " && body + 16 <= wav.len() {
            format = u16::from_le_bytes([wav[body], wav[body + 1]]);
            channels = u16::from_le_bytes([wav[body + 2], wav[body + 3]]);
            rate = u32::from_le_bytes(wav[body + 4..body + 8].try_into().unwrap());
            bits = u16::from_le_bytes([wav[body + 14], wav[body + 15]]);
        } else if id == b"data" {
            if format != 1 || bits != 16 || !(1..=2).contains(&channels) || rate == 0 {
                return Err(BAD.into());
            }
            let end = if size == 0 || body + size > wav.len() {
                wav.len()
            } else {
                body + size
            };
            let samples: Vec<i16> = wav[body..end]
                .chunks_exact(2)
                .map(|b| i16::from_le_bytes([b[0], b[1]]))
                .collect();

            let mono: Vec<i16> = if channels == 2 {
                samples
                    .chunks_exact(2)
                    .map(|c| ((c[0] as i32 + c[1] as i32) / 2) as i16)
                    .collect()
            } else {
                samples
            };
            return Ok(resample(&mono, rate as usize));
        }
        pos = body + size + (size & 1);
    }
    Err(BAD.into())
}

fn resample(pcm: &[i16], from: usize) -> Vec<i16> {
    const RATE: usize = 16000;
    if from == RATE || pcm.is_empty() {
        return pcm.to_vec();
    }
    let out_len = pcm.len() * RATE / from;
    let last = pcm.len() - 1;
    (0..out_len)
        .map(|i| {
            let pos = i as f64 * from as f64 / RATE as f64;
            let idx = (pos as usize).min(last);
            let next = (idx + 1).min(last);
            let frac = pos - idx as f64;
            (pcm[idx] as f64 * (1.0 - frac) + pcm[next] as f64 * frac).round() as i16
        })
        .collect()
}
