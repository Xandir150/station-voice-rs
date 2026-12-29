use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::net::TcpListener;
use std::sync::Arc;
use tokio::net::TcpListener as TokioTcpListener;
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;

use station_voice_rs::handlers::{handle_speak, handle_transcribe};

/// Поднимает mock WebSocket сервер на случайном свободном порту.
async fn spawn_mock_server(
    handler: impl FnOnce(
            tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
        ) -> tokio::task::JoinHandle<()>
        + Send
        + 'static,
) -> String {
    let port = TcpListener::bind("127.0.0.1:0")
        .expect("failed to bind")
        .local_addr()
        .unwrap()
        .port();

    let listener = TokioTcpListener::bind(format!("127.0.0.1:{}", port))
        .await
        .expect("failed to bind tokio listener");

    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("failed to accept ws");
            handler(ws).await;
        }
    });

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    format!("ws://127.0.0.1:{}", port)
}

/// Читает сообщения из WebSocket до получения пустого бинарного фрейма (сигнал конца потока от клиента)
async fn read_until_end_of_stream(
    ws: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
) {
    while let Some(msg) = ws.next().await {
        if let Ok(Message::Binary(data)) = msg {
            if data.is_empty() {
                break; // Сигнал конца потока
            }
        }
    }
}

fn make_settings(ws_url: &str) -> Arc<Mutex<Value>> {
    Arc::new(Mutex::new(json!({
        "voice": "zahar",
        "ws_url": ws_url
    })))
}

// ==================== TTS TESTS ====================

#[tokio::test]
async fn test_speak_success() {
    let url = spawn_mock_server(|mut ws| {
        tokio::spawn(async move {
            let _ = ws.next().await;
            ws.send(Message::Binary(vec![1, 2, 3, 4, 5])).await.unwrap();
            ws.send(Message::Binary(vec![6, 7, 8])).await.unwrap();
            ws.send(Message::Text("{\"event\":\"TTS.Finished\"}".into()))
                .await
                .unwrap();
        })
    })
    .await;

    let settings = make_settings(&url);
    let result = handle_speak(json!({"text": "Привет"}), settings)
        .await
        .unwrap();

    assert_eq!(result["ok"], true);
    assert_eq!(result["format"], "pcm");
    assert_eq!(result["sample_rate"], 24000);
    assert!(result["audio_base64"].as_str().unwrap().len() > 0);
}

#[tokio::test]
async fn test_speak_empty_audio_response() {
    let url = spawn_mock_server(|mut ws| {
        tokio::spawn(async move {
            let _ = ws.next().await;
            ws.send(Message::Text("{\"event\":\"TTS.Finished\"}".into()))
                .await
                .unwrap();
        })
    })
    .await;

    let settings = make_settings(&url);
    let result = handle_speak(json!({"text": "пусто"}), settings)
        .await
        .unwrap();

    assert_eq!(result["ok"], false);
    assert_eq!(result["code"], "empty_audio");
}

#[tokio::test]
async fn test_speak_server_error() {
    let url = spawn_mock_server(|mut ws| {
        tokio::spawn(async move {
            let _ = ws.next().await;
            ws.send(Message::Text("{\"error\":\"quota_exceeded\"}".into()))
                .await
                .unwrap();
        })
    })
    .await;

    let settings = make_settings(&url);
    let result = handle_speak(json!({"text": "тест"}), settings).await;

    assert!(result.is_err());
    assert!(result.unwrap_err().contains("TTS server error"));
}

#[tokio::test]
async fn test_speak_missing_text() {
    let settings = make_settings("ws://127.0.0.1:1");
    let result = handle_speak(json!({}), settings).await;

    assert!(result.is_err());
    assert!(result.unwrap_err().contains("Missing or empty 'text'"));
}

#[tokio::test]
async fn test_speak_empty_text() {
    let settings = make_settings("ws://127.0.0.1:1");
    let result = handle_speak(json!({"text": ""}), settings).await;

    assert!(result.is_err());
}

#[tokio::test]
async fn test_speak_invalid_url() {
    let settings = make_settings("not-a-valid-url");
    let result = handle_speak(json!({"text": "тест"}), settings).await;

    assert!(result.is_err());
    assert!(result.unwrap_err().contains("Invalid ws_url"));
}

#[tokio::test]
async fn test_speak_connection_refused() {
    let settings = make_settings("ws://127.0.0.1:1");
    let result = handle_speak(json!({"text": "тест"}), settings).await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(err.contains("WebSocket error") || err.contains("timeout"));
}

#[tokio::test]
async fn test_speak_invalid_json_from_server() {
    let url = spawn_mock_server(|mut ws| {
        tokio::spawn(async move {
            let _ = ws.next().await;
            ws.send(Message::Text("not a json at all".into()))
                .await
                .unwrap();
            ws.send(Message::Close(None)).await.unwrap();
        })
    })
    .await;

    let settings = make_settings(&url);
    let result = handle_speak(json!({"text": "тест"}), settings)
        .await
        .unwrap();

    assert_eq!(result["ok"], false);
    assert_eq!(result["code"], "empty_audio");
}

// ==================== STT TESTS ====================

#[tokio::test]
async fn test_transcribe_success() {
    let url = spawn_mock_server(|mut ws| {
        tokio::spawn(async move {
            // Читаем до сигнала конца потока
            read_until_end_of_stream(&mut ws).await;

            // Промежуточный результат
            ws.send(Message::Text(
                json!({"text": "при", "final": false}).to_string(),
            ))
            .await
            .unwrap();
            // Финальный результат
            ws.send(Message::Text(
                json!({"text": "привет мир", "final": true}).to_string(),
            ))
            .await
            .unwrap();
        })
    })
    .await;

    let settings = make_settings(&url);
    let audio = vec![0u8; 6400];
    let audio_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &audio);

    let result = handle_transcribe(json!({"audio_base64": audio_b64}), settings)
        .await
        .unwrap();

    assert_eq!(result["ok"], true);
    assert_eq!(result["text"], "привет мир");
    assert_eq!(result["empty"], false);
}

#[tokio::test]
async fn test_transcribe_silence_or_noise() {
    let url = spawn_mock_server(|mut ws| {
        tokio::spawn(async move {
            read_until_end_of_stream(&mut ws).await;

            ws.send(Message::Text(
                json!({"text": "", "final": true}).to_string(),
            ))
            .await
            .unwrap();
        })
    })
    .await;

    let settings = make_settings(&url);
    let audio = vec![0u8; 3200];
    let audio_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &audio);

    let result = handle_transcribe(json!({"audio_base64": audio_b64}), settings)
        .await
        .unwrap();

    assert_eq!(result["ok"], true);
    assert_eq!(result["text"], "");
    assert_eq!(result["empty"], true);
}

#[tokio::test]
async fn test_transcribe_server_error() {
    let url = spawn_mock_server(|mut ws| {
        tokio::spawn(async move {
            read_until_end_of_stream(&mut ws).await;

            ws.send(Message::Text(
                json!({"error": "model_not_loaded"}).to_string(),
            ))
            .await
            .unwrap();
        })
    })
    .await;

    let settings = make_settings(&url);
    let audio = vec![0u8; 3200];
    let audio_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &audio);

    let result = handle_transcribe(json!({"audio_base64": audio_b64}), settings).await;

    assert!(result.is_err());
    assert!(result.unwrap_err().contains("ASR server error"));
}

#[tokio::test]
async fn test_transcribe_invalid_base64() {
    let settings = make_settings("ws://127.0.0.1:1");
    let result = handle_transcribe(json!({"audio_base64": "not-valid-base64!@#$"}), settings).await;

    assert!(result.is_err());
    assert!(result.unwrap_err().contains("Invalid base64"));
}

#[tokio::test]
async fn test_transcribe_missing_audio() {
    let settings = make_settings("ws://127.0.0.1:1");
    let result = handle_transcribe(json!({}), settings).await;

    assert!(result.is_err());
    assert!(result.unwrap_err().contains("Missing 'audio_base64'"));
}

#[tokio::test]
async fn test_transcribe_empty_audio() {
    let settings = make_settings("ws://127.0.0.1:1");
    let audio_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &[]);

    let result = handle_transcribe(json!({"audio_base64": audio_b64}), settings)
        .await
        .unwrap();

    assert_eq!(result["ok"], true);
    assert_eq!(result["code"], "empty_input");
}

#[tokio::test]
async fn test_transcribe_connection_refused() {
    let settings = make_settings("ws://127.0.0.1:1");
    let audio = vec![0u8; 3200];
    let audio_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &audio);

    let result = handle_transcribe(json!({"audio_base64": audio_b64}), settings).await;

    assert!(result.is_err());
}

#[tokio::test]
async fn test_transcribe_garbage_json_from_server() {
    let url = spawn_mock_server(|mut ws| {
        tokio::spawn(async move {
            read_until_end_of_stream(&mut ws).await;

            ws.send(Message::Text("}{garbage}{".into())).await.unwrap();
            ws.send(Message::Text(
                json!({"text": "итог", "final": true}).to_string(),
            ))
            .await
            .unwrap();
        })
    })
    .await;

    let settings = make_settings(&url);
    let audio = vec![0u8; 3200];
    let audio_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &audio);

    let result = handle_transcribe(json!({"audio_base64": audio_b64}), settings)
        .await
        .unwrap();

    assert_eq!(result["ok"], true);
    assert_eq!(result["text"], "итог");
}
