use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::{FramedRead, FramedWrite, LinesCodec};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::env;
use std::error::Error;
use std::sync::Arc;

// --- Gemini API JSON Structs ---
#[derive(Serialize)]
struct Part { text: String }

#[derive(Serialize)]
struct Content { parts: Vec<Part> }

#[derive(Serialize)]
struct GeminiRequest { contents: Vec<Content> }

#[derive(Deserialize)]
struct GeminiResponse { candidates: Vec<Candidate> }

#[derive(Deserialize)]
struct Candidate { content: ContentResponse }

#[derive(Deserialize)]
struct ContentResponse { parts: Vec<PartResponse> }

#[derive(Deserialize)]
struct PartResponse { text: String }

// Helper function to call the Gemini API
async fn ask_gemini(prompt: &str, api_key: &str) -> Result<String, Box<dyn Error + Send + Sync>> {
    let url = format!(
        "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={}",
        api_key
    );

    let client = reqwest::Client::new();
    let body = GeminiRequest {
        contents: vec![Content {
            parts: vec![Part { text: prompt.to_string() }],
        }],
    };

    let res = client.post(&url)
        .json(&body)
        .send()
        .await?
        .json::<GeminiResponse>()
        .await?;

    if let Some(candidate) = res.candidates.first() {
        if let Some(part) = candidate.content.parts.first() {
            return Ok(part.text.clone());
        }
    }
    
    Err("Failed to parse Gemini response".into())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        println!("Usage: cargo run <my_port> <target_peer_ip:port>");
        return Ok(());
    }
    
    let my_port = &args[1];
    let target_peer = &args[2];

    // Read the API key from environment variables (wrap in Arc to share across tasks safely)
    let api_key = Arc::new(env::var("GEMINI_API_KEY").unwrap_or_default());
    if api_key.is_empty() {
        println!("⚠️ Notice: GEMINI_API_KEY variable not set. This node will only act as a client.");
    }

    // 1. Spawn Listener for Inbound Peer Connections
    let listen_addr = format!("0.0.0.0:{}", my_port);
    let listener = TcpListener::bind(&listen_addr).await?;
    println!("📡 Node listening on: {}", listen_addr);

    let listener_key = Arc::clone(&api_key);
    tokio::spawn(async move {
        loop {
            if let Ok((socket, addr)) = listener.accept().await {
                println!("\n🎯 Peer connected from: {}", addr);
                
                let (reader, writer) = socket.into_split();
                let mut framed_reader = FramedRead::new(reader, LinesCodec::new());
                let mut framed_writer = FramedWrite::new(writer, LinesCodec::new());
                let local_key = Arc::clone(&listener_key);

                tokio::spawn(async move {
                    while let Some(Ok(line)) = framed_reader.next().await {
                        println!("\n📩 [Received]: {}", line);

                        // If the incoming message starts with "AI: ", process it through Gemini
                        if line.starts_with("AI: ") && !local_key.is_empty() {
                            let prompt = line.trim_start_matches("AI: ");
                            println!("🤖 Processing AI Request: '{}'...", prompt);
                            
                            match ask_gemini(prompt, &local_key).await {
                                Ok(reply) => {
                                    let network_reply = format!("🤖 [Gemini]: {}", reply.replace('\n', " "));
                                    let _ = framed_writer.send(network_reply).await;
                                }
                                Err(e) => {
                                    let _ = framed_writer.send(format!("❌ AI Error: {}", e)).await;
                                }
                            }
                        }
                        
                        print!("👉 [Type message]: ");
                        use std::io::Write;
                        std::io::stdout().flush().unwrap();
                    }
                });
            }
        }
    });

    // 2. Outbound Connection & Interactive Typing Task
    println!("🚀 Connecting to peer at {}...", target_peer);
    loop {
        match TcpStream::connect(target_peer).await {
            Ok(socket) => {
                println!("🤝 Connected! Type a standard message, or start with 'AI: ' to prompt the network.");
                
                let (reader, writer) = socket.into_split();
                let mut framed_writer = FramedWrite::new(writer, LinesCodec::new());
                let mut framed_reader = FramedRead::new(reader, LinesCodec::new());

                // Task to print responses that come back from our outbound pipe
                tokio::spawn(async move {
                    while let Some(Ok(line)) = framed_reader.next().await {
                        println!("\n📡 [Network Reply]: {}", line);
                        print!("👉 [Type message]: ");
                        use std::io::Write;
                        std::io::stdout().flush().unwrap();
                    }
                });

                let mut stdin_reader = tokio::io::BufReader::new(tokio::io::stdin());
                let mut input_line = String::new();

                loop {
                    print!("👉 [Type message]: ");
                    use tokio::io::AsyncBufReadExt;
                    
                    input_line.clear();
                    if stdin_reader.read_line(&mut input_line).await.is_err() || input_line.is_empty() {
                        break;
                    }

                    let clean_msg = input_line.trim().to_string();
                    if let Err(_) = framed_writer.send(clean_msg).await {
                        break;
                    }
                }
                break;
            }
            Err(_) => {
                tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
            }
        }
    }

    Ok(())
}