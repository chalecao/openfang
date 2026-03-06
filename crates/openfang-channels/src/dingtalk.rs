//! DingTalk channel adapter for the OpenFang channel bridge.
//! 
//! Uses DingTalk Stream Mode WebSocket for receiving messages and the REST API
//! for sending responses.

use crate::types::{split_message, ChannelAdapter, ChannelContent, ChannelMessage, ChannelType, ChannelUser};
use async_trait::async_trait;
use futures::Stream;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, RwLock, watch};
use tracing::{error, info, warn};
use zeroize::Zeroizing;
use dingtalk_stream_sdk_rust::{Client, TOPIC_ROBOT};
use dingtalk_stream_sdk_rust::down::RobotRecvMessage;

const DINGTALK_API_BASE: &str = "https://api.dingtalk.com";
const DINGTALK_MSG_LIMIT: usize = 2000;

/// DingTalk Stream Mode adapter using WebSocket.
pub struct DingTalkAdapter {
    /// SECURITY: Client ID and secret are zeroized on drop to prevent memory disclosure.
    client_id: Zeroizing<String>,
    client_secret: Zeroizing<String>,
    shutdown_tx: Arc<watch::Sender<bool>>,
    shutdown_rx: watch::Receiver<bool>,
    // Cache to store conversation type and ID for each user
    conversation_cache: Arc<RwLock<HashMap<String, (i32, String)>>>,
}

impl DingTalkAdapter {
    pub fn new(client_id: String, client_secret: String) -> Self {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        Self {
            client_id: Zeroizing::new(client_id),
            client_secret: Zeroizing::new(client_secret),
            shutdown_tx: Arc::new(shutdown_tx),
            shutdown_rx,
            conversation_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Send a message to a DingTalk user or group using the SDK.
    async fn api_send_message(
        &self,
        chat_id: &str,
        conversation_type: i32,
        conversation_id: Option<&str>,
        text: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let chunks = split_message(text, DINGTALK_MSG_LIMIT);

        // Create HTTP client
        let http_client = reqwest::Client::new();
        
        // Get access token
        let token_url = format!("{}/v1.0/oauth2/accessToken", DINGTALK_API_BASE);
        info!("DingTalk getting access token from: {}", token_url);
        
        let token_response = http_client
            .post(&token_url)
            .json(&serde_json::json!({
                "appKey": self.client_id.as_str(),
                "appSecret": self.client_secret.as_str(),
            }))
            .send()
            .await?;
        
        info!("DingTalk token response status: {}", token_response.status());
        
        let token_data: serde_json::Value = token_response.json().await?;
        info!("DingTalk token response: {:?}", token_data);
        
        let access_token = token_data.get("accessToken").and_then(|t| t.as_str()).unwrap_or_default();
        if access_token.is_empty() {
            warn!("DingTalk failed to get access token");
            return Ok(());
        }
        info!("DingTalk got access token: ***");
        info!("conversation_type: {}", conversation_type);
        info!("conversation_id: {:?}", conversation_id);

        for chunk in chunks {
            info!("DingTalk sending message chunk: {}", chunk);
            
            let (url, payload) = if conversation_type == 2 && conversation_id.is_some() {
                // Group chat: use groupMessages/send API
                let url = format!("{}/v1.0/robot/groupMessages/send", DINGTALK_API_BASE);
                let msg_param = serde_json::json!({
                    "text": chunk,
                    "title": "OpenFang Reply"
                });
                let payload = serde_json::json!({
                    "robotCode": self.client_id.as_str(),
                    "openConversationId": conversation_id.unwrap(),
                    "msgKey": "sampleMarkdown",
                    "msgParam": serde_json::to_string(&msg_param).unwrap()
                });
                (url, payload)
            } else {
                // Private chat: use oToMessages/batchSend API
                let url = format!("{}/v1.0/robot/oToMessages/batchSend", DINGTALK_API_BASE);
                let msg_param = serde_json::json!({
                    "text": chunk,
                    "title": "OpenFang Reply"
                });
                let payload = serde_json::json!({
                    "robotCode": self.client_id.as_str(),
                    "userIds": [chat_id],
                    "msgKey": "sampleMarkdown",
                    "msgParam": serde_json::to_string(&msg_param).unwrap()
                });
                (url, payload)
            };
            
            info!("DingTalk message payload: {:?}", payload);

            // Send message
            info!("DingTalk sending message to: {}", url);
            let response = http_client
                .post(&url)
                .header("x-acs-dingtalk-access-token", access_token)
                .json(&payload)
                .send()
                .await;

            match response {
                Ok(resp) => {
                    let status = resp.status();
                    let resp_body = resp.text().await.unwrap_or_default();
                    if status.is_success() {
                        info!("DingTalk message sent successfully: {}", resp_body);
                    } else {
                        warn!("DingTalk message failed with status: {}, body: {}", status, resp_body);
                    }
                }
                Err(e) => {
                    warn!("DingTalk message failed: {e}");
                }
            }
        }
        Ok(())
    }
}

#[async_trait]
impl ChannelAdapter for DingTalkAdapter {
    fn name(&self) -> &str {
        "dingtalk"
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::Custom("dingtalk".to_string())
    }

    async fn start(
        &self,
    ) -> Result<Pin<Box<dyn Stream<Item = ChannelMessage> + Send>>, Box<dyn std::error::Error>> {
        let (tx, rx) = mpsc::channel::<ChannelMessage>(256);

        let client_id = self.client_id.clone();
        let client_secret = self.client_secret.clone();
        let shutdown = self.shutdown_rx.clone();
        let conversation_cache = self.conversation_cache.clone();

        tokio::spawn(async move {
            // Print client ID for debugging (don't print secret)
            info!("DingTalk client ID: {}", client_id.as_str());

            // Create client
            let client = match Client::new(
                client_id.as_str(),
                client_secret.as_str()
            ) {
                Ok(client) => client,
                Err(e) => {
                    error!("DingTalk client creation failed: {e}");
                    // Keep the task running but don't attempt to connect again
                    loop {
                        if *shutdown.borrow() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                    return;
                }
            };

            info!("DingTalk client created successfully");

            // Register message callback
            client.clone().register_callback_listener(TOPIC_ROBOT, move |_client: Arc<dingtalk_stream_sdk_rust::Client>, msg: RobotRecvMessage| {
                let tx = tx.clone();
                let conversation_cache = conversation_cache.clone();
                async move {
                    info!("DingTalk received message: {:?}", msg);
                    
                    // Cache conversation type and ID
                    let conversation_type = msg.conversation_type.parse::<i32>().unwrap_or(1);
                    let conversation_id = msg.conversation_id.clone();
                    let sender_id = if !msg.sender_staff_id.is_empty() {
                        msg.sender_staff_id.clone()
                    } else {
                        msg.sender_id.clone()
                    };
                    
                    // Store in cache
                    if !sender_id.is_empty() && !conversation_id.is_empty() {
                        let mut cache = conversation_cache.write().await;
                        cache.insert(sender_id, (conversation_type, conversation_id));
                    }
                    
                    // Convert RobotRecvMessage to ChannelMessage
                    if let Some(channel_msg) = convert_robot_message(msg).await {
                        info!("DingTalk converted message: {:?}", channel_msg);
                        if tx.send(channel_msg).await.is_err() {
                            warn!("DingTalk: failed to send message to channel");
                        } else {
                            info!("DingTalk message sent to channel successfully");
                        }
                    }
                    Ok(())
                }
            });

            info!("DingTalk message listener registered");

            // Connect to DingTalk WebSocket
            info!("Connecting to DingTalk WebSocket...");
            if let Err(e) = client.clone().connect().await {
                error!("DingTalk WebSocket connection failed: {e}");
                // Keep the task running but don't attempt to reconnect
                loop {
                    if *shutdown.borrow() {
                        info!("DingTalk shutdown requested");
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                return;
            }

            // Wait for shutdown
            loop {
                if *shutdown.borrow() {
                    info!("DingTalk shutdown requested");
                    client.exit();
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }

            info!("DingTalk stream loop stopped");
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Box::pin(stream))
    }

    async fn send(
        &self,
        user: &ChannelUser,
        content: ChannelContent,
    ) -> Result<(), Box<dyn std::error::Error>> {
        // Get conversation type and ID from cache, or fallback to platform_id pattern matching
        let (conversation_type, conversation_id) = {
            let cache = self.conversation_cache.read().await;
            if let Some((ctype, cid)) = cache.get(&user.platform_id) {
                // Use cached conversation type and ID
                (*ctype, Some(cid.clone()))
            } else if user.platform_id.starts_with("cid") {
                // Group chat fallback
                (2, Some(user.platform_id.clone()))
            } else {
                // Private chat fallback
                (1, None)
            }
        };
        
        // Convert Option<String> to Option<&str>
        let conversation_id = conversation_id.as_deref();

        info!("DingTalk sending message to user: {:?}", user);
        info!("DingTalk message content: {:?}", content);
        info!("DingTalk conversation_type: {}", conversation_type);
        info!("DingTalk conversation_id: {:?}", conversation_id);

        match content {
            ChannelContent::Text(text) => {
                info!("DingTalk sending text message: {}", text);
                self.api_send_message(&user.platform_id, conversation_type, conversation_id, &text).await?;
            }
            _ => {
                let text = "(Unsupported content type)";
                info!("DingTalk sending unsupported content message: {}", text);
                self.api_send_message(&user.platform_id, conversation_type, conversation_id, text).await?;
            }
        }
        Ok(())
    }

    /// Send a response as a thread reply (optional — default falls back to `send()`).
    async fn send_in_thread(
        &self,
        user: &ChannelUser,
        content: ChannelContent,
        thread_id: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        // For group chat, thread_id is the conversation_id
        let conversation_type = 2;
        let conversation_id: Option<&str> = Some(thread_id);

        info!("DingTalk sending message in thread: {}", thread_id);
        info!("DingTalk sending message to user: {:?}", user);
        info!("DingTalk message content: {:?}", content);

        match content {
            ChannelContent::Text(text) => {
                info!("DingTalk sending text message: {}", text);
                self.api_send_message(&user.platform_id, conversation_type, conversation_id, &text).await?;
            }
            _ => {
                let text = "(Unsupported content type)";
                info!("DingTalk sending unsupported content message: {}", text);
                self.api_send_message(&user.platform_id, conversation_type, conversation_id, text).await?;
            }
        }
        Ok(())
    }

    async fn stop(&self) -> Result<(), Box<dyn std::error::Error>> {
        let _ = self.shutdown_tx.send(true);
        Ok(())
    }
}

/// Convert a RobotRecvMessage to a `ChannelMessage`.
async fn convert_robot_message(msg: RobotRecvMessage) -> Option<ChannelMessage> {
    // Extract content based on message type
    let text_content = match msg.content {
        dingtalk_stream_sdk_rust::down::MsgContent::Text { content } => content,
        _ => return None, // Only handle text messages for now
    };

    if text_content.is_empty() {
        return None;
    }

    let sender_id = if !msg.sender_staff_id.is_empty() {
        msg.sender_staff_id.clone()
    } else {
        msg.sender_id.clone()
    };
    let sender_name = if !msg.sender_nick.is_empty() {
        msg.sender_nick.clone()
    } else {
        "Unknown".to_string()
    };
    let conversation_type = msg.conversation_type.parse::<i32>().unwrap_or(1);
    let conversation_id = msg.conversation_id.clone();
    let chat_id = if conversation_type == 2 { conversation_id.clone() } else { sender_id.clone() };

    let message_id = msg.msg_id.clone();

    let timestamp = chrono::Utc::now();

    // Parse commands (messages starting with /)
    let content = if text_content.starts_with('/') {
        let parts: Vec<&str> = text_content.splitn(2, ' ').collect();
        let cmd_name = &parts[0][1..];
        let args = if parts.len() > 1 {
            parts[1].split_whitespace().map(String::from).collect()
        } else {
            vec![]
        };
        ChannelContent::Command {
            name: cmd_name.to_string(),
            args,
        }
    } else {
        ChannelContent::Text(text_content)
    };

    // Build metadata
    let mut metadata = HashMap::new();
    metadata.insert("sender_name".to_string(), serde_json::Value::String(sender_name.clone()));
    metadata.insert("conversation_type".to_string(), serde_json::Value::Number(serde_json::Number::from(conversation_type)));
    metadata.insert("conversation_id".to_string(), serde_json::Value::String(conversation_id));

    Some(ChannelMessage {
        channel: ChannelType::Custom("dingtalk".to_string()),
        platform_message_id: message_id,
        sender: ChannelUser {
            platform_id: chat_id,
            display_name: sender_name,
            openfang_user: None,
        },
        content,
        target_agent: None,
        timestamp,
        is_group: conversation_type == 2,
        thread_id: None,
        metadata,
    })
}



#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dingtalk_adapter_creation() {
        let adapter = DingTalkAdapter::new("test-client-id".to_string(), "test-client-secret".to_string());
        assert_eq!(adapter.name(), "dingtalk");
        assert_eq!(adapter.channel_type(), ChannelType::Custom("dingtalk".to_string()));
    }
}
