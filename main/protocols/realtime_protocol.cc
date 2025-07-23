#include "realtime_protocol.h"
#include "board.h"
#include "system_info.h"
#include "application.h"
#include "settings.h"
#include "assets/lang_config.h"
#include "opus_resampler.h"

#include <cstring>
#include <cJSON.h>
#include <esp_log.h>
#include <arpa/inet.h>

#define TAG "RealtimeProtocol"
#define OPUS_FRAME_DURATION_MS 60

RealtimeProtocol::RealtimeProtocol() {
    event_group_handle_ = xEventGroupCreate();
    
    // Initialize OPUS decoder for converting OPUS to PCM16
    // Input OPUS is 16kHz (from the application), need to decode and resample to 24kHz for OpenAI
    opus_decoder_ = std::make_unique<OpusDecoderWrapper>(16000, 1, OPUS_FRAME_DURATION_MS);
    
    // Initialize OPUS encoder for converting received PCM16 to OPUS
    // OpenAI sends 24kHz PCM16, need to resample to 16kHz and encode to OPUS for application
    opus_encoder_ = std::make_unique<OpusEncoderWrapper>(16000, 1, OPUS_FRAME_DURATION_MS);
}

RealtimeProtocol::~RealtimeProtocol() {
    if (websocket_ != nullptr) {
        delete websocket_;
    }
    vEventGroupDelete(event_group_handle_);
}

bool RealtimeProtocol::Start() {
    // Only connect to server when audio channel is needed
    return true;
}

bool RealtimeProtocol::SendAudio(const AudioStreamPacket& packet) {
    ESP_LOGD(TAG, "Sending audio packet: %d bytes, sample_rate: %d, opus: %d", 
             static_cast<int>(packet.pcm_data.size()), packet.sample_rate, static_cast<int>(packet.payload.size()));
    if (websocket_ == nullptr || !session_created_) {
        return false;
    }

    // Resample from 16kHz to 24kHz if needed
    std::vector<int16_t> resampled_pcm;
    resampled_pcm = std::move(packet.pcm_data); // Use the PCM data directly for now

    // Convert PCM16 samples to uint8_t bytes (little-endian format for OpenAI)
    std::vector<uint8_t> pcm_bytes;
    pcm_bytes.reserve(resampled_pcm.size() * 2);
    for (int16_t sample : resampled_pcm) {
        pcm_bytes.push_back(sample & 0xFF);         // LSB
        pcm_bytes.push_back((sample >> 8) & 0xFF);  // MSB
    }

    // Accumulate PCM data in buffer
    audio_buffer_.insert(audio_buffer_.end(), pcm_bytes.begin(), pcm_bytes.end());
    
    // Check if buffer exceeds limit
    if (audio_buffer_.size() > audio_buffer_size_limit_) {
        ESP_LOGW(TAG, "Audio buffer size limit exceeded, clearing buffer");
        audio_buffer_.clear();
        return false;
    }

    // Send audio data in chunks (OpenAI recommends sending audio periodically)
    // 640 bytes = 320 samples = 100ms of 24kHz 16-bit audio
    if (audio_buffer_.size() >= 6400) {
        std::string base64_audio = EncodeAudioToBase64(audio_buffer_);
        if (base64_audio.empty()) {
            ESP_LOGE(TAG, "Failed to encode audio to base64");
            audio_buffer_.clear();
            return false;
        }
        
        std::string message = CreateInputAudioBufferAppendMessage(base64_audio);
        ESP_LOGD(TAG, "Sending %d bytes of PCM audio (%d samples)", audio_buffer_.size(), audio_buffer_.size() / 2);
        
        bool result = SendText(message);
        audio_buffer_.clear();
        return result;
    }
    
    return true;
}

bool RealtimeProtocol::SendText(const std::string& text) {
    if (websocket_ == nullptr) {
        return false;
    }

    //ESP_LOGI(TAG, "Sending text: %s", text.c_str());

    if (!websocket_->Send(text)) {
        ESP_LOGE(TAG, "Failed to send text: %s", text.c_str());
        SetError(Lang::Strings::SERVER_ERROR);
        return false;
    }

    return true;
}

bool RealtimeProtocol::IsAudioChannelOpened() const {
    return websocket_ != nullptr && websocket_->IsConnected() && !error_occurred_ && !IsTimeout() && session_created_;
}

void RealtimeProtocol::CloseAudioChannel() {
    if (websocket_ != nullptr) {
        delete websocket_;
        websocket_ = nullptr;
    }
    session_created_ = false;
    audio_buffer_.clear();
    output_pcm_buffer_.clear();
}

bool RealtimeProtocol::OpenAudioChannel() {
    if (websocket_ != nullptr) {
        delete websocket_;
    }

    Settings settings("realtime", false);
    std::string api_key = settings.GetString("api_key");
    std::string model = settings.GetString("model");
    std::string url = settings.GetString("url");

    if (api_key.empty()) {
        ESP_LOGE(TAG, "API key is required for OpenAI Realtime API");
        SetError(Lang::Strings::SERVER_ERROR);
        return false;
    }
    
    if (!model.empty()) {
        model_ = model;
    }
    
    if (url.empty()) {
        url = "wss://api.openai.com/v1/realtime?model=" + model_;
    }

    error_occurred_ = false;
    session_created_ = false;
    audio_buffer_.clear();
    output_pcm_buffer_.clear();

    websocket_ = Board::GetInstance().CreateWebSocket();
    
    // Set OpenAI API headers
    websocket_->SetHeader("Authorization", ("Bearer " + api_key).c_str());
    websocket_->SetHeader("api-key", api_key.c_str());
    websocket_->SetHeader("OpenAI-Beta", "realtime=v1");

    websocket_->OnData([this](const char* data, size_t len, bool binary) {
        if (binary) {
            ESP_LOGW(TAG, "Received unexpected binary data");
            return;
        }
        
        // Parse JSON event
        auto root = cJSON_Parse(data);
        if (root == nullptr) {
            ESP_LOGE(TAG, "Failed to parse JSON: %s", data);
            return;
        }
        
        HandleRealtimeEvent(root);
        cJSON_Delete(root);
        
        last_incoming_time_ = std::chrono::steady_clock::now();
    });

    websocket_->OnDisconnected([this]() {
        ESP_LOGI(TAG, "Realtime websocket disconnected");
        session_created_ = false;
        if (on_audio_channel_closed_ != nullptr) {
            on_audio_channel_closed_();
        }
    });

    ESP_LOGI(TAG, "Connecting to OpenAI Realtime API: %s", url.c_str());
    if (!websocket_->Connect(url.c_str())) {
        ESP_LOGE(TAG, "Failed to connect to OpenAI Realtime API");
        SetError(Lang::Strings::SERVER_NOT_CONNECTED);
        return false;
    }
    ESP_LOGI(TAG, "Connected to OpenAI Realtime API");

    // Wait for session.created event
    EventBits_t bits = xEventGroupWaitBits(event_group_handle_, REALTIME_PROTOCOL_SESSION_CREATED_EVENT, pdTRUE, pdFALSE, pdMS_TO_TICKS(10000));
    if (!(bits & REALTIME_PROTOCOL_SESSION_CREATED_EVENT)) {
        ESP_LOGE(TAG, "Failed to receive session.created event");
        SetError(Lang::Strings::SERVER_TIMEOUT);
        return false;
    }

    // Send initial session update
    SendSessionUpdate();

    if (on_audio_channel_opened_ != nullptr) {
        on_audio_channel_opened_();
    }

    return true;
}

void RealtimeProtocol::HandleRealtimeEvent(const cJSON* event) {
    ESP_LOGW(TAG, "Event data: %s", cJSON_Print(event));
    auto type = cJSON_GetObjectItem(event, "type");
    if (!cJSON_IsString(type)) {
        ESP_LOGE(TAG, "Event missing type field");
        return;
    }
    std::string event_type = type->valuestring;
    ESP_LOGW(TAG, "Received event: %s", event_type.c_str());

    if (event_type == "session.created") {
        HandleSessionCreated(event);
    } else if (event_type == "session.updated") {
        HandleSessionUpdated(event);
    } else if (event_type == "input_audio_buffer.committed") {
        HandleInputAudioBufferCommitted(event);
    } else if (event_type == "input_audio_buffer.cleared") {
        HandleInputAudioBufferCleared(event);
    } else if (event_type == "input_audio_buffer.speech_started") {
        HandleInputAudioBufferSpeechStarted(event);
    } else if (event_type == "input_audio_buffer.speech_stopped") {
        HandleInputAudioBufferSpeechStopped(event);
    } else if (event_type == "conversation.item.created") {
        HandleConversationItemCreated(event);
    } else if (event_type == "conversation.item.deleted") {
        HandleConversationItemDeleted(event);
    } else if (event_type == "response.created") {
        HandleResponseCreated(event);
    } else if (event_type == "response.done") {
        HandleResponseDone(event);
    } else if (event_type == "response.output_item.added") {
        HandleResponseOutputItemAdded(event);
    } else if (event_type == "response.output_item.done") {
        HandleResponseOutputItemDone(event);
    } else if (event_type == "response.content_part.added") {
        HandleResponseContentPartAdded(event);
    } else if (event_type == "response.content_part.done") {
        HandleResponseContentPartDone(event);
    } else if (event_type == "response.audio_transcript.delta") {
        HandleResponseAudioTranscriptDelta(event);
    } else if (event_type == "response.audio_transcript.done") {
        HandleResponseAudioTranscriptDone(event);
    } else if (event_type == "response.audio.delta") {
        HandleResponseAudioDelta(event);
    } else if (event_type == "response.audio.done") {
        HandleResponseAudioDone(event);
    } else if (event_type == "rate_limits.updated") {
        HandleRateLimitsUpdated(event);
    } else if (event_type == "error") {
        HandleError(event);
    } else {
        ESP_LOGW(TAG, "Unknown event type: %s", event_type.c_str());
    }

    if (on_incoming_json_ != nullptr) {
        on_incoming_json_(event);
    }
}

void RealtimeProtocol::HandleSessionCreated(const cJSON* event) {
    ESP_LOGI(TAG, "Session created");
    auto session = cJSON_GetObjectItem(event, "session");
    if (cJSON_IsObject(session)) {
        auto id = cJSON_GetObjectItem(session, "id");
        if (cJSON_IsString(id)) {
            session_id_ = id->valuestring;
            ESP_LOGI(TAG, "Session ID: %s", session_id_.c_str());
        }
    }
    
    session_created_ = true;
    xEventGroupSetBits(event_group_handle_, REALTIME_PROTOCOL_SESSION_CREATED_EVENT);
}

void RealtimeProtocol::HandleSessionUpdated(const cJSON* event) {
    ESP_LOGI(TAG, "Session updated");
}

void RealtimeProtocol::HandleInputAudioBufferCommitted(const cJSON* event) {
    ESP_LOGI(TAG, "Input audio buffer committed");
}

void RealtimeProtocol::HandleInputAudioBufferCleared(const cJSON* event) {
    ESP_LOGI(TAG, "Input audio buffer cleared");
}

void RealtimeProtocol::HandleInputAudioBufferSpeechStarted(const cJSON* event) {
    ESP_LOGI(TAG, "Speech started detected");
}

void RealtimeProtocol::HandleInputAudioBufferSpeechStopped(const cJSON* event) {
    ESP_LOGI(TAG, "Speech stopped detected");
}

void RealtimeProtocol::HandleConversationItemCreated(const cJSON* event) {
    ESP_LOGI(TAG, "Conversation item created");
}

void RealtimeProtocol::HandleConversationItemDeleted(const cJSON* event) {
    ESP_LOGI(TAG, "Conversation item deleted");
}

void RealtimeProtocol::HandleResponseCreated(const cJSON* event) {
    ESP_LOGI(TAG, "Response created");
}

void RealtimeProtocol::HandleResponseDone(const cJSON* event) {
    ESP_LOGI(TAG, "Response done");
}

void RealtimeProtocol::HandleResponseOutputItemAdded(const cJSON* event) {
    ESP_LOGI(TAG, "Response output item added");
}

void RealtimeProtocol::HandleResponseOutputItemDone(const cJSON* event) {

    ESP_LOGI(TAG, "Response output item done");
}

void RealtimeProtocol::HandleResponseContentPartAdded(const cJSON* event) {
    ESP_LOGI(TAG, "Response content part added");
}

void RealtimeProtocol::HandleResponseContentPartDone(const cJSON* event) {
    ESP_LOGI(TAG, "Response content part done");
}

void RealtimeProtocol::HandleResponseAudioTranscriptDelta(const cJSON* event) {
    ESP_LOGI(TAG, "Response audio transcript delta");
}

void RealtimeProtocol::HandleResponseAudioTranscriptDone(const cJSON* event) {
    ESP_LOGI(TAG, "Response audio transcript done");
}

void RealtimeProtocol::HandleResponseAudioDelta(const cJSON* event) {
    auto delta = cJSON_GetObjectItem(event, "delta");
    if (cJSON_IsString(delta) && on_incoming_audio_ != nullptr) {
        // Decode Base64 to get PCM16 data
        std::vector<uint8_t> pcm_bytes = DecodeAudioFromBase64(delta->valuestring);
        if (pcm_bytes.empty()) {
            ESP_LOGW(TAG, "Received empty audio delta");
            return;
        }
        
        // Convert bytes back to PCM16 samples (little-endian)
        std::vector<int16_t> pcm_samples;
        pcm_samples.reserve(pcm_bytes.size() / 2);
        for (size_t i = 0; i + 1 < pcm_bytes.size(); i += 2) {
            int16_t sample = pcm_bytes[i] | (pcm_bytes[i + 1] << 8);
            pcm_samples.push_back(sample);
        }
        
        ESP_LOGI(TAG, "Received %zu PCM samples (%zu bytes)", pcm_samples.size(), pcm_bytes.size());
        
        // Resample from 24kHz to 16kHz if needed
        std::vector<int16_t> resampled_pcm;
        if (output_sample_rate_ != opus_encoder_->sample_rate()) {
            // Configure output resampler if not already configured
            static bool output_resampler_configured = false;
            if (!output_resampler_configured) {
                output_resampler_.Configure(output_sample_rate_, opus_encoder_->sample_rate());
                output_resampler_configured = true;
                ESP_LOGI(TAG, "Configured output resampler from %dHz to %dHz", 
                         output_sample_rate_, opus_encoder_->sample_rate());
            }
            
            // Resample the audio
            int target_size = output_resampler_.GetOutputSamples(pcm_samples.size());
            resampled_pcm.resize(target_size);
            output_resampler_.Process(pcm_samples.data(), pcm_samples.size(), resampled_pcm.data());
            
            ESP_LOGI(TAG, "Resampled output audio from %zu to %zu samples", pcm_samples.size(), resampled_pcm.size());
        } else {
            resampled_pcm = std::move(pcm_samples);
        }
        
        // Accumulate PCM samples in output buffer
        output_pcm_buffer_.insert(output_pcm_buffer_.end(), resampled_pcm.begin(), resampled_pcm.end());
        
        // Calculate samples per OPUS frame: 16kHz * 60ms = 960 samples
        const size_t samples_per_frame = opus_encoder_->sample_rate() * opus_encoder_->duration_ms() / 1000;
        
        // Encode when we have enough samples for a full OPUS frame
        while (output_pcm_buffer_.size() >= samples_per_frame) {
            std::vector<int16_t> frame_samples(output_pcm_buffer_.begin(), 
                                             output_pcm_buffer_.begin() + samples_per_frame);
            output_pcm_buffer_.erase(output_pcm_buffer_.begin(), 
                                   output_pcm_buffer_.begin() + samples_per_frame);
            
            // Encode PCM16 to OPUS
            opus_encoder_->Encode(std::move(frame_samples), [this](std::vector<uint8_t>&& opus_data) {
                if (!opus_data.empty()) {
                    AudioStreamPacket packet{
                        .sample_rate = opus_encoder_->sample_rate(),
                        .frame_duration = opus_encoder_->duration_ms(),
                        .timestamp = 0,
                        .payload = std::move(opus_data)
                    };
                    
                    ESP_LOGI(TAG, "Encoded %zu bytes of OPUS audio", packet.payload.size());
                    on_incoming_audio_(std::move(packet));
                }
            });
        }
    }
}

void RealtimeProtocol::HandleResponseAudioDone(const cJSON* event) {
    ESP_LOGI(TAG, "Response audio done");
}

void RealtimeProtocol::HandleRateLimitsUpdated(const cJSON* event) {
    ESP_LOGI(TAG, "Rate limits updated");
}

void RealtimeProtocol::HandleError(const cJSON* event) {
    auto error = cJSON_GetObjectItem(event, "error");
    if (cJSON_IsObject(error)) {
        auto message = cJSON_GetObjectItem(error, "message");
        if (cJSON_IsString(message)) {
            ESP_LOGE(TAG, "OpenAI API Error: %s", message->valuestring);
            SetError(message->valuestring);
        }
    }
}

std::string RealtimeProtocol::EncodeAudioToBase64(const std::vector<uint8_t>& audio_data) {
    if (audio_data.empty()) {
        return "";
    }
    
    size_t encoded_len = 0;
    // Get required size for base64 encoding
    mbedtls_base64_encode(nullptr, 0, &encoded_len, audio_data.data(), audio_data.size());
    
    std::string encoded_data;
    encoded_data.resize(encoded_len);
    
    int ret = mbedtls_base64_encode((unsigned char*)encoded_data.data(), encoded_len, &encoded_len,
                                   audio_data.data(), audio_data.size());
    
    if (ret != 0) {
        ESP_LOGE(TAG, "Base64 encoding failed");
        return "";
    }
    
    encoded_data.resize(encoded_len);
    return encoded_data;
}

std::vector<uint8_t> RealtimeProtocol::DecodeAudioFromBase64(const std::string& base64_audio) {
    if (base64_audio.empty()) {
        return {};
    }
    
    size_t decoded_len = 0;
    // Get required size for base64 decoding
    mbedtls_base64_decode(nullptr, 0, &decoded_len,
                         (const unsigned char*)base64_audio.c_str(), base64_audio.length());
    
    std::vector<uint8_t> decoded_data(decoded_len);
    
    int ret = mbedtls_base64_decode(decoded_data.data(), decoded_len, &decoded_len,
                                   (const unsigned char*)base64_audio.c_str(), base64_audio.length());
    
    if (ret != 0) {
        ESP_LOGE(TAG, "Base64 decoding failed");
        return {};
    }
    
    decoded_data.resize(decoded_len);
    return decoded_data;
}

std::string RealtimeProtocol::CreateSessionUpdateMessage(const cJSON* config) {
    cJSON* root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "type", "session.update");
    
    cJSON* session = cJSON_CreateObject();
    
    if (config != nullptr) {
        // Merge provided config
        cJSON* item = nullptr;
        cJSON_ArrayForEach(item, config) {
            cJSON_AddItemToObject(session, item->string, cJSON_Duplicate(item, true));
        }
    } else {
        // Default session configuration
        //cJSON_AddStringToObject(session, "model", model_.c_str());
        
        cJSON* modalities = cJSON_CreateArray();
        cJSON_AddItemToArray(modalities, cJSON_CreateString("text"));
        //cJSON_AddItemToArray(modalities, cJSON_CreateString("audio"));
        cJSON_AddItemToObject(session, "modalities", modalities);

        cJSON* voice = cJSON_CreateObject();
        cJSON_AddStringToObject(voice, "name", "zh-CN-XiaoxiaoMultilingualNeural");
        cJSON_AddStringToObject(voice, "type", "azure-standard");
        //cJSON_AddItemToObject(session, "voice", voice);

        //cJSON_AddStringToObject(session, "input_audio_format", input_audio_format_.c_str());
        //cJSON_AddStringToObject(session, "output_audio_format", output_audio_format_.c_str());
        
        cJSON* input_audio_transcription = cJSON_CreateObject();
        cJSON_AddBoolToObject(input_audio_transcription, "enabled", false);
        //cJSON_AddItemToObject(session, "input_audio_transcription", input_audio_transcription);
        
        cJSON* turn_detection = cJSON_CreateObject();
        cJSON_AddStringToObject(turn_detection, "type", "server_vad");
        cJSON_AddNumberToObject(turn_detection, "threshold", 0.5);
        cJSON_AddNumberToObject(turn_detection, "prefix_padding_ms", 300);
        cJSON_AddNumberToObject(turn_detection, "silence_duration_ms", 200);
        cJSON_AddItemToObject(session, "turn_detection", turn_detection);
    }
    
    cJSON_AddItemToObject(root, "session", session);
    
    char* json_str = cJSON_PrintUnformatted(root);
    std::string message(json_str);
    cJSON_free(json_str);
    cJSON_Delete(root);
    
    return message;
}

std::string RealtimeProtocol::CreateInputAudioBufferAppendMessage(const std::string& base64_audio) {
    cJSON* root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "type", "input_audio_buffer.append");
    cJSON_AddStringToObject(root, "audio", base64_audio.c_str());
    
    char* json_str = cJSON_PrintUnformatted(root);
    std::string message(json_str);
    cJSON_free(json_str);
    cJSON_Delete(root);
    
    return message;
}

void RealtimeProtocol::SendSessionUpdate(const cJSON* config) {
    ESP_LOGI(TAG, "Sending session update");
    std::string message = CreateSessionUpdateMessage(config);
    ESP_LOGI(TAG, "Session update message: %s", message.c_str());
    SendText(message);
    ESP_LOGI(TAG, "Session update sent");
}

void RealtimeProtocol::SendInputAudioBufferCommit() {
    cJSON* root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "type", "input_audio_buffer.commit");
    
    char* json_str = cJSON_PrintUnformatted(root);
    std::string message(json_str);
    cJSON_free(json_str);
    cJSON_Delete(root);
    
    SendText(message);
}

void RealtimeProtocol::SendInputAudioBufferClear() {
    cJSON* root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "type", "input_audio_buffer.clear");
    
    char* json_str = cJSON_PrintUnformatted(root);
    std::string message(json_str);
    cJSON_free(json_str);
    cJSON_Delete(root);
    
    SendText(message);
    audio_buffer_.clear();
}

void RealtimeProtocol::SendResponseCreate(const cJSON* response_config) {
    cJSON* root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "type", "response.create");
    
    if (response_config != nullptr) {
        cJSON_AddItemToObject(root, "response", cJSON_Duplicate(response_config, true));
    }
    
    char* json_str = cJSON_PrintUnformatted(root);
    std::string message(json_str);
    cJSON_free(json_str);
    cJSON_Delete(root);
    
    SendText(message);
}

void RealtimeProtocol::SendResponseCancel() {
    cJSON* root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "type", "response.cancel");
    
    char* json_str = cJSON_PrintUnformatted(root);
    std::string message(json_str);
    cJSON_free(json_str);
    cJSON_Delete(root);
    
    SendText(message);
}

void RealtimeProtocol::SendConversationItemCreate(const std::string& item_type, const std::string& content) {
    cJSON* root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "type", "conversation.item.create");
    
    cJSON* item = cJSON_CreateObject();
    cJSON_AddStringToObject(item, "type", item_type.c_str());
    
    if (item_type == "message") {
        cJSON_AddStringToObject(item, "role", "user");
        cJSON* content_array = cJSON_CreateArray();
        cJSON* content_item = cJSON_CreateObject();
        cJSON_AddStringToObject(content_item, "type", "input_text");
        cJSON_AddStringToObject(content_item, "text", content.c_str());
        cJSON_AddItemToArray(content_array, content_item);
        cJSON_AddItemToObject(item, "content", content_array);
    }
    
    cJSON_AddItemToObject(root, "item", item);
    
    char* json_str = cJSON_PrintUnformatted(root);
    std::string message(json_str);
    cJSON_free(json_str);
    cJSON_Delete(root);
    
    SendText(message);
}

void RealtimeProtocol::SendConversationItemDelete(const std::string& item_id) {
    cJSON* root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "type", "conversation.item.delete");
    cJSON_AddStringToObject(root, "item_id", item_id.c_str());
    
    char* json_str = cJSON_PrintUnformatted(root);
    std::string message(json_str);
    cJSON_free(json_str);
    cJSON_Delete(root);
    
    SendText(message);
}

// Convenience methods implementation
void RealtimeProtocol::ConfigureVoice(const std::string& voice) {
    cJSON* config = cJSON_CreateObject();
    cJSON_AddStringToObject(config, "voice", voice.c_str());
    SendSessionUpdate(config);
    cJSON_Delete(config);
}

void RealtimeProtocol::ConfigureTemperature(double temperature) {
    cJSON* config = cJSON_CreateObject();
    cJSON_AddNumberToObject(config, "temperature", temperature);
    SendSessionUpdate(config);
    cJSON_Delete(config);
}

void RealtimeProtocol::ConfigureTurnDetection(bool enabled, double threshold, 
                                            int prefix_padding_ms, int silence_duration_ms) {
    cJSON* config = cJSON_CreateObject();
    if (enabled) {
        cJSON* turn_detection = cJSON_CreateObject();
        cJSON_AddStringToObject(turn_detection, "type", "server_vad");
        cJSON_AddNumberToObject(turn_detection, "threshold", threshold);
        cJSON_AddNumberToObject(turn_detection, "prefix_padding_ms", prefix_padding_ms);
        cJSON_AddNumberToObject(turn_detection, "silence_duration_ms", silence_duration_ms);
        cJSON_AddItemToObject(config, "turn_detection", turn_detection);
    } else {
        cJSON_AddNullToObject(config, "turn_detection");
    }
    SendSessionUpdate(config);
    cJSON_Delete(config);
}

void RealtimeProtocol::EnableInputTranscription(bool enabled) {
    cJSON* config = cJSON_CreateObject();
    cJSON* transcription = cJSON_CreateObject();
    cJSON_AddBoolToObject(transcription, "enabled", enabled);
    cJSON_AddItemToObject(config, "input_audio_transcription", transcription);
    SendSessionUpdate(config);
    cJSON_Delete(config);
}

void RealtimeProtocol::SetInstructions(const std::string& instructions) {
    cJSON* config = cJSON_CreateObject();
    cJSON_AddStringToObject(config, "instructions", instructions.c_str());
    SendSessionUpdate(config);
    cJSON_Delete(config);
}

// Override base protocol methods for OpenAI Realtime API
void RealtimeProtocol::SendWakeWordDetected(const std::string& wake_word) {
    ESP_LOGI(TAG, "Wake word detected: %s", wake_word.c_str());
    // For realtime API, we could interrupt the current response
    SendResponseCancel();
}

void RealtimeProtocol::SendStartListening(ListeningMode mode) {
    ESP_LOGI(TAG, "Start listening mode: %d", mode);
    // For realtime API, listening is continuous via server VAD
    // We can enable/disable turn detection based on mode
    if (mode == kListeningModeRealtime) {
        ConfigureTurnDetection(true);
    } else {
        ConfigureTurnDetection(false);
    }
}

void RealtimeProtocol::SendStopListening() {
    ESP_LOGI(TAG, "Stop listening");
    // Commit the current audio buffer and generate response
    SendInputAudioBufferCommit();
    SendResponseCreate();
}

void RealtimeProtocol::SendAbortSpeaking(AbortReason reason) {
    ESP_LOGI(TAG, "Abort speaking, reason: %d", reason);
    // Cancel current response generation
    SendResponseCancel();
    
    if (reason == kAbortReasonWakeWordDetected) {
        // Clear audio buffer since we detected wake word
        SendInputAudioBufferClear();
    }
}
