#ifndef _REALTIME_PROTOCOL_H_
#define _REALTIME_PROTOCOL_H_

#include "protocol.h"

#include <opus_encoder.h>
#include <opus_decoder.h>
#include <opus_resampler.h>
#include <web_socket.h>
#include <freertos/FreeRTOS.h>
#include <freertos/event_groups.h>
#include <string>
#include <mbedtls/base64.h>
#include <memory>

#define REALTIME_PROTOCOL_SESSION_CREATED_EVENT (1 << 0)

class RealtimeProtocol : public Protocol {
public:
    RealtimeProtocol();
    ~RealtimeProtocol();

    bool Start() override;
    bool SendAudio(const AudioStreamPacket& packet) override;
    bool OpenAudioChannel() override;
    void CloseAudioChannel() override;
    bool IsAudioChannelOpened() const override;

    // Override base protocol methods for OpenAI Realtime API
    void SendWakeWordDetected(const std::string& wake_word) override;
    void SendStartListening(ListeningMode mode) override;
    void SendStopListening() override;
    void SendAbortSpeaking(AbortReason reason) override;

    // OpenAI Realtime API specific methods
    void SendSessionUpdate(const cJSON* config = nullptr);
    void SendInputAudioBufferCommit();
    void SendInputAudioBufferClear();
    void SendResponseCreate(const cJSON* response_config = nullptr);
    void SendResponseCancel();
    void SendConversationItemCreate(const std::string& item_type, const std::string& content);
    void SendConversationItemDelete(const std::string& item_id);

    // Convenience methods
    void ConfigureVoice(const std::string& voice = "alloy");
    void ConfigureTemperature(double temperature = 0.8);
    void ConfigureTurnDetection(bool enabled = true, double threshold = 0.5, 
                               int prefix_padding_ms = 300, int silence_duration_ms = 200);
    void EnableInputTranscription(bool enabled = false);
    void SetInstructions(const std::string& instructions);

private:
    EventGroupHandle_t event_group_handle_;
    WebSocket* websocket_ = nullptr;
    std::string api_key_;
    std::string model_ = "gpt-4o-realtime-preview-2024-10-01";
    
    // Session state
    bool session_created_ = false;
    std::string input_audio_format_ = "pcm16";
    std::string output_audio_format_ = "pcm16";
    int input_sample_rate_ = 24000;
    int output_sample_rate_ = 24000;

    // Audio processing
    std::unique_ptr<OpusDecoderWrapper> opus_decoder_;
    std::unique_ptr<OpusEncoderWrapper> opus_encoder_;
    OpusResampler resampler_;
    OpusResampler output_resampler_; // For resampling received audio from 24kHz to 16kHz
    std::vector<uint8_t> audio_buffer_;
    std::vector<int16_t> output_pcm_buffer_; // Buffer for accumulating received PCM samples
    size_t audio_buffer_size_limit_ = 64 * 1024; // 64KB limit to prevent WebSocket buffer overflow
    
    void HandleRealtimeEvent(const cJSON* event);
    void HandleSessionCreated(const cJSON* event);
    void HandleSessionUpdated(const cJSON* event);
    void HandleInputAudioBufferCommitted(const cJSON* event);
    void HandleInputAudioBufferCleared(const cJSON* event);
    void HandleInputAudioBufferSpeechStarted(const cJSON* event);
    void HandleInputAudioBufferSpeechStopped(const cJSON* event);
    void HandleConversationItemCreated(const cJSON* event);
    void HandleConversationItemDeleted(const cJSON* event);
    void HandleResponseCreated(const cJSON* event);
    void HandleResponseDone(const cJSON* event);
    void HandleResponseOutputItemAdded(const cJSON* event);
    void HandleResponseOutputItemDone(const cJSON* event);
    void HandleResponseContentPartAdded(const cJSON* event);
    void HandleResponseContentPartDone(const cJSON* event);
    void HandleResponseAudioTranscriptDelta(const cJSON* event);
    void HandleResponseAudioTranscriptDone(const cJSON* event);
    void HandleResponseAudioDelta(const cJSON* event);
    void HandleResponseAudioDone(const cJSON* event);
    void HandleRateLimitsUpdated(const cJSON* event);
    void HandleError(const cJSON* event);

    bool SendText(const std::string& text) override;
    std::string EncodeAudioToBase64(const std::vector<uint8_t>& audio_data);
    std::vector<uint8_t> DecodeAudioFromBase64(const std::string& base64_audio);
    std::string CreateSessionUpdateMessage(const cJSON* config = nullptr);
    std::string CreateInputAudioBufferAppendMessage(const std::string& base64_audio);
};

#endif
