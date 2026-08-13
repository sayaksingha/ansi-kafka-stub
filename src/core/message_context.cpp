#include "kafka_pipeline/core/message_context.h"

namespace kafka_pipeline {

MessageContext::MessageContext(const std::string& raw_message,
                               const std::string& source_topic,
                               int32_t partition,
                               int64_t offset,
                               int64_t timestamp)
    : raw_message_(raw_message)
    , source_topic_(source_topic)
    , partition_(partition)
    , offset_(offset)
    , timestamp_(timestamp)
    , output_message_(raw_message)  // default output = raw input
    , output_set_(false) {}

// ── Immutable source data ────────────────────────────

const std::string& MessageContext::raw_message() const { return raw_message_; }
const std::string& MessageContext::source_topic() const { return source_topic_; }
int32_t MessageContext::partition() const { return partition_; }
int64_t MessageContext::offset() const { return offset_; }
int64_t MessageContext::timestamp() const { return timestamp_; }

// ── JSON parsing ─────────────────────────────────────

bool MessageContext::parse_json() {
    if (json_parsed_) return true;
    try {
        parsed_json_ = nlohmann::json::parse(raw_message_);
        json_parsed_ = true;
        return true;
    } catch (const nlohmann::json::parse_error&) {
        json_parsed_ = false;
        return false;
    }
}

nlohmann::json& MessageContext::json() { return parsed_json_; }
const nlohmann::json& MessageContext::json() const { return parsed_json_; }
bool MessageContext::is_json_parsed() const { return json_parsed_; }

// ── Drop control ─────────────────────────────────────

void MessageContext::drop(const std::string& reason) {
    dropped_ = true;
    drop_reason_ = reason;
}

bool MessageContext::is_dropped() const { return dropped_; }
const std::string& MessageContext::drop_reason() const { return drop_reason_; }

// ── Output message ───────────────────────────────────

void MessageContext::set_output(const std::string& message) {
    output_message_ = message;
    output_set_ = true;
}

const std::string& MessageContext::output_message() const {
    return output_set_ ? output_message_ : raw_message_;
}

// ── Extensible properties bag ────────────────────────

void MessageContext::set_property(const std::string& key, const std::string& value) {
    properties_[key] = value;
}

std::string MessageContext::get_property(const std::string& key) const {
    auto it = properties_.find(key);
    return (it != properties_.end()) ? it->second : "";
}

bool MessageContext::has_property(const std::string& key) const {
    return properties_.find(key) != properties_.end();
}

}  // namespace kafka_pipeline
