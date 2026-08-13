#ifndef KAFKA_PIPELINE_CORE_MESSAGE_CONTEXT_H_
#define KAFKA_PIPELINE_CORE_MESSAGE_CONTEXT_H_

#include <cstdint>
#include <map>
#include <string>
#include <nlohmann/json.hpp>

namespace kafka_pipeline {

/// Rich context object that carries a message through the entire pipeline.
/// Created per consumed message. Flows through processor decorators and
/// publish strategies. Decorators can read, modify, enrich, or drop it.
class MessageContext {
public:
    MessageContext() = default;

    /// Construct with raw Kafka payload and metadata.
    explicit MessageContext(const std::string& raw_message,
                            const std::string& source_topic = "",
                            int32_t partition = -1,
                            int64_t offset = -1,
                            int64_t timestamp = 0);

    // ── Immutable source data ────────────────────────

    const std::string& raw_message() const;
    const std::string& source_topic() const;
    int32_t partition() const;
    int64_t offset() const;
    int64_t timestamp() const;

    // ── JSON parsing ─────────────────────────────────

    /// Attempt to parse raw_message_ as JSON. Returns true on success.
    /// Caches the result — subsequent calls return cached parsed_json_.
    bool parse_json();

    /// Access parsed JSON. Call parse_json() first.
    nlohmann::json& json();
    const nlohmann::json& json() const;

    /// Check if JSON was successfully parsed.
    bool is_json_parsed() const;

    // ── Drop control ─────────────────────────────────

    /// Mark this message to be skipped (not produced).
    void drop(const std::string& reason = "");

    /// Check if message has been dropped.
    bool is_dropped() const;

    /// Get the drop reason.
    const std::string& drop_reason() const;

    // ── Output message ───────────────────────────────

    /// Set the output message (what will be produced).
    /// If never called, output defaults to raw_message_.
    void set_output(const std::string& message);

    /// Get the output message.
    const std::string& output_message() const;

    // ── Extensible properties bag ────────────────────

    /// Set a key-value property. Any decorator can use this to pass
    /// data to downstream decorators without modifying this class.
    void set_property(const std::string& key, const std::string& value);

    /// Get a property value. Returns empty string if not found.
    std::string get_property(const std::string& key) const;

    /// Check if a property exists.
    bool has_property(const std::string& key) const;

private:
    // Source (immutable after construction)
    std::string raw_message_;
    std::string source_topic_;
    int32_t     partition_  = -1;
    int64_t     offset_     = -1;
    int64_t     timestamp_  = 0;

    // Parsed JSON (lazy)
    nlohmann::json parsed_json_;
    bool           json_parsed_ = false;

    // Processing state
    bool        dropped_     = false;
    std::string drop_reason_;
    std::string output_message_;
    bool        output_set_  = false;

    // Extensible properties
    std::map<std::string, std::string> properties_;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_CORE_MESSAGE_CONTEXT_H_
