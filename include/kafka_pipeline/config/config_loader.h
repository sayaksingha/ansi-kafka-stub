#ifndef KAFKA_PIPELINE_CONFIG_CONFIG_LOADER_H_
#define KAFKA_PIPELINE_CONFIG_CONFIG_LOADER_H_

#include <map>
#include <string>
#include <vector>

namespace kafka_pipeline {

/// Kafka-specific configuration extracted from INI (topic is separated from kafka props).
struct ConsumerConfig {
    std::string topic;
    std::map<std::string, std::string> kafka_props;  // forwarded directly to librdkafka
};

/// Producer configuration with app-level fields separated from kafka props.
struct ProducerConfig {
    std::string name;           // derived from section name: [producer.NAME]
    std::string topic;
    int         retry_count   = 3;
    int         retry_backoff_ms = 100;
    std::map<std::string, std::string> kafka_props;
};

/// SCCP address configuration (used in BEGIN message template).
struct SccpAddressConfig {
    int  address_indicator = 18;
    int  subsystem_number  = 8;
    int  point_code        = 3000;
    int  nature_of_address = 4;
    int  translation_type  = 0;
    int  numbering_plan    = 1;
    int  encoding_scheme   = 1;
    std::string digits     = "91119800123";
};

/// BEGIN message template configuration (read from [dialogue.begin]).
struct BeginMessageConfig {
    // Routing
    std::string routing_stack_id   = "A";
    std::string routing_app_id     = "X";
    std::string routing_reply_topic = "app.rx.X";
    int         routing_partition   = 0;

    // SCCP addresses
    SccpAddressConfig orig_address;
    SccpAddressConfig dest_address;

    // SSN
    int ssn = 8;

    // Application context
    std::string application_context = "040000010015030a";

    // MAP operation
    int         operation_family  = 0;
    int         operation_code    = 45;
    std::string operation_name    = "sendRoutingInfoForSM";
    int         operation_timeout = 30;

    // MAP parameters
    std::string param_msisdn               = "919876543210";
    std::string param_service_centre       = "91119800123";
    bool        param_sm_rp_pri            = true;
    int         load_tps                   = 7000;
    int         load_threads               = 4;
    int         load_producers             = 4;
};

/// Dialogue mode configuration.
struct DialogueConfig {
    std::string default_mode = "begin";  // begin | continue | end
    BeginMessageConfig begin_msg;        // template for TCAP_BEGIN messages
};

/// Routing rule for rule-based publish strategy.
struct RoutingRuleConfig {
    std::string field;       // JSON field path (e.g., "routing.appId")
    std::string operation;   // equals | starts_with | contains
    std::string value;       // value to match against
    std::string target;      // producer name to route to
};

/// Routing/publish strategy configuration.
struct RoutingConfig {
    std::string strategy;    // single | broadcast | rule_based
    std::string single_target;  // used when strategy=single
    std::vector<RoutingRuleConfig> rules;  // used when strategy=rule_based
};

/// Top-level application configuration.
struct AppConfig {
    ConsumerConfig consumer;
    std::map<std::string, ProducerConfig> producers;  // keyed by producer name
    RoutingConfig routing;
    DialogueConfig dialogue;
};

/// Loads and parses config.ini into typed AppConfig.
class ConfigLoader {
public:
    /// Load configuration from an INI file.
    /// @param filepath Path to the .ini file.
    /// @return Parsed AppConfig with all sections resolved.
    static AppConfig load(const std::string& filepath);
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_CONFIG_CONFIG_LOADER_H_
