#include "kafka_pipeline/config/config_loader.h"
#include "kafka_pipeline/config/ini_parser.h"

#include <iostream>
#include <stdexcept>

namespace kafka_pipeline {

namespace {

// App-level keys that should NOT be forwarded to librdkafka
const std::vector<std::string> kConsumerAppKeys = {"topic"};
const std::vector<std::string> kProducerAppKeys = {"topic", "retry.count", "retry.backoff.ms"};

bool is_app_key(const std::string& key, const std::vector<std::string>& app_keys) {
    for (const auto& ak : app_keys) {
        if (key == ak) return true;
    }
    return false;
}

int safe_stoi(const std::string& val, int default_val) {
    try {
        return std::stoi(val);
    } catch (...) {
        return default_val;
    }
}

}  // namespace

AppConfig ConfigLoader::load(const std::string& filepath) {
    auto ini_data = IniParser::parse(filepath);
    AppConfig config;

    // ── Parse [consumer] section ─────────────────────
    if (ini_data.find("consumer") == ini_data.end()) {
        throw std::runtime_error("ConfigLoader: missing [consumer] section");
    }

    auto& consumer_section = ini_data["consumer"];
    config.consumer.topic = consumer_section["topic"];
    if (config.consumer.topic.empty()) {
        throw std::runtime_error("ConfigLoader: consumer.topic is required");
    }

    for (auto& [key, value] : consumer_section) {
        if (!is_app_key(key, kConsumerAppKeys)) {
            config.consumer.kafka_props[key] = value;
        }
    }

    // ── Parse [producer.*] sections ──────────────────
    for (auto& [section_name, section_data] : ini_data) {
        // Match sections starting with "producer."
        if (section_name.rfind("producer.", 0) != 0) continue;

        std::string producer_name = section_name.substr(9);  // after "producer."
        if (producer_name.empty()) {
            std::cerr << "ConfigLoader: skipping empty producer name in ["
                      << section_name << "]\n";
            continue;
        }

        ProducerConfig pc;
        pc.name  = producer_name;
        pc.topic = section_data.count("topic") ? section_data.at("topic") : "";

        if (section_data.count("retry.count")) {
            pc.retry_count = safe_stoi(section_data.at("retry.count"), 3);
        }
        if (section_data.count("retry.backoff.ms")) {
            pc.retry_backoff_ms = safe_stoi(section_data.at("retry.backoff.ms"), 100);
        }

        for (auto& [key, value] : section_data) {
            if (!is_app_key(key, kProducerAppKeys)) {
                pc.kafka_props[key] = value;
            }
        }

        config.producers[producer_name] = std::move(pc);
    }

    if (config.producers.empty()) {
        std::cerr << "ConfigLoader: WARNING — no [producer.*] sections found\n";
    }

    // ── Parse [routing] section ──────────────────────
    if (ini_data.find("routing") != ini_data.end()) {
        auto& routing_section = ini_data["routing"];
        config.routing.strategy = routing_section.count("strategy")
                                    ? routing_section["strategy"]
                                    : "broadcast";

        if (routing_section.count("target")) {
            config.routing.single_target = routing_section["target"];
        }
    } else {
        config.routing.strategy = "broadcast";
    }

    // ── Parse [routing.rule.*] sections ──────────────
    for (auto& [section_name, section_data] : ini_data) {
        if (section_name.rfind("routing.rule.", 0) != 0) continue;

        RoutingRuleConfig rule;
        rule.field     = section_data.count("field")     ? section_data.at("field")     : "";
        rule.operation = section_data.count("operation") ? section_data.at("operation") : "equals";
        rule.value     = section_data.count("value")     ? section_data.at("value")     : "";
        rule.target    = section_data.count("target")    ? section_data.at("target")    : "";

        if (!rule.field.empty() && !rule.target.empty()) {
            config.routing.rules.push_back(std::move(rule));
        }
    }

    // ── Parse [dialogue] section ────────────────────
    if (ini_data.find("dialogue") != ini_data.end()) {
        auto& dialogue_section = ini_data["dialogue"];
        if (dialogue_section.count("default_mode")) {
            config.dialogue.default_mode = dialogue_section["default_mode"];
        }
    }

    // ── Parse [dialogue.begin] section ──────────────
    if (ini_data.find("dialogue.begin") != ini_data.end()) {
        auto& b = ini_data["dialogue.begin"];
        auto& bc = config.dialogue.begin_msg;

        // Routing
        if (b.count("routing.stackId"))    bc.routing_stack_id    = b["routing.stackId"];
        if (b.count("routing.appId"))      bc.routing_app_id      = b["routing.appId"];
        if (b.count("routing.replyTopic")) bc.routing_reply_topic = b["routing.replyTopic"];
        if (b.count("routing.partition"))  bc.routing_partition   = safe_stoi(b["routing.partition"], 0);

        // Originating address
        if (b.count("orig.addressIndicator")) bc.orig_address.address_indicator = safe_stoi(b["orig.addressIndicator"], 18);
        if (b.count("orig.subsystemNumber"))  bc.orig_address.subsystem_number  = safe_stoi(b["orig.subsystemNumber"], 8);
        if (b.count("orig.pointCode"))        bc.orig_address.point_code        = safe_stoi(b["orig.pointCode"], 3000);
        if (b.count("orig.natureOfAddress"))   bc.orig_address.nature_of_address = safe_stoi(b["orig.natureOfAddress"], 4);
        if (b.count("orig.translationType"))   bc.orig_address.translation_type  = safe_stoi(b["orig.translationType"], 0);
        if (b.count("orig.numberingPlan"))     bc.orig_address.numbering_plan    = safe_stoi(b["orig.numberingPlan"], 1);
        if (b.count("orig.encodingScheme"))    bc.orig_address.encoding_scheme   = safe_stoi(b["orig.encodingScheme"], 1);
        if (b.count("orig.digits"))            bc.orig_address.digits            = b["orig.digits"];

        // Destination address
        if (b.count("dest.addressIndicator")) bc.dest_address.address_indicator = safe_stoi(b["dest.addressIndicator"], 18);
        if (b.count("dest.subsystemNumber"))  bc.dest_address.subsystem_number  = safe_stoi(b["dest.subsystemNumber"], 6);
        if (b.count("dest.pointCode"))        bc.dest_address.point_code        = safe_stoi(b["dest.pointCode"], 12017);
        if (b.count("dest.natureOfAddress"))   bc.dest_address.nature_of_address = safe_stoi(b["dest.natureOfAddress"], 4);
        if (b.count("dest.translationType"))   bc.dest_address.translation_type  = safe_stoi(b["dest.translationType"], 0);
        if (b.count("dest.numberingPlan"))     bc.dest_address.numbering_plan    = safe_stoi(b["dest.numberingPlan"], 1);
        if (b.count("dest.encodingScheme"))    bc.dest_address.encoding_scheme   = safe_stoi(b["dest.encodingScheme"], 1);
        if (b.count("dest.digits"))            bc.dest_address.digits            = b["dest.digits"];

        // SSN
        if (b.count("ssn")) bc.ssn = safe_stoi(b["ssn"], 8);

        // Application context
        if (b.count("applicationContext")) bc.application_context = b["applicationContext"];

        // Operation
        if (b.count("operation.family"))  bc.operation_family  = safe_stoi(b["operation.family"], 0);
        if (b.count("operation.code"))    bc.operation_code    = safe_stoi(b["operation.code"], 45);
        if (b.count("operation.name"))    bc.operation_name    = b["operation.name"];
        if (b.count("operation.timeout")) bc.operation_timeout = safe_stoi(b["operation.timeout"], 30);

        // Parameters
        if (b.count("param.msisdn"))               bc.param_msisdn          = b["param.msisdn"];
        if (b.count("param.serviceCentreAddress"))  bc.param_service_centre  = b["param.serviceCentreAddress"];
        if (b.count("param.sm_rp_pri"))             bc.param_sm_rp_pri       = (b["param.sm_rp_pri"] == "true");
        // Load generation
        if (b.count("load.tps"))                   bc.load_tps              = safe_stoi(b["load.tps"], 7000);
        if (b.count("load.threads"))               bc.load_threads          = safe_stoi(b["load.threads"], 4);
        if (b.count("load.producers"))             bc.load_producers        = safe_stoi(b["load.producers"], 4);

    }

    std::cout << "[ConfigLoader] Loaded: consumer.topic=" << config.consumer.topic
              << ", producers=" << config.producers.size()
              << ", routing.strategy=" << config.routing.strategy
              << ", dialogue.mode=" << config.dialogue.default_mode << "\n";

    return config;
}

}  // namespace kafka_pipeline
