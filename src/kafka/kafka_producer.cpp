#include "kafka_pipeline/kafka/kafka_producer.h"

#include <iostream>
#include <stdexcept>
#include <vector>
#include <memory>
#include <librdkafka/rdkafkacpp.h>

namespace kafka_pipeline {

// ── Delivery report callback ─────────────────────────

class DeliveryReportCb : public RdKafka::DeliveryReportCb {
public:
    void dr_cb(RdKafka::Message& message) override {
        if (message.err()) {
            std::cerr << "[KafkaProducer:DR] Delivery FAILED"
                      << " topic=" << message.topic_name()
                      << " err=" << message.errstr()
                      << "\n";
        }
    }
};

// Static callback instance (shared across all producers)
static DeliveryReportCb s_delivery_cb;



// ── KafkaProducer implementation ─────────────────────

KafkaProducer::KafkaProducer(const ProducerConfig& config)
    : config_(config) {}

KafkaProducer::~KafkaProducer() {
    if (producer_) {
        producer_->flush(5000);
        producer_.reset();
    }
}

void KafkaProducer::initialize() {
    if (initialized_) return;

    std::string errstr;

    // Create configuration
    std::unique_ptr<RdKafka::Conf> conf(
        RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));

    // Apply all kafka properties from config
    for (const auto& [key, value] : config_.kafka_props) {
        if (conf->set(key, value, errstr) != RdKafka::Conf::CONF_OK) {
            throw std::runtime_error(
                "KafkaProducer[" + config_.name + "]: failed to set config '"
                + key + "'='" + value + "': " + errstr);
        }
    }

    // Set delivery report callback
    if (conf->set("dr_cb", &s_delivery_cb, errstr) != RdKafka::Conf::CONF_OK) {
        std::cerr << "[KafkaProducer] Warning: could not set dr_cb: "
                  << errstr << "\n";
    }

    // Create producer instance
    RdKafka::Producer* raw_producer =
        RdKafka::Producer::create(conf.get(), errstr);
    if (!raw_producer) {
        throw std::runtime_error(
            "KafkaProducer[" + config_.name + "]: failed to create producer: "
            + errstr);
    }
    producer_.reset(raw_producer);
    initialized_ = true;

    std::cout << "[KafkaProducer] Initialized \"" << config_.name << "\""
              << " → topic=" << config_.topic << "\n";
}

bool KafkaProducer::produce(const std::string& message) {
    // Lazy initialization
    if (!initialized_) {
        try {
            initialize();
        } catch (const std::exception& e) {
            std::cerr << "[KafkaProducer] Init failed: " << e.what() << "\n";
            return false;
        }
    }

    // Produce the message
    RdKafka::ErrorCode err = producer_->produce(
        config_.topic,                              // topic
        RdKafka::Topic::PARTITION_UA,               // auto partition
        RdKafka::Producer::RK_MSG_COPY,             // copy payload
        const_cast<char*>(message.data()),           // payload
        message.size(),                              // payload size
        nullptr,                                     // key
        0,                                           // key size
        0,                                           // timestamp (auto)
        nullptr                                      // msg_opaque
    );

    if (err != RdKafka::ERR_NO_ERROR) {
        std::cerr << "[KafkaProducer] Produce failed for \""
                  << config_.name << "\""
                  << " topic=" << config_.topic
                  << " err=" << RdKafka::err2str(err) << "\n";

        // If queue is full, poll to serve delivery callbacks
        if (err == RdKafka::ERR__QUEUE_FULL) {
            producer_->poll(500);
        }
        return false;
    }

    // Serve delivery callbacks (non-blocking)
    producer_->poll(0);
    return true;
}

std::string KafkaProducer::get_name() const {
    return config_.name;
}

std::string KafkaProducer::get_topic() const {
    return config_.topic;
}

void KafkaProducer::flush(int timeout_ms) {
    if (producer_) {
        producer_->flush(timeout_ms);
    }
}

}  // namespace kafka_pipeline
