#include "kafka_pipeline/kafka/dynamic_kafka_producer.h"

#include <iostream>
#include <stdexcept>
#include <memory>
#include <librdkafka/rdkafkacpp.h>

namespace kafka_pipeline {

// ── Delivery report callback (shared) ────────────────
namespace {

class DynamicDeliveryReportCb : public RdKafka::DeliveryReportCb {
public:
    void dr_cb(RdKafka::Message& message) override {
        if (message.err()) {
            std::cerr << "[DynamicProducer:DR] Delivery FAILED"
                      << " topic=" << message.topic_name()
                      << " err=" << message.errstr()
                      << "\n";
        }
    }
};

static DynamicDeliveryReportCb s_dynamic_delivery_cb;

}  // namespace


// ── DynamicKafkaProducer implementation ──────────────

DynamicKafkaProducer::DynamicKafkaProducer(const std::string& bootstrap_servers)
    : bootstrap_servers_(bootstrap_servers) {}

DynamicKafkaProducer::~DynamicKafkaProducer() {
    if (producer_) {
        producer_->flush(5000);
        producer_.reset();
    }
}

void DynamicKafkaProducer::initialize() {
    if (initialized_) return;

    std::string errstr;

    std::unique_ptr<RdKafka::Conf> conf(
        RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));

    if (conf->set("bootstrap.servers", bootstrap_servers_, errstr) != RdKafka::Conf::CONF_OK) {
        throw std::runtime_error(
            "DynamicKafkaProducer: failed to set bootstrap.servers: " + errstr);
    }

    if (conf->set("dr_cb", &s_dynamic_delivery_cb, errstr) != RdKafka::Conf::CONF_OK) {
        std::cerr << "[DynamicProducer] Warning: could not set dr_cb: "
                  << errstr << "\n";
    }

    RdKafka::Producer* raw_producer =
        RdKafka::Producer::create(conf.get(), errstr);
    if (!raw_producer) {
        throw std::runtime_error(
            "DynamicKafkaProducer: failed to create producer: " + errstr);
    }
    producer_.reset(raw_producer);
    initialized_ = true;

    std::cout << "[DynamicProducer] Initialized — bootstrap.servers="
              << bootstrap_servers_ << "\n";
}

bool DynamicKafkaProducer::produce(const std::string& topic, const std::string& message) {
    // Lazy init
    if (!initialized_) {
        try {
            initialize();
        } catch (const std::exception& e) {
            std::cerr << "[DynamicProducer] Init failed: " << e.what() << "\n";
            return false;
        }
    }

    RdKafka::ErrorCode err = producer_->produce(
        topic,                                     // topic (runtime)
        RdKafka::Topic::PARTITION_UA,              // auto partition
        RdKafka::Producer::RK_MSG_COPY,            // copy payload
        const_cast<char*>(message.data()),          // payload
        message.size(),                             // payload size
        nullptr,                                    // key
        0,                                          // key size
        0,                                          // timestamp (auto)
        nullptr                                     // msg_opaque
    );

    if (err != RdKafka::ERR_NO_ERROR) {
        std::cerr << "[DynamicProducer] Produce failed"
                  << " topic=" << topic
                  << " err=" << RdKafka::err2str(err) << "\n";

        if (err == RdKafka::ERR__QUEUE_FULL) {
            producer_->poll(500);
        }
        return false;
    }

    producer_->poll(0);
    return true;
}

void DynamicKafkaProducer::flush(int timeout_ms) {
    if (producer_) {
        producer_->flush(timeout_ms);
    }
}

}  // namespace kafka_pipeline
