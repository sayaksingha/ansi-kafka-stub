#include "kafka_pipeline/kafka/kafka_consumer.h"

#include <iostream>
#include <stdexcept>
#include <vector>
#include <memory>
#include <librdkafka/rdkafkacpp.h>
#include <librdkafka/rdkafka.h>   // C API for Admin operations (CreateTopics)

namespace kafka_pipeline {



KafkaConsumer::KafkaConsumer(const ConsumerConfig& config)
    : config_(config) {}

KafkaConsumer::~KafkaConsumer() {
    stop();
}

void KafkaConsumer::start() {
    if (running_) return;

    std::string errstr;

    // Create configuration
    std::unique_ptr<RdKafka::Conf> conf(
        RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));

    // Apply all kafka properties from config
    for (const auto& [key, value] : config_.kafka_props) {
        if (conf->set(key, value, errstr) != RdKafka::Conf::CONF_OK) {
            throw std::runtime_error(
                "KafkaConsumer: failed to set config '" + key + "'='" + value
                + "': " + errstr);
        }
    }

    // Enable auto topic creation for the consumer if the broker allows it
    if (conf->set("allow.auto.create.topics", "true", errstr) != RdKafka::Conf::CONF_OK) {
        std::cerr << "[KafkaConsumer] Warning: Could not set allow.auto.create.topics: " << errstr << "\n";
    }

    // Create consumer instance
    RdKafka::KafkaConsumer* raw_consumer =
        RdKafka::KafkaConsumer::create(conf.get(), errstr);
    if (!raw_consumer) {
        throw std::runtime_error(
            "KafkaConsumer: failed to create consumer: " + errstr);
    }
    consumer_.reset(raw_consumer);

    // Ensure the topic exists (create it if not present)
    ensure_topic_exists();

    // Subscribe to topic
    std::vector<std::string> topics = { config_.topic };
    RdKafka::ErrorCode err = consumer_->subscribe(topics);
    if (err != RdKafka::ERR_NO_ERROR) {
        throw std::runtime_error(
            "KafkaConsumer: failed to subscribe to '" + config_.topic
            + "': " + RdKafka::err2str(err));
    }

    running_ = true;
    std::cout << "[KafkaConsumer] Started — subscribed to topic: "
              << config_.topic << "\n";
}

void KafkaConsumer::stop() {
    if (!running_ || !consumer_) return;

    consumer_->close();
    consumer_.reset();
    running_ = false;

    std::cout << "[KafkaConsumer] Stopped\n";
}

bool KafkaConsumer::consume(MessageContext& ctx, int timeout_ms) {
    if (!running_ || !consumer_) return false;

    std::unique_ptr<RdKafka::Message> msg(consumer_->consume(timeout_ms));

    switch (msg->err()) {
        case RdKafka::ERR_NO_ERROR: {
            // Successfully received a message
            std::string payload(
                static_cast<const char*>(msg->payload()),
                msg->len());

            ctx = MessageContext(
                payload,
                msg->topic_name(),
                msg->partition(),
                msg->offset(),
                msg->timestamp().timestamp);

            return true;
        }

        case RdKafka::ERR__TIMED_OUT:
            // No message available within timeout — normal
            return false;

        case RdKafka::ERR__PARTITION_EOF:
            // Reached end of partition — normal
            return false;

        default:
            std::cerr << "[KafkaConsumer] Error: " << msg->errstr()
                      << " (code=" << msg->err() << ")\n";
            return false;
    }
}

// ── Admin API: create topic if it doesn't exist ──────

void KafkaConsumer::ensure_topic_exists() {
     
	std::cout << "------------------------" << std::endl;

	// Get the underlying C handle from the C++ consumer
    rd_kafka_t* rk = consumer_->c_ptr();
    if (!rk) {
        std::cerr << "[KafkaConsumer] Warning: no C handle — skipping topic creation\n";
        return;
    }

    char errstr_buf[256];

    // Build a NewTopic request: 1 partition, replication-factor 1
    rd_kafka_NewTopic_t* new_topic = rd_kafka_NewTopic_new(
        config_.topic.c_str(),
        1,   // num_partitions
        1,   // replication_factor
        errstr_buf, sizeof(errstr_buf));

    if (!new_topic) {
        std::cerr << "[KafkaConsumer] Warning: could not build NewTopic object: "
                  << errstr_buf << "\n";
        return;
    }

    // Admin options with a 10-second timeout
    rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(
        rk, RD_KAFKA_ADMIN_OP_CREATETOPICS);
    rd_kafka_AdminOptions_set_operation_timeout(options, 10000,
                                                errstr_buf, sizeof(errstr_buf));

    // Temporary queue for the async result
    rd_kafka_queue_t* queue = rd_kafka_queue_new(rk);

    // Submit CreateTopics request
    rd_kafka_NewTopic_t* topics_arr[] = { new_topic };
    rd_kafka_CreateTopics(rk, topics_arr, 1, options, queue);

    // Wait for the result (up to 15 s)
    rd_kafka_event_t* event = rd_kafka_queue_poll(queue, 15000);

    if (event) {
        const rd_kafka_CreateTopics_result_t* result =
            rd_kafka_event_CreateTopics_result(event);

        if (result) {
            size_t cnt = 0;
            const rd_kafka_topic_result_t** res_topics =
                rd_kafka_CreateTopics_result_topics(result, &cnt);

            for (size_t i = 0; i < cnt; i++) {
                rd_kafka_resp_err_t terr =
                    rd_kafka_topic_result_error(res_topics[i]);
                const char* terrstr =
                    rd_kafka_topic_result_error_string(res_topics[i]);

                if (terr == RD_KAFKA_RESP_ERR_NO_ERROR) {
                    std::cout << "[KafkaConsumer] Topic '" << config_.topic
                              << "' created successfully\n";
                } else if (terr == RD_KAFKA_RESP_ERR_TOPIC_ALREADY_EXISTS) {
                    std::cout << "[KafkaConsumer] Topic '" << config_.topic
                              << "' already exists — OK\n";
                } else {
                    std::cerr << "[KafkaConsumer] Warning: topic creation failed for '"
                              << config_.topic << "': "
                              << (terrstr ? terrstr : rd_kafka_err2str(terr))
                              << "\n";
                }
            }
        }
        rd_kafka_event_destroy(event);
    } else {
        std::cerr << "[KafkaConsumer] Warning: topic creation request timed out\n";
    }

    // Cleanup
    rd_kafka_queue_destroy(queue);
    rd_kafka_AdminOptions_destroy(options);
    rd_kafka_NewTopic_destroy(new_topic);
}

}  // namespace kafka_pipeline

