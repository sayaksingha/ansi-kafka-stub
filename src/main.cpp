#include <iostream>
#include <csignal>
#include <memory>
#include <string>

// Config
#include "kafka_pipeline/config/config_loader.h"

// Core
#include "kafka_pipeline/core/message_pipeline.h"
#include "kafka_pipeline/core/producer_registry.h"
#include "kafka_pipeline/core/dialogue_mode.h"

// Kafka
#include "kafka_pipeline/kafka/kafka_consumer.h"
#include "kafka_pipeline/kafka/kafka_producer.h"
#include "kafka_pipeline/kafka/dynamic_kafka_producer.h"

// Processor (decorator + fluent builder)
#include "kafka_pipeline/processor/processor_builder.h"

// Producer (decorator + fluent builder)
#include "kafka_pipeline/producer/producer_builder.h"

// Publish strategy (factory)
#include "kafka_pipeline/strategy/publish_strategy_factory.h"

using namespace kafka_pipeline;

// ── Signal handler for graceful shutdown ──────────────
static MessagePipeline* g_pipeline = nullptr;

void signal_handler(int signal) {
    std::cout << "\n[Main] Signal " << signal << " — shutting down...\n";
    if (g_pipeline) {
        g_pipeline->stop();
    }
}

// ── Main ─────────────────────────────────────────────

int main(int argc, char* argv[]) {
    std::string config_path = "config/config.ini";
    if (argc > 1) {
        config_path = argv[1];
    }

    try {
        // 1. Load config
        auto config = ConfigLoader::load(config_path);

        // 2. Interactive mode selection
        DialogueMode mode = prompt_dialogue_mode(config.dialogue.default_mode);

        // 3. Create consumer (used in END/CONTINUE modes)
        auto consumer = std::make_unique<KafkaConsumer>(config.consumer);

        // 4. Build processor chain
        //    Validation → CoreProcessor (your logic)
        auto processor = ProcessorBuilder()
            .with_validation()
            .build();

        // 5. Build producers with retry (includes "begin", "reply", "audit")
        ProducerRegistry registry;
        for (auto& [name, prod_config] : config.producers) {
            auto producer = ProducerBuilder(
                    std::make_unique<KafkaProducer>(prod_config))
                .with_retry(prod_config.retry_count, prod_config.retry_backoff_ms)
                .build();
            registry.register_producer(name, std::move(producer));
        }

        // 6. Build publish strategy (fallback for messages without replyTopic)
        auto strategy = PublishStrategyFactory::create(
            config.routing,
            registry.get_all_names());

        // 7. Create dynamic producer for END/CONTINUE modes
        //    (routes to routing.replyTopic from each message)
        std::string bootstrap = config.consumer.kafka_props.count("bootstrap.servers")
            ? config.consumer.kafka_props.at("bootstrap.servers")
            : "localhost:9092";
        DynamicKafkaProducer dynamic_producer(bootstrap);

        // 8. Assemble & run pipeline
        MessagePipeline pipeline(
            std::move(consumer),
            std::move(processor),
            std::move(strategy),
            registry,
            dynamic_producer,
            mode,
            config.dialogue.begin_msg,
	    config.producers
	    );

        g_pipeline = &pipeline;
        std::signal(SIGINT,  signal_handler);
        std::signal(SIGTERM, signal_handler);

        std::cout << "\n"
                  << "╔══════════════════════════════════════════════╗\n"
                  << "║     SS7 Kafka Pipeline — Starting            ║\n"
                  << "║     Mode: " << to_string(mode)
                  << std::string(34 - to_string(mode).size(), ' ') << "║\n"
                  << "║     Producers: " << registry.size()
                  << std::string(29, ' ') << "║\n"
                  << "║     Type 'm' + Enter to switch mode          ║\n"
                  << "╚══════════════════════════════════════════════╝\n"
                  << "\n";

        pipeline.run();  // blocks until Ctrl+C

    } catch (const std::exception& e) {
        std::cerr << "[Main] FATAL: " << e.what() << "\n";
        return 1;
    }

    return 0;
}
