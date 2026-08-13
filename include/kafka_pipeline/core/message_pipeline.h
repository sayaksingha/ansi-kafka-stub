#ifndef KAFKA_PIPELINE_CORE_MESSAGE_PIPELINE_H_
#define KAFKA_PIPELINE_CORE_MESSAGE_PIPELINE_H_

#include <atomic>
#include <chrono>
#include <memory>
#include <thread>
#include "kafka_pipeline/interfaces/i_consumer.h"
#include "kafka_pipeline/interfaces/i_message_processor.h"
#include "kafka_pipeline/interfaces/i_publish_strategy.h"
#include "kafka_pipeline/core/producer_registry.h"
#include "kafka_pipeline/core/dialogue_mode.h"
#include "kafka_pipeline/kafka/dynamic_kafka_producer.h"
#include "kafka_pipeline/config/config_loader.h"

namespace kafka_pipeline {

/// The top-level orchestrator that ties everything together.
///
/// Operates in one of four modes (ANSI T1.114):
///   BEGIN:      Proactive — builds TCAP_ANSI_QUERY_WITH_PERMISSION and pushes
///               to a dedicated producer (no consumer loop).
///   END:        Reactive — consume incoming msg, process, reply TCAP_ANSI_RESPONSE.
///   CONTINUE:   Reactive — consume incoming msg, reply TCAP_ANSI_CONVERSATION_WITH_PERMISSION.
///   LOAD_BEGIN: Continuous — multi-threaded TCAP_ANSI_QUERY at configured TPS.
///
/// The mode is selected at startup and can be switched at runtime
/// via stdin (user types 'm' + Enter).
class MessagePipeline {
public:
    MessagePipeline(std::unique_ptr<IConsumer> consumer,
                    std::unique_ptr<IMessageProcessor> processor,
                    std::unique_ptr<IPublishStrategy> strategy,
                    ProducerRegistry& registry,
                    DynamicKafkaProducer& dynamic_producer,
                    DialogueMode initial_mode,
                    const BeginMessageConfig& begin_config,
		                        const std::map<std::string, ProducerConfig>& producer_configs = {});

    ~MessagePipeline();

    // Non-copyable
    MessagePipeline(const MessagePipeline&) = delete;
    MessagePipeline& operator=(const MessagePipeline&) = delete;

    /// Start the mode-aware loop. Blocks until stop() is called.
    void run();

    /// Signal the pipeline to stop (thread-safe).
    void stop();

    /// Check if the pipeline is running.
    bool is_running() const;

    /// Request a mode switch (called from stdin reader thread).
    void request_mode_switch();

private:
    /// Run the BEGIN mode loop (proactive push).
    void run_begin_mode();

    /// Run the END/CONTINUE mode loop (reactive consume-reply).
    void run_reactive_mode();

    /// Start the stdin reader thread for mode switching.
    void start_stdin_reader();

    /// Stop the stdin reader thread.
    void stop_stdin_reader();
    /// Run the LOAD_BEGIN mode loop (continuous push at TPS).
    void run_load_begin_mode();


    /// Worker function for LOAD_BEGIN mode.
    void load_worker(int thread_id, int target_tps, IProducer* producer);
 	


    std::unique_ptr<IConsumer>          consumer_;
    std::unique_ptr<IMessageProcessor>  processor_;
    std::unique_ptr<IPublishStrategy>   strategy_;
    ProducerRegistry&                   registry_;
    DynamicKafkaProducer&               dynamic_producer_;
    BeginMessageConfig                   begin_config_;
    std::map<std::string, ProducerConfig> producer_configs_;

    DialogueMode                        current_mode_;
    std::atomic<bool>                   running_{false};
    std::atomic<bool>                   mode_switch_requested_{false};
    std::atomic<bool>                   send_begin_requested_{false};

    // Stdin reader thread
    std::thread                         stdin_thread_;
    std::atomic<bool>                   stdin_thread_running_{false};
    // Load generation threads
    std::vector<std::thread>            load_threads_;

    // H1: consumer started flag — member so it resets on mode switch
    bool                                consumer_started_{false};

    // H2: stats timer — member so it resets on mode switch
    std::chrono::steady_clock::time_point last_stats_time_;

    // Stats
    std::atomic<uint64_t> messages_consumed_{0};
    std::atomic<uint64_t> messages_processed_{0};
    std::atomic<uint64_t> messages_dropped_{0};
    std::atomic<uint64_t> messages_published_{0};
    std::atomic<uint64_t> publish_failures_{0};
    std::atomic<uint64_t> begin_messages_sent_{0};
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_CORE_MESSAGE_PIPELINE_H_

