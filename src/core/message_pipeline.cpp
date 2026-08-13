#include "kafka_pipeline/core/message_pipeline.h"
#include "kafka_pipeline/core/tcap_message_builder.h"
#include "kafka_pipeline/processor/core_processor.h"
#include "kafka_pipeline/processor/processor_decorator.h"
#include "kafka_pipeline/kafka/kafka_producer.h"

#include <iostream>
#include <chrono>
#include <thread>

namespace kafka_pipeline {

MessagePipeline::MessagePipeline(
        std::unique_ptr<IConsumer> consumer,
        std::unique_ptr<IMessageProcessor> processor,
        std::unique_ptr<IPublishStrategy> strategy,
        ProducerRegistry& registry,
        DynamicKafkaProducer& dynamic_producer,
        DialogueMode initial_mode,
        const BeginMessageConfig& begin_config,
        const std::map<std::string, ProducerConfig>& producer_configs)
    : consumer_(std::move(consumer))
    , processor_(std::move(processor))
    , strategy_(std::move(strategy))
    , registry_(registry)
    , dynamic_producer_(dynamic_producer)
    , begin_config_(begin_config)
    , producer_configs_(producer_configs)
    , current_mode_(initial_mode)
    , last_stats_time_(std::chrono::steady_clock::now()) {}

MessagePipeline::~MessagePipeline() {
    stop();
}

void MessagePipeline::run() {
    running_.store(true);

    // Start background thread that reads stdin for mode-switch commands
    start_stdin_reader();

    // ── Main mode loop ──────────────────────────────
    while (running_.load()) {

        // Check if mode switch was requested
        if (mode_switch_requested_.load()) {
            mode_switch_requested_.store(false);

            std::cout << "\n[Pipeline] Mode switch requested. Current mode: "
                      << to_string(current_mode_) << "\n";

            DialogueMode new_mode = prompt_dialogue_mode(to_string(current_mode_));

            if (new_mode != current_mode_) {
                // If leaving reactive mode, stop consumer
                if (current_mode_ != DialogueMode::BEGIN) {
                    consumer_->stop();
                }
                current_mode_ = new_mode;
                std::cout << "[Pipeline] Switched to mode: "
                          << to_string(current_mode_) << "\n";

                // If entering reactive mode, start consumer
                if (current_mode_ != DialogueMode::BEGIN) {
                    consumer_->start();
                }
            } else {
                std::cout << "[Pipeline] Mode unchanged: "
                          << to_string(current_mode_) << "\n";
            }
        }

        // Execute based on current mode
        if (current_mode_ == DialogueMode::BEGIN) {
            run_begin_mode();
        } else if (current_mode_ == DialogueMode::LOAD_BEGIN) {
            run_load_begin_mode();
        } else {
            run_reactive_mode();
        }
    }

    // ── Shutdown ─────────────────────────────────────
    std::cout << "\n[Pipeline] Shutting down...\n";

    stop_stdin_reader();

    // Flush all registered producers
    registry_.flush_all(5000);
    dynamic_producer_.flush(5000);

    // Stop consumer if it was running
    if (current_mode_ != DialogueMode::BEGIN) {
        consumer_->stop();
    }

    std::cout << "[Pipeline] Final stats:"
              << " consumed=" << messages_consumed_
              << " processed=" << messages_processed_
              << " dropped=" << messages_dropped_
              << " published=" << messages_published_
              << " begin_sent=" << begin_messages_sent_
              << " failures=" << publish_failures_
              << "\n";
    std::cout << "[Pipeline] Stopped.\n";
}

void MessagePipeline::run_begin_mode() {
    std::cout << "\n"
              << "╔════════════════════════════════════════════╗\n"
              << "║  BEGIN Mode — ANSI_QUERY_WITH_PERMISSION    ║\n"
              << "╠════════════════════════════════════════════╣\n"
              << "║  Press ENTER to send next ANSI Query        ║\n"
              << "║  Type 'm' + ENTER to switch mode             ║\n"
              << "║  Ctrl+C to quit                              ║\n"
              << "╚════════════════════════════════════════════╝\n";

    // Build the ANSI QUERY message from config
    auto begin_msg = TcapMessageBuilder::build_begin(begin_config_);
    std::string payload = begin_msg.dump();

    std::cout << "\n[BEGIN] Built TCAP_ANSI_QUERY_WITH_PERMISSION message:"
              << "\n  DialogueId  : " << begin_msg.value("dialogueId", 0)
              << "\n  Operation   : " << begin_msg["tcapComponent"]["invoke"]["operation"].value("operationName", "?")
              << "\n  Dest digits : " << begin_msg["destAddress"].value("digits", "?")
              << "\n  Orig digits : " << begin_msg["origAddress"].value("digits", "?")
              << "\n";

    // Get the begin producer from registry
    IProducer* begin_producer = registry_.get("begin");
    if (!begin_producer) {
        std::cerr << "[BEGIN] ERROR: 'begin' producer not found in registry!\n"
                  << "[BEGIN] Make sure [producer.begin] is configured.\n";
        // Wait before retrying
        std::this_thread::sleep_for(std::chrono::seconds(2));
        return;
    }

    // Send the message
    if (begin_producer->produce(payload)) {
        begin_messages_sent_++;
        std::cout << "[BEGIN] ✓ Sent ANSI_QUERY #" << begin_messages_sent_
                  << " (dialogueId=" << begin_msg.value("dialogueId", 0)
                  << ") → topic=" << begin_producer->get_topic() << "\n";
    } else {
        publish_failures_++;
        std::cerr << "[BEGIN] ✗ Failed to send ANSI_QUERY\n";
    }

    // Wait for user to press Enter (or mode switch)
    // In BEGIN mode, we wait indefinitely between sends until triggered
    std::cout << "\n[BEGIN] Waiting... (press ENTER to send next, 'm' to switch mode)\n";

    // Sleep in small increments so we can check for stop/mode-switch
    while (running_.load() && !mode_switch_requested_.load() && !send_begin_requested_.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    
    // Reset the flag for the next cycle
    send_begin_requested_.store(false);
}

void MessagePipeline::run_load_begin_mode() {
    std::cout << "\n"
              << "╔══════════════════════════════════════════════╗\n"
              << "║  LOAD_BEGIN Mode — Multi-Threaded Push       ║\n"
              << "╠══════════════════════════════════════════════╣\n"
              << "║  Configured TPS: " << begin_config_.load_tps << "\n"
              << "║  Threads: " << begin_config_.load_threads << " | Producers: " << begin_config_.load_producers << "\n"
              << "║  Type 'm' + ENTER to switch mode             ║\n"
              << "║  Ctrl+C to quit                              ║\n"
              << "╚══════════════════════════════════════════════╝\n";

    if (begin_config_.load_tps <= 0 || begin_config_.load_threads <= 0 || begin_config_.load_producers <= 0) {
        std::cerr << "[LOAD] ERROR: load parameters must be > 0. Fix config.\n";
        std::this_thread::sleep_for(std::chrono::seconds(2));
        return;
    }

    // Prepare producers
    std::vector<std::unique_ptr<KafkaProducer>> load_producers;
    if (producer_configs_.find("begin") == producer_configs_.end()) {
        std::cerr << "[LOAD] ERROR: 'begin' producer config not found! Did you specify [producer.begin] in config?\n";
        std::this_thread::sleep_for(std::chrono::seconds(2));
        return;
    }

    auto begin_pcfg = producer_configs_.at("begin");
    std::cout << "[LOAD] Initializing " << begin_config_.load_producers << " dedicated producers...\n";
    for (int i = 0; i < begin_config_.load_producers; ++i) {
        auto p = std::make_unique<KafkaProducer>(begin_pcfg);
        p->initialize();
        load_producers.push_back(std::move(p));
    }

    // Reset stats
    begin_messages_sent_.store(0);
    publish_failures_.store(0);

    // Spawn threads
    int base_tps = begin_config_.load_tps / begin_config_.load_threads;
    int remainder = begin_config_.load_tps % begin_config_.load_threads;

    for (int i = 0; i < begin_config_.load_threads; ++i) {
        int thread_tps = base_tps + (i < remainder ? 1 : 0);
        IProducer* p = load_producers[i % load_producers.size()].get();
        load_threads_.emplace_back(&MessagePipeline::load_worker, this, i, thread_tps, p);
    }

    auto last_stats_time = std::chrono::steady_clock::now();
    uint64_t last_sent = 0;

    // Monitor loop
    while (running_.load() && !mode_switch_requested_.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(500));

        auto now = std::chrono::steady_clock::now();
        if (std::chrono::duration_cast<std::chrono::seconds>(now - last_stats_time).count() >= 5) {
            uint64_t current_sent = begin_messages_sent_.load();
            uint64_t interval_sent = current_sent - last_sent;
            
            std::cout << "[LOAD:STATS] Total Sent=" << current_sent
                      << " | Failures=" << publish_failures_.load()
                      << " | Recent TPS ~" << (interval_sent / 5) << "\n";
                      
            last_stats_time = now;
            last_sent = current_sent;
        }
    }

    std::cout << "\n[LOAD] Stopping load threads...\n";

    // Wait for threads to finish
    for (auto& t : load_threads_) {
        if (t.joinable()) {
            t.join();
        }
    }
    load_threads_.clear();
    
    std::cout << "[LOAD] Flushing producers...\n";
    for (auto& p : load_producers) {
        p->flush(2000);
    }
}

void MessagePipeline::load_worker(int thread_id, int target_tps, IProducer* producer) {
    if (target_tps <= 0) return;

    auto sleep_duration = std::chrono::nanoseconds(1000000000LL / target_tps);
    auto next_time = std::chrono::steady_clock::now();

    while (running_.load() && !mode_switch_requested_.load()) {
        auto begin_msg = TcapMessageBuilder::build_begin(begin_config_);
        std::string payload = begin_msg.dump();

        if (producer->produce(payload)) {
            begin_messages_sent_.fetch_add(1, std::memory_order_relaxed);
        } else {
            publish_failures_.fetch_add(1, std::memory_order_relaxed);
        }

        next_time += sleep_duration;
        std::this_thread::sleep_until(next_time);
        
        auto now = std::chrono::steady_clock::now();
        if (now > next_time + std::chrono::milliseconds(100)) {
            next_time = now; 
        }
    }
}

void MessagePipeline::run_reactive_mode() {
    // Ensure consumer is started
    if (!consumer_started_) {
        std::cout << "\n"
                  << "╔════════════════════════════════════════════╗\n"
                  << "║  " << to_string(current_mode_)
                  << " Mode — Reactive (consume → reply)       ║\n"
                  << "╠════════════════════════════════════════════╣\n"
                  << "║  ANSI reply: " << to_tcap_string(current_mode_) << "\n"
                  << "║  Reply topic : routing.replyTopic from msg  ║\n"
                  << "║  Type 'm' + ENTER to switch mode             ║\n"
                  << "║  Ctrl+C to quit                              ║\n"
                  << "╚════════════════════════════════════════════╝\n\n";
        consumer_->start();
        consumer_started_ = true;
    }

    // Set mode on the processor (if it's a CoreProcessor)
    // We traverse the decorator chain to find the actual CoreProcessor
    // since processor_ may be wrapped in decorators (e.g., ValidationProcessorDecorator)
    {
        IMessageProcessor* proc = processor_.get();
        CoreProcessor* core_proc = nullptr;
        
        // Try direct cast first
        core_proc = dynamic_cast<CoreProcessor*>(proc);
        
        // If not found, traverse the decorator chain
        while (!core_proc) {
            auto* decorator = dynamic_cast<ProcessorDecorator*>(proc);
            if (!decorator) break;
            proc = decorator->get_inner();
            if (!proc) break;
            core_proc = dynamic_cast<CoreProcessor*>(proc);
        }
        
        if (core_proc) {
            core_proc->set_mode(current_mode_);
        } else {
            std::cerr << "[Pipeline] WARNING: Could not find CoreProcessor to set mode!\n";
        }
    }

    // ── Step 1: Consume ──────────────────────────
    MessageContext ctx;
    if (!consumer_->consume(ctx, 1000)) {
        return;  // Timeout — no message, loop again
    }
    messages_consumed_++;

    // ── Step 2: Process (through decorator chain) ─
    processor_->process(ctx);
    messages_processed_++;

    // ── Step 3: Check if dropped ─────────────────
    if (ctx.is_dropped()) {
        messages_dropped_++;
        return;
    }

    // ── Step 4: Extract replyTopic from routing ──
    std::string reply_topic;
    if (ctx.is_json_parsed() && ctx.json().contains("routing")) {
        reply_topic = ctx.json()["routing"].value("replyTopic", "");
    }

    if (reply_topic.empty()) {
        std::cerr << "[Pipeline] WARNING: No routing.replyTopic in message — "
                  << "falling back to broadcast strategy\n";

        // Fallback: use the original publish strategy
        auto actions = strategy_->resolve(ctx);
        for (const auto& action : actions) {
            IProducer* producer = registry_.get(action.producer_name);
            if (!producer) {
                publish_failures_++;
                continue;
            }
            if (producer->produce(action.message)) {
                messages_published_++;
            } else {
                publish_failures_++;
            }
        }
        return;
    }

    // ── Step 5: Produce to replyTopic via DynamicKafkaProducer ──
    std::cout << "[Pipeline] Replying ANSI " << to_tcap_string(current_mode_)
              << " → topic=" << reply_topic << "\n";

    if (dynamic_producer_.produce(reply_topic, ctx.output_message())) {
        messages_published_++;
    } else {
        publish_failures_++;
    }

    // ── Periodic stats ───────────────────────────
    auto now = std::chrono::steady_clock::now();
    auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
        now - last_stats_time_);

    if (elapsed.count() >= 10) {
        std::cout << "[Pipeline:STATS]"
                  << " mode=" << to_string(current_mode_)
                  << " consumed=" << messages_consumed_
                  << " processed=" << messages_processed_
                  << " dropped=" << messages_dropped_
                  << " published=" << messages_published_
                  << " begin_sent=" << begin_messages_sent_
                  << " failures=" << publish_failures_
                  << "\n";
        last_stats_time_ = now;
    }
}

void MessagePipeline::stop() {
    running_.store(false);
    stop_stdin_reader();
}

bool MessagePipeline::is_running() const {
    return running_.load();
}

void MessagePipeline::request_mode_switch() {
    mode_switch_requested_.store(true);
}

void MessagePipeline::start_stdin_reader() {
    stdin_thread_running_.store(true);
    stdin_thread_ = std::thread([this]() {
        while (stdin_thread_running_.load() && running_.load()) {
            // Check if there's input available (non-blocking-ish on Windows)
            // We use a simple getline approach — it will block, but that's
            // okay since this is a dedicated thread
            std::string line;
            if (std::getline(std::cin, line)) {
                // Trim
                while (!line.empty() && (line.back() == ' ' || line.back() == '\r'))
                    line.pop_back();

                if (line == "m" || line == "M") {
                    request_mode_switch();
                } else if (line.empty()) {
                    // In BEGIN mode, Enter triggers next send (handled by run_begin_mode)
                    // For reactive modes, just ignore
                    send_begin_requested_.store(true);
                }
            } else {
                // EOF on stdin — stop reading
                break;
            }
        }
    });
}

void MessagePipeline::stop_stdin_reader() {
    stdin_thread_running_.store(false);
    // P3: Use join() instead of detach() to avoid accessing destroyed object.
    // On Ctrl+C, stdin is closed by the OS which unblocks getline, letting the
    // thread exit cleanly and join here.
    if (stdin_thread_.joinable()) {
        stdin_thread_.join();
    }
}

}  // namespace kafka_pipeline

