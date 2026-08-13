#ifndef KAFKA_PIPELINE_CORE_PRODUCER_REGISTRY_H_
#define KAFKA_PIPELINE_CORE_PRODUCER_REGISTRY_H_

#include <map>
#include <memory>
#include <string>
#include <vector>
#include "kafka_pipeline/interfaces/i_producer.h"

namespace kafka_pipeline {

/// Owns and manages multiple IProducer instances.
/// Provides lookup by name and enumeration of all registered producers.
class ProducerRegistry {
public:
    ProducerRegistry() = default;
    ~ProducerRegistry() = default;

    // Non-copyable (owns unique_ptrs)
    ProducerRegistry(const ProducerRegistry&) = delete;
    ProducerRegistry& operator=(const ProducerRegistry&) = delete;

    // Movable
    ProducerRegistry(ProducerRegistry&&) = default;
    ProducerRegistry& operator=(ProducerRegistry&&) = default;

    /// Register a producer with a logical name.
    /// @param name Unique name for this producer (e.g., "reply", "audit").
    /// @param producer Ownership is transferred to the registry.
    void register_producer(const std::string& name,
                            std::unique_ptr<IProducer> producer);

    /// Get a producer by name. Returns nullptr if not found.
    IProducer* get(const std::string& name) const;

    /// Get all registered producer names.
    std::vector<std::string> get_all_names() const;

    /// Get the number of registered producers.
    size_t size() const;

    /// Flush all producers.
    void flush_all(int timeout_ms = 5000);

private:
    std::map<std::string, std::unique_ptr<IProducer>> producers_;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_CORE_PRODUCER_REGISTRY_H_
