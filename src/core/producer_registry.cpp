#include "kafka_pipeline/core/producer_registry.h"

#include <iostream>
#include <stdexcept>

namespace kafka_pipeline {

void ProducerRegistry::register_producer(const std::string& name,
                                          std::unique_ptr<IProducer> producer) {
    if (producers_.find(name) != producers_.end()) {
        throw std::runtime_error(
            "ProducerRegistry: duplicate producer name '" + name + "'");
    }

    std::cout << "[ProducerRegistry] Registered producer \""
              << name << "\" → topic=" << producer->get_topic() << "\n";

    producers_[name] = std::move(producer);
}

IProducer* ProducerRegistry::get(const std::string& name) const {
    auto it = producers_.find(name);
    if (it == producers_.end()) {
        std::cerr << "[ProducerRegistry] WARNING: producer \"" << name
                  << "\" not found\n";
        return nullptr;
    }
    return it->second.get();
}

std::vector<std::string> ProducerRegistry::get_all_names() const {
    std::vector<std::string> names;
    names.reserve(producers_.size());
    for (const auto& [name, _] : producers_) {
        names.push_back(name);
    }
    return names;
}

size_t ProducerRegistry::size() const {
    return producers_.size();
}

void ProducerRegistry::flush_all(int timeout_ms) {
    for (auto& [name, producer] : producers_) {
        std::cout << "[ProducerRegistry] Flushing producer \"" << name << "\"\n";
        producer->flush(timeout_ms);
    }
}

}  // namespace kafka_pipeline
