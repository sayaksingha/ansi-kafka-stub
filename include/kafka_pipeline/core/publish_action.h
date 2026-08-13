#ifndef KAFKA_PIPELINE_CORE_PUBLISH_ACTION_H_
#define KAFKA_PIPELINE_CORE_PUBLISH_ACTION_H_

#include <string>

namespace kafka_pipeline {

/// Represents a single publish decision: which producer gets what message.
struct PublishAction {
    std::string producer_name;  // target producer name (matches registry key)
    std::string message;        // payload to send (may differ per target in fan-out)
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_CORE_PUBLISH_ACTION_H_
