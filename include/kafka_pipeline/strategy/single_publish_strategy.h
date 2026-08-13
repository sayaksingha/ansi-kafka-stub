#ifndef KAFKA_PIPELINE_STRATEGY_SINGLE_PUBLISH_STRATEGY_H_
#define KAFKA_PIPELINE_STRATEGY_SINGLE_PUBLISH_STRATEGY_H_

#include "kafka_pipeline/interfaces/i_publish_strategy.h"

namespace kafka_pipeline {

/// Always routes to a single, configured producer.
/// Use when all messages should go to one destination.
class SinglePublishStrategy : public IPublishStrategy {
public:
    /// @param target_producer Name of the producer to always route to.
    explicit SinglePublishStrategy(const std::string& target_producer)
        : target_(target_producer) {}

    std::string get_name() const override { return "single"; }

    std::vector<PublishAction> resolve(const MessageContext& ctx) override {
        return {{ target_, ctx.output_message() }};
    }

private:
    std::string target_;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_STRATEGY_SINGLE_PUBLISH_STRATEGY_H_
