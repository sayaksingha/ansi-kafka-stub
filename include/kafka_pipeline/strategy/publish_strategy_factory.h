#ifndef KAFKA_PIPELINE_STRATEGY_PUBLISH_STRATEGY_FACTORY_H_
#define KAFKA_PIPELINE_STRATEGY_PUBLISH_STRATEGY_FACTORY_H_

#include <memory>
#include <stdexcept>
#include <vector>
#include <string>
#include "kafka_pipeline/interfaces/i_publish_strategy.h"
#include "kafka_pipeline/config/config_loader.h"
#include "kafka_pipeline/strategy/single_publish_strategy.h"
#include "kafka_pipeline/strategy/broadcast_publish_strategy.h"

namespace kafka_pipeline {

/// Factory that creates the appropriate IPublishStrategy from config.
class PublishStrategyFactory {
public:
    static std::unique_ptr<IPublishStrategy> create(
            const RoutingConfig& config,
            const std::vector<std::string>& producer_names) {

        if (config.strategy == "single") {
            if (config.single_target.empty()) {
                throw std::runtime_error(
                    "PublishStrategyFactory: strategy=single requires "
                    "routing.target in config");
            }
            return std::make_unique<SinglePublishStrategy>(config.single_target);
        }

        if (config.strategy == "broadcast") {
            return std::make_unique<BroadcastPublishStrategy>(producer_names);
        }

        throw std::runtime_error(
            "PublishStrategyFactory: unknown strategy '" + config.strategy
            + "' — supported: single, broadcast");
    }
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_STRATEGY_PUBLISH_STRATEGY_FACTORY_H_
