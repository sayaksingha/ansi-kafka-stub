# -- kafka-stub Makefile -----------------------------------------
# K1: New Makefile — was missing from kafka-stub directory
# Builds the SS7 Kafka Pipeline stub binary.
#
# Dependencies:
#   - librdkafka (C + C++ headers): apt install librdkafka-dev
#   - nlohmann/json: apt install nlohmann-json3-dev
#     OR place single-header json.hpp under /usr/local/include/nlohmann/
# ------------------------------------------------------------------

CXX      := g++
CXXFLAGS := -std=c++17 -Wall -Wextra -O2 \
            -I./include \
            -I /home/tsstp/cvs/Thirdparty//include/librdkafka \
	    -I /home/tsstp/cvs/Thirdparty/include/

LDFLAGS  := /home/tsstp/cvs/Thirdparty/lib/librdkafka++.a \
            /home/tsstp/cvs/Thirdparty/lib/librdkafka.a \
            -lcurl -lsasl2 -lzstd -lssl -lcrypto -lpthread -lz -lm -ldl

TARGET   := kafka-stub

# -- Source files --------------------------------------------------
SRCS := src/main.cpp \
        src/core/message_pipeline.cpp \
        src/core/message_context.cpp \
        src/core/producer_registry.cpp \
        src/config/config_loader.cpp \
        src/kafka/kafka_consumer.cpp \
        src/kafka/kafka_producer.cpp \
        src/kafka/dynamic_kafka_producer.cpp

OBJS := $(SRCS:.cpp=.o)

# -- Build rules ---------------------------------------------------
.PHONY: all clean

all: $(TARGET)
	@echo "Build complete: ./$(TARGET)"

$(TARGET): $(OBJS)
	$(CXX) $(CXXFLAGS) -o $@ $^ $(LDFLAGS)

%.o: %.cpp
	$(CXX) $(CXXFLAGS) -c -o $@ $<

clean:
	rm -f $(OBJS) $(TARGET)
	@echo "Cleaned."
