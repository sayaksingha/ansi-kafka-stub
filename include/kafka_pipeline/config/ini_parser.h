#ifndef KAFKA_PIPELINE_CONFIG_INI_PARSER_H_
#define KAFKA_PIPELINE_CONFIG_INI_PARSER_H_

#include <fstream>
#include <iostream>
#include <map>
#include <sstream>
#include <string>
#include <algorithm>

namespace kafka_pipeline {

/// Lightweight INI file parser. Zero external dependencies.
/// Supports:
///   - Sections:    [section_name]
///   - Key-values:  key = value
///   - Comments:    ; comment  or  # comment
///   - Whitespace trimming on keys and values
class IniParser {
public:
    using Section  = std::map<std::string, std::string>;
    using IniData  = std::map<std::string, Section>;

    /// Parse an INI file and return all sections with their key-value pairs.
    static IniData parse(const std::string& filepath) {
        IniData data;
        std::ifstream file(filepath);
        if (!file.is_open()) {
            throw std::runtime_error("IniParser: cannot open file: " + filepath);
        }

        std::string current_section;
        std::string line;
        int line_number = 0;

        while (std::getline(file, line)) {
            ++line_number;
            line = trim(line);

            // Skip empty lines and comments
            if (line.empty() || line[0] == ';' || line[0] == '#') {
                continue;
            }

            // Section header: [section_name]
            if (line.front() == '[' && line.back() == ']') {
                current_section = line.substr(1, line.size() - 2);
                current_section = trim(current_section);
                if (data.find(current_section) == data.end()) {
                    data[current_section] = Section{};
                }
                continue;
            }

            // Key = Value
            auto eq_pos = line.find('=');
            if (eq_pos == std::string::npos) {
                std::cerr << "IniParser: skipping malformed line " << line_number
                          << ": " << line << "\n";
                continue;
            }

            if (current_section.empty()) {
                std::cerr << "IniParser: key-value outside section at line "
                          << line_number << "\n";
                continue;
            }

            std::string key   = trim(line.substr(0, eq_pos));
            std::string value = trim(line.substr(eq_pos + 1));
            data[current_section][key] = value;
        }

        return data;
    }

private:
    static std::string trim(const std::string& str) {
        auto start = str.find_first_not_of(" \t\r\n");
        if (start == std::string::npos) return "";
        auto end = str.find_last_not_of(" \t\r\n");
        return str.substr(start, end - start + 1);
    }
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_CONFIG_INI_PARSER_H_
