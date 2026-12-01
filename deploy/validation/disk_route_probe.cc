// Offline validation only: use the production key mapping and disk ring.
#include <charconv>
#include <cstddef>
#include <iostream>
#include <string>
#include <system_error>
#include <vector>

#include "client/key_map.h"
#include "utils/con_hash.h"

namespace {

bool DecodeHex(const std::string& text, std::string* decoded) {
  if (text.empty() || text.size() > 2 * 1024 * 1024 || text.size() % 2 != 0) {
    return false;
  }
  decoded->clear();
  for (size_t offset = 0; offset < text.size(); offset += 2) {
    unsigned int value = 0;
    const char* begin = text.data() + offset;
    const std::from_chars_result parsed =
        std::from_chars(begin, begin + 2, value, 16);
    if (parsed.ec != std::errc() || parsed.ptr != begin + 2) return false;
    decoded->push_back(static_cast<char>(value));
  }
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc != 3 && argc != 7) {
    std::cerr << "usage: dfkv_disk_route_probe PATH WEIGHT [PATH WEIGHT PATH "
                 "WEIGHT]\n";
    return 1;
  }
  dfkv::ConHash ring;
  const size_t path_count = static_cast<size_t>((argc - 1) / 2);
  std::vector<std::string> paths(path_count);
  for (size_t index = 0; index < paths.size(); ++index) {
    paths[index] = argv[1 + 2 * index];
    const std::string weight_text = argv[2 + 2 * index];
    int weight = 0;
    const std::from_chars_result parsed = std::from_chars(
        weight_text.data(), weight_text.data() + weight_text.size(), weight);
    if (paths[index].empty() || paths[index][0] != '/' ||
        parsed.ec != std::errc() ||
        parsed.ptr != weight_text.data() + weight_text.size() || weight < 1 ||
        weight > 64) {
      return 2;
    }
    for (size_t previous = 0; previous < index; ++previous) {
      if (paths[index] == paths[previous]) return 2;
    }
    ring.AddNode(paths[index], weight);
  }
  ring.Build();
  std::string line;
  size_t count = 0;
  while (std::getline(std::cin, line)) {
    if (++count > 200000) return 3;
    const size_t space = line.find(' ');
    std::string key_namespace;
    std::string key;
    if (space == std::string::npos ||
        !DecodeHex(line.substr(0, space), &key_namespace) ||
        !DecodeHex(line.substr(space + 1), &key)) {
      return 3;
    }
    const std::string filename =
        dfkv::ToBlockKey(key_namespace, key).Filename();
    std::string node;
    if (!ring.Lookup(filename, &node)) return 4;
    size_t index = 0;
    while (index < paths.size() && paths[index] != node) ++index;
    if (index == paths.size()) return 4;
    std::cout << index << ' ' << filename << '\n';
  }
  if (!std::cin.eof() || count == 0 || !std::cout) return 5;
  return 0;
}
