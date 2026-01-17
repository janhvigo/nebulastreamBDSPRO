#ifndef NEBULASTREAM_FILEQUERYPLANSTORE_H
#define NEBULASTREAM_FILEQUERYPLANSTORE_H

#include <filesystem>
#include <unordered_map>

#include <Identifiers/Identifiers.hpp>
#include <Plans/LogicalPlan.hpp>

namespace NES {

class FileQueryPlanStore {
public:
    explicit FileQueryPlanStore(std::filesystem::path dir);

    void persist(const LocalQueryId& id,
                 const LogicalPlan& plan);

    void erase(const LocalQueryId& id);

    std::unordered_map<LocalQueryId, LogicalPlan> loadAll() const;

private:
    std::filesystem::path baseDir;
};

} // namespace NES

#endif
